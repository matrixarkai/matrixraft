// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(feature = "peer-runtime")]

use matrixraft::peer_runtime::{
    DurablePeer, MembershipChange, PeerOptions, PeerPacket, PeerProposalOptions, PeerRole,
    PeerRoles, PeerTuning,
};
use serde::{Deserialize, Serialize};
use std::{
    alloc::{GlobalAlloc, Layout, System},
    cell::Cell,
    collections::{BTreeMap, VecDeque},
    io::{ErrorKind, IoSlice, Read, Seek, Write},
    net::{TcpListener, TcpStream},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc,
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct PeerAllocations {
    calls: usize,
    requested_bytes: usize,
}

thread_local! {
    static APPLY_TIMES: std::cell::RefCell<Vec<u128>> = const { std::cell::RefCell::new(Vec::new()) };
    static ALLOCATIONS: Cell<PeerAllocations> = const {
        Cell::new(PeerAllocations { calls: 0, requested_bytes: 0 })
    };
}

fn measure_follower_apply() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| std::env::var_os("MATRIXRAFT_BENCH_FOLLOWER_APPLY_TIMES").is_some())
}

fn unix_micros() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros()
}

fn count_allocation(bytes: usize) {
    let _ = ALLOCATIONS.try_with(|counter| {
        let mut total = counter.get();
        total.calls += 1;
        total.requested_bytes += bytes;
        counter.set(total);
    });
}

struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        count_allocation(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        count_allocation(size);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

#[path = "support/lease_http_fixture.rs"]
mod lease_http_fixture;

#[cfg(target_os = "linux")]
#[path = "support/lease_rocks_fixture.rs"]
mod lease_rocks_fixture;

#[derive(Serialize, Deserialize)]
enum Request {
    Campaign,
    TransferLeader {
        target: u64,
        direct: bool,
    },
    DriveTransfer {
        packet: Vec<u8>,
        probe: Option<Vec<u8>>,
    },
    BeginReads(usize),
    BeginReadLease,
    PrepareLeaseRenewal,
    DispatchLeaseRenewal,
    ReadLease,
    #[cfg(target_os = "linux")]
    SeedLeaseStore,
    DirectReads(usize),
    PollReads(Vec<u64>),
    Propose(Vec<u8>),
    DirectPropose(Vec<u8>),
    CloseDirectPeers,
    StartProcessAllocations,
    StopProcessAllocations,
    ProposeBatch(Vec<Vec<u8>>),
    ProposeGroup(Vec<Vec<u8>>),
    DirectProposeGroup(Vec<Vec<u8>>),
    DirectProposeBatch(Vec<Vec<u8>>),
    Step(Vec<u8>),
    StepBatch(Vec<Vec<u8>>),
    Inspect,
    InspectRange {
        start: usize,
        end: usize,
    },
    AppliedCount,
    ApplyTimes,
    InspectMembership,
    CreateCheckpoint {
        compress: bool,
        file_backed: bool,
    },
    SuppressDirectVoter(Option<u64>),
    Tick,
    DirectTick,
    DrainDirectReplies,
    AddWitness(u64),
    AddAutomaticLearner(u64),
    ProposeCommand(Vec<u8>),
    WitnessCampaignForbidden,
    WitnessVoting(bool),
    ForceCampaign,
}

const READ_BENCHMARK_VALUE: [u8; 4096] = [42; 4096];

#[derive(Clone, Copy, Default, Serialize, Deserialize)]
struct SnapshotRestoreSample {
    #[serde(skip)]
    track_promotion: bool,
    #[serde(skip)]
    restore_completed_at: Option<Instant>,
    promotion_after_restore_us: Option<u128>,
    promotion_applied_unix_us: Option<u128>,
    elapsed_us: u128,
    completed_unix_us: u128,
    frame_received_unix_us: Option<u128>,
    finalization_enqueued_unix_us: Option<u128>,
    application_started_unix_us: Option<u128>,
    restores: usize,
    writes: usize,
    allocation_requested_bytes: usize,
}

#[derive(Serialize, Deserialize)]
struct Reply {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    reads: Vec<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    direct_traffic: Option<(usize, usize)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    read_quorum_us: Option<u128>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transfer_observed_us: Option<u128>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    transfer_probe_us: Option<u128>,
    packets: Vec<(u64, Vec<u8>)>,
    applied: Vec<Vec<u8>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    membership: Option<ProcessMembership>,
    #[serde(skip_serializing_if = "Option::is_none")]
    allocations: Option<PeerAllocations>,
    #[serde(skip_serializing_if = "Option::is_none")]
    logical_wal_bytes: Option<u64>,
    wal_barriers: Option<u64>,
    wal_records: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    applied_count: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    snapshot_restores: Option<SnapshotRestoreSample>,
    #[serde(skip_serializing_if = "Option::is_none")]
    checkpoint_bytes: Option<usize>,
}

fn set_process_allocation_window(active: bool) -> PeerAllocations {
    let path = std::env::var_os("MATRIXRAFT_ALLOC_FILE").expect("allocation probe is required");
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .write_all(&u64::from(active).to_le_bytes())
        .unwrap();
    if active {
        return PeerAllocations::default();
    }
    let record = std::fs::read(path).unwrap();
    assert_eq!(record.len(), 24);
    PeerAllocations {
        calls: u64::from_le_bytes(record[8..16].try_into().unwrap())
            .try_into()
            .unwrap(),
        requested_bytes: u64::from_le_bytes(record[16..24].try_into().unwrap())
            .try_into()
            .unwrap(),
    }
}

#[derive(Serialize, Deserialize)]
struct ProcessMembership {
    voters: Vec<u64>,
    learners: Vec<u64>,
    outgoing: Vec<u64>,
    witnesses: Vec<u64>,
    witness_voting: bool,
    nonvoting_witnesses: Vec<u64>,
    leader: bool,
}

const BINARY_PROPOSE: u8 = 0x80;
const BINARY_STEP: u8 = 0x81;
const BINARY_DIRECT_PROPOSE: u8 = 0x82;
const BINARY_DIRECT_GROUP: u8 = 0x83;
const BINARY_DIRECT_BATCH: u8 = 0x84;
const BINARY_DIRECT_TICK: u8 = 0x85;
const BINARY_TICK: u8 = 0x86;
const BINARY_DRAIN_DIRECT_REPLIES: u8 = 0x87;

#[derive(prost::Message)]
struct DirectGroup {
    #[prost(bytes = "vec", repeated, tag = "1")]
    entries: Vec<Vec<u8>>,
}
const COMMITTED_WRITE: u8 = 0x83;
const CONFIRMED_READ: u8 = 0x86;
const WRITE_NOT_LEADER: u8 = 0x84;

#[derive(prost::Message)]
struct PacketReply {
    #[prost(message, repeated, tag = "1")]
    packets: Vec<TransportPacket>,
    #[prost(uint64, tag = "2")]
    direct_packets: u64,
    #[prost(uint64, tag = "3")]
    direct_bytes: u64,
    #[prost(uint64, tag = "4")]
    initial_ready_us: u64,
    #[prost(uint64, tag = "5")]
    post_ready_us: u64,
    #[prost(uint64, tag = "6")]
    ready_started_unix_us: u64,
    #[prost(bool, tag = "7")]
    tick_leader: bool,
}

#[derive(prost::Message)]
struct TransportPacket {
    #[prost(uint64, tag = "1")]
    destination: u64,
    #[prost(bytes = "vec", tag = "2")]
    bytes: Vec<u8>,
}

fn send<T: Serialize>(stream: &mut TcpStream, value: &T) {
    let bytes = serde_json::to_vec(value).unwrap();
    send_frame(stream, None, &bytes);
}
fn send_frame(stream: &mut TcpStream, tag: Option<u8>, payload: &[u8]) {
    write_frame(stream, tag, payload)
        .unwrap_or_else(|error| panic!("TCP frame write failed: {error}"));
}

fn write_frame(stream: &mut TcpStream, tag: Option<u8>, payload: &[u8]) -> std::io::Result<()> {
    let length = usize::from(tag.is_some()) + payload.len();
    assert!(length <= 8 * 1024 * 1024);
    let mut header = [0; 5];
    header[..4].copy_from_slice(&(length as u32).to_be_bytes());
    header[4] = tag.unwrap_or_default();
    let mut slices = [
        IoSlice::new(&header[..4 + usize::from(tag.is_some())]),
        IoSlice::new(payload),
    ];
    let mut remaining = &mut slices[..if payload.is_empty() { 1 } else { 2 }];
    while !remaining.is_empty() {
        match stream.write_vectored(remaining) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(bytes) => IoSlice::advance_slices(&mut remaining, bytes),
            Err(error) if error.kind() == ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
fn receive<T: serde::de::DeserializeOwned>(stream: &mut TcpStream) -> T {
    receive_next(stream).expect("voter closed its connection before replying")
}
fn receive_next<T: serde::de::DeserializeOwned>(stream: &mut TcpStream) -> Option<T> {
    receive_frame(stream).map(|bytes| serde_json::from_slice(&bytes).unwrap())
}
fn receive_frame(stream: &mut TcpStream) -> Option<Vec<u8>> {
    let mut bytes = Vec::new();
    receive_frame_into(stream, &mut bytes).then_some(bytes)
}

fn read_frame_into(stream: &mut TcpStream, bytes: &mut Vec<u8>) -> std::io::Result<()> {
    let mut size = [0; 4];
    stream.read_exact(&mut size)?;
    let size = u32::from_be_bytes(size) as usize;
    assert!(size <= 8 * 1024 * 1024);
    bytes.resize(size, 0);
    stream.read_exact(bytes)
}

fn receive_frame_into(stream: &mut TcpStream, bytes: &mut Vec<u8>) -> bool {
    match read_frame_into(stream, bytes) {
        Ok(()) => true,
        Err(error)
            if matches!(
                error.kind(),
                std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset
            ) =>
        {
            bytes.clear();
            false
        }
        Err(error) => panic!("read voter frame: {error}"),
    }
}
fn configure_stream(stream: &TcpStream) {
    stream.set_nodelay(true).unwrap();
    stream
        .set_write_timeout(Some(Duration::from_secs(10)))
        .unwrap();
}

fn next_ready_connection(
    listener: &TcpListener,
    idle: &mut Vec<TcpStream>,
    mut poll_pending_reply: impl FnMut() -> Option<TcpStream>,
) -> TcpStream {
    loop {
        if let Some(stream) = poll_pending_reply() {
            idle.push(stream);
        }
        match listener.accept() {
            Ok((stream, _)) => {
                configure_stream(&stream);
                stream.set_nonblocking(true).unwrap();
                idle.push(stream);
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {}
            Err(error) if error.kind() == ErrorKind::Interrupted => continue,
            Err(error) => panic!("accept voter connection: {error}"),
        }
        let mut index = 0;
        while index < idle.len() {
            match idle[index].peek(&mut [0]) {
                Ok(0) => {
                    idle.swap_remove(index);
                }
                Ok(_) => {
                    let stream = idle.swap_remove(index);
                    stream.set_nonblocking(false).unwrap();
                    return stream;
                }
                Err(error) if error.kind() == ErrorKind::WouldBlock => index += 1,
                Err(error) if error.kind() == ErrorKind::Interrupted => {}
                Err(error) => panic!("peek voter connection: {error}"),
            }
        }
        std::thread::sleep(Duration::from_micros(100));
    }
}

fn configured_voter_address(id: u64) -> Option<String> {
    std::env::var(format!("MATRIXRAFT_BENCH_VOTER_{id}_ADDR")).ok()
}

fn voter_address(root: &Path, id: u64) -> String {
    configured_voter_address(id)
        .unwrap_or_else(|| std::fs::read_to_string(root.join(format!("{id}.addr"))).unwrap())
}

fn connect(address: &str) -> TcpStream {
    let stream =
        TcpStream::connect_timeout(&address.parse().unwrap(), Duration::from_secs(5)).unwrap();
    configure_stream(&stream);
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    stream
}

fn exchange_binary(stream: &mut TcpStream, tag: u8, bytes: &[u8]) -> PacketReply {
    try_exchange_binary(stream, tag, bytes).expect("voter binary exchange")
}

fn try_exchange_binary(
    stream: &mut TcpStream,
    tag: u8,
    bytes: &[u8],
) -> std::io::Result<PacketReply> {
    write_frame(stream, Some(tag), bytes)?;
    let mut reply = Vec::new();
    read_frame_into(stream, &mut reply)?;
    Ok(prost::Message::decode(reply.as_slice()).unwrap())
}

fn receive_binary_reply(stream: &mut TcpStream) -> PacketReply {
    let frame = receive_frame(stream).expect("voter closed before binary reply");
    prost::Message::decode(frame.as_slice()).unwrap()
}

fn gzip_checkpoint(bytes: &[u8], args: &[&str]) -> Vec<u8> {
    let mut input = tempfile::tempfile().unwrap();
    input.write_all(bytes).unwrap();
    input.rewind().unwrap();
    let output = Command::new("gzip")
        .args(args)
        // The helper must not reopen or reset the voter's process counter.
        .env_remove("MATRIXRAFT_ALLOC_FILE")
        .stdin(Stdio::from(input))
        .output()
        .expect("gzip is required for the compressed checkpoint benchmark");
    assert!(output.status.success(), "gzip failed: {:?}", output.stderr);
    output.stdout
}

struct CheckpointEntries<'a> {
    entries: std::slice::Iter<'a, Vec<u8>>,
    header: [u8; 11],
    header_remaining: std::ops::Range<usize>,
    payload: &'a [u8],
}

impl<'a> CheckpointEntries<'a> {
    fn new(entries: &'a [Vec<u8>]) -> Self {
        Self {
            entries: entries.iter(),
            header: [0; 11],
            header_remaining: 0..0,
            payload: &[],
        }
    }
}

impl Read for CheckpointEntries<'_> {
    fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        if self.header_remaining.is_empty() && self.payload.is_empty() {
            let Some(entry) = self.entries.next() else {
                return Ok(0);
            };
            self.header[0] = 0x0a;
            prost::encode_length_delimiter(entry.len(), &mut &mut self.header[1..]).unwrap();
            self.header_remaining = 0..1 + prost::length_delimiter_len(entry.len());
            self.payload = entry;
        }
        let header_bytes = (&self.header[self.header_remaining.clone()]).read(output)?;
        self.header_remaining.start += header_bytes;
        let payload_bytes = self.payload.read(&mut output[header_bytes..])?;
        Ok(header_bytes + payload_bytes)
    }
}

#[test]
fn checkpoint_entry_reader_matches_protobuf_encoding() {
    let snapshot = DirectGroup {
        entries: vec![
            vec![],
            vec![1],
            vec![2; 127],
            vec![3; 128],
            vec![4; 65536],
            vec![],
        ],
    };
    let expected = prost::Message::encode_to_vec(&snapshot);
    for width in [1, 7, 65536] {
        let mut reader = CheckpointEntries::new(&snapshot.entries);
        let mut actual = Vec::new();
        let mut buffer = vec![0; width];
        assert_eq!(reader.read(&mut []).unwrap(), 0);
        loop {
            let length = reader.read(&mut buffer).unwrap();
            if length == 0 {
                break;
            }
            actual.extend_from_slice(&buffer[..length]);
        }
        assert_eq!(actual, expected);
    }
}

fn restore_uncompressed_entries(reader: &mut dyn Read, length: u64) -> Vec<Vec<u8>> {
    let mut reader = reader.take(length);
    let mut entries = Vec::new();
    while reader.limit() > 0 {
        let mut byte = [0];
        reader.read_exact(&mut byte).unwrap();
        assert_eq!(byte[0], 0x0a, "expected repeated checkpoint entry");
        let mut prefix = [0; 10];
        let prefix_len = (0..prefix.len())
            .find(|&i| {
                reader.read_exact(&mut prefix[i..=i]).unwrap();
                prefix[i] & 0x80 == 0
            })
            .expect("checkpoint entry length exceeds protobuf varint size")
            + 1;
        let entry_len = prost::decode_length_delimiter(&prefix[..prefix_len]).unwrap();
        assert!(entry_len as u64 <= reader.limit());
        let mut entry = vec![0; entry_len];
        reader.read_exact(&mut entry).unwrap();
        entries.push(entry);
    }
    entries
}

fn collect_ready(
    peer: &mut DurablePeer,
    applied: &mut Vec<Vec<u8>>,
    snapshot_restores: &mut SnapshotRestoreSample,
) -> Vec<(u64, Vec<u8>)> {
    let applied = std::cell::RefCell::new(applied);
    let packets = peer.process_ready_with_snapshot_reader(
        |_, bytes| {
            if !bytes.is_empty() {
                applied.borrow_mut().push(bytes.to_vec());
                if measure_follower_apply() {
                    APPLY_TIMES.with(|times| times.borrow_mut().push(unix_micros()));
                }
            }
            Ok(())
        },
        |_, reader, length| {
            let started = Instant::now();
            snapshot_restores.application_started_unix_us = snapshot_restores
                .frame_received_unix_us
                .map(|_| unix_micros());
            let before = ALLOCATIONS.get();
            let restored = if std::env::var_os("PARITY_STREAM_CHECKPOINT_VALUES").is_some() {
                restore_uncompressed_entries(reader, length)
            } else {
                let mut bytes = Vec::with_capacity(length as usize);
                reader.read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes.len() as u64, length);
                let snapshot = if bytes.starts_with(&[0x1f, 0x8b]) {
                    std::borrow::Cow::Owned(gzip_checkpoint(&bytes, &["-d", "-c"]))
                } else {
                    std::borrow::Cow::Borrowed(bytes.as_slice())
                };
                <DirectGroup as prost::Message>::decode(snapshot.as_ref())
                    .unwrap()
                    .entries
            };
            **applied.borrow_mut() = restored;
            snapshot_restores.allocation_requested_bytes +=
                ALLOCATIONS.get().requested_bytes - before.requested_bytes;
            snapshot_restores.restores += 1;
            snapshot_restores.writes = applied.borrow().len();
            snapshot_restores.elapsed_us += started.elapsed().as_micros();
            if snapshot_restores.track_promotion {
                snapshot_restores.restore_completed_at = Some(Instant::now());
            }
            snapshot_restores.completed_unix_us = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_micros();
            Ok(())
        },
    );
    let packets = packets.unwrap();
    if let Some(restored) = snapshot_restores.restore_completed_at {
        let membership = peer.membership();
        if membership.outgoing_voters.is_empty() && membership.voters.contains(&peer.node_id()) {
            snapshot_restores.promotion_after_restore_us = Some(restored.elapsed().as_micros());
            snapshot_restores.promotion_applied_unix_us = Some(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_micros(),
            );
            snapshot_restores.restore_completed_at = None;
        }
    }
    packets
        .into_iter()
        .map(|packet| (packet.to, packet.bytes))
        .collect()
}

type ReplicationReply = Result<(usize, PacketReply), (PeerPacket, std::io::Error)>;

fn retry_checkpoint_tcp_failure(
    peer: &mut DurablePeer,
    applied: &mut Vec<Vec<u8>>,
    snapshot_restores: &mut SnapshotRestoreSample,
    root: &Path,
    packet: &PeerPacket,
    error: std::io::Error,
) -> Vec<(u64, Vec<u8>)> {
    peer.report_unreachable(packet.to).unwrap();
    let retry = collect_ready(peer, applied, snapshot_restores);
    assert!(retry
        .iter()
        .any(|(target, bytes)| *target == packet.to && *bytes == packet.bytes));
    std::fs::write(
        root.join("reported-checkpoint-tcp-failure"),
        error.to_string(),
    )
    .unwrap();
    retry
}

struct EarlyReplication {
    send: BTreeMap<u64, mpsc::Sender<PeerPacket>>,
    receive: mpsc::Receiver<ReplicationReply>,
    pending: Arc<AtomicUsize>,
    workers: Vec<std::thread::JoinHandle<()>>,
}

impl EarlyReplication {
    fn start(
        root: &Path,
        local: u64,
        count: u64,
        peer: &mut DurablePeer,
        early: bool,
        pipeline: bool,
        unavailable: Option<u64>,
    ) -> Self {
        let preconnect =
            !pipeline && std::env::var_os("MATRIXRAFT_BENCH_TRANSFER_PRECONNECT").is_some();
        let ready = preconnect.then(mpsc::channel);
        let (complete, receive) = mpsc::channel();
        let mut send = BTreeMap::new();
        let mut workers = Vec::new();
        for to in (1..=count).filter(|&id| id != local && Some(id) != unavailable) {
            let (dispatch, work) = mpsc::channel::<PeerPacket>();
            let complete = complete.clone();
            let connected = ready.as_ref().map(|(send, _)| send.clone());
            let root = root.to_owned();
            workers.push(std::thread::spawn(move || {
                if pipeline {
                    // Replies stay in request order on each follower connection.
                    let mut work = work.into_iter();
                    let Some(first) = work.next() else {
                        return;
                    };
                    let mut writer = connect(&voter_address(&root, to));
                    let mut reader = writer.try_clone().unwrap();
                    let (sent, replies) = mpsc::channel();
                    std::thread::scope(|scope| {
                        scope.spawn(|| {
                            for bytes in replies {
                                let reply = receive_binary_reply(&mut reader);
                                complete.send(Ok((bytes, reply))).unwrap();
                            }
                        });
                        for packet in std::iter::once(first).chain(work) {
                            send_frame(&mut writer, Some(BINARY_STEP), &packet.bytes);
                            sent.send(packet.bytes.len()).unwrap();
                        }
                        drop(sent);
                    });
                    return;
                }
                let mut connection = connected.map(|connected| {
                    let stream = connect(&voter_address(&root, to));
                    connected.send(()).unwrap();
                    stream
                });
                for packet in work {
                    let stream =
                        connection.get_or_insert_with(|| connect(&voter_address(&root, to)));
                    let outcome = match try_exchange_binary(stream, BINARY_STEP, &packet.bytes) {
                        Ok(reply) => Ok((packet.bytes.len(), reply)),
                        Err(error) => {
                            connection = None;
                            Err((packet, error))
                        }
                    };
                    complete.send(outcome).unwrap();
                }
            }));
            send.insert(to, dispatch);
        }
        if let Some((send, receive)) = ready {
            drop(send);
            for _ in &workers {
                receive
                    .recv()
                    .expect("replication worker failed to connect");
            }
        }
        let replication = Self {
            send,
            receive,
            pending: Arc::new(AtomicUsize::new(0)),
            workers,
        };
        if early {
            replication.install_sink(peer, count, unavailable);
        }
        replication
    }

    fn install_sink(&self, peer: &mut DurablePeer, count: u64, unavailable: Option<u64>) {
        let sink_pending = Arc::clone(&self.pending);
        let sink_send = self.send.clone();
        let sink: matrixraft::peer_runtime::EarlyPacketSink = Box::new(move |packets| {
            for packet in packets {
                if Some(packet.to) == unavailable {
                    continue;
                }
                sink_send[&packet.to]
                    .send(packet)
                    .map_err(|error| matrixraft::RaftError::Transport(error.to_string()))?;
                sink_pending.fetch_add(1, Ordering::Relaxed);
            }
            Ok(())
        });
        if std::env::var_os("MATRIXRAFT_BENCH_EARLY_QUORUM_ONLY").is_some() {
            peer.set_early_packet_sink_for_voters(
                sink,
                self.send.keys().copied().take(count as usize / 2),
            );
        } else {
            peer.set_early_packet_sink(Some(sink));
        }
    }

    fn stop(self, peer: &mut DurablePeer) {
        assert_eq!(self.pending.load(Ordering::Relaxed), 0);
        peer.set_early_packet_sink(None);
        drop(self.send);
        for worker in self.workers {
            worker.join().unwrap();
        }
    }
}

fn election_tick_millis() -> u64 {
    std::env::var("MATRIXRAFT_BENCH_ELECTION_TICK_MS").map_or(100, |value| {
        value
            .parse::<u64>()
            .ok()
            .filter(|millis| matches!(millis, 100 | 200))
            .expect("MATRIXRAFT_BENCH_ELECTION_TICK_MS must be 100 or 200")
    })
}

#[test]
#[ignore = "subprocess entry point for loopback transport test"]
fn peer_transport_child() {
    let Some(root) = std::env::var_os("MATRIXRAFT_PROCESS_TEST_DIR") else {
        return;
    };
    let id: u64 = std::env::var("MATRIXRAFT_PROCESS_TEST_ID")
        .unwrap()
        .parse()
        .unwrap();
    let count: u64 = std::env::var("MATRIXRAFT_PROCESS_TEST_COUNT")
        .unwrap()
        .parse()
        .unwrap();
    let root = Path::new(&root);
    let roles = std::env::var("MATRIXRAFT_PROCESS_TEST_ROLES").as_deref() == Ok("1");
    let learner_bootstrap = std::env::var_os("MATRIXRAFT_BENCH_LEARNER_BOOTSTRAP").is_some();
    let overlap_write_replies =
        std::env::var_os("MATRIXRAFT_BENCH_OVERLAP_WRITE_REPLIES").is_some();
    let options = PeerOptions {
        group_id: 31,
        node_id: id,
        voters: (1..=if learner_bootstrap {
            count - 1
        } else if roles {
            3
        } else {
            count
        })
            .collect(),
        wal_path: root.join(format!("{id}.wal")),
    };
    let mut peer = if roles {
        DurablePeer::open_with_roles_and_tuning(
            options,
            (1..=count).collect(),
            PeerRoles {
                local: if id >= 3 {
                    PeerRole::Witness
                } else {
                    PeerRole::Data
                },
                bootstrap_witnesses: vec![3],
            },
            PeerTuning {
                bootstrap_witness_voting_disabled: std::env::var(
                    "MATRIXRAFT_PROCESS_TEST_BOOTSTRAP_DATA_ONLY",
                )
                .as_deref()
                    == Ok("1"),
                ..Default::default()
            },
        )
    } else {
        let wal_preallocate_bytes = std::env::var("MATRIXRAFT_BENCH_WAL_PREALLOCATE_BYTES")
            .ok()
            .map(|value| value.parse().unwrap());
        let wal_zero_fill_bytes = std::env::var("MATRIXRAFT_BENCH_WAL_ZERO_FILL_BYTES")
            .ok()
            .map(|value| value.parse().unwrap());
        let tick_ms = election_tick_millis() as usize;
        let heartbeat_ms = std::env::var("MATRIXRAFT_BENCH_HEARTBEAT_MS").map_or(200, |value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|&period| (tick_ms..=500).contains(&period) && period.is_multiple_of(tick_ms))
                .expect("MATRIXRAFT_BENCH_HEARTBEAT_MS must be a whole tick between one tick and 500 ms")
        });
        let tuning = PeerTuning {
            election_tick: 1000 / tick_ms,
            // Each benchmark worker exchanges one request at a time.
            max_inflight_msgs: std::env::var("MATRIXRAFT_BENCH_MAX_INFLIGHT_MESSAGES").map_or_else(
                |_| {
                    if overlap_write_replies {
                        1
                    } else {
                        PeerTuning::default().max_inflight_msgs
                    }
                },
                |value| {
                    value
                        .parse()
                        .ok()
                        .filter(|&limit| limit > 0)
                        .expect("MATRIXRAFT_BENCH_MAX_INFLIGHT_MESSAGES must be positive")
                },
            ),
            max_pending_reads: benchmark_read_width(),
            heartbeat_tick: heartbeat_ms / tick_ms,
            wal_preallocate_bytes,
            wal_zero_fill_bytes,
            compact_commit_watermarks: std::env::var_os("MATRIXRAFT_BENCH_COMPACT_WATERMARKS")
                .is_some(),
            short_commit_watermarks: std::env::var_os("MATRIXRAFT_BENCH_SHORT_WATERMARKS")
                .is_some(),
            compact_command_records: std::env::var_os("MATRIXRAFT_BENCH_COMPACT_COMMAND_RECORDS")
                .is_some(),
            ..Default::default()
        };
        if learner_bootstrap {
            DurablePeer::open_with_membership_and_tuning(options, (1..=count).collect(), tuning)
        } else {
            DurablePeer::open_with_tuning(options, tuning)
        }
    }
    .unwrap();
    if std::env::var_os("MATRIXRAFT_BENCH_DEFER_COMMIT_BROADCAST").is_some() {
        peer.set_deferred_commit_broadcast(true);
    }
    let bind = std::env::var("MATRIXRAFT_PROCESS_TEST_BIND")
        .ok()
        .or_else(|| configured_voter_address(id))
        .unwrap_or_else(|| "127.0.0.1:0".into());
    let listener = TcpListener::bind(bind).unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let pending = root.join(format!("{id}.pending"));
    std::fs::write(&pending, address).unwrap();
    std::fs::rename(pending, root.join(format!("{id}.addr"))).unwrap();
    if measure_follower_apply() {
        APPLY_TIMES.with(|times| times.borrow_mut().reserve(512));
    }
    let mut snapshot_restores = SnapshotRestoreSample {
        track_promotion: learner_bootstrap && id == count,
        ..Default::default()
    };
    let mut applied = Vec::new();
    let mut peer_allocations = PeerAllocations::default();
    let mut outbound = BTreeMap::new();
    let mut queued_lease_grants: Option<Vec<PeerPacket>> = None;
    #[cfg(target_os = "linux")]
    let mut lease_store: Option<lease_rocks_fixture::RocksFixture> = None;
    let mut early: Option<EarlyReplication> = None;
    let mut drop_fragment = if learner_bootstrap && id == 1 {
        match std::env::var("MATRIXRAFT_BENCH_LEARNER_FRAGMENT_FAILURE").as_deref() {
            Ok("reported") => Some((true, false)),
            Ok("silent") => Some((false, false)),
            Ok("reported-after-prefix") => Some((true, true)),
            Err(std::env::VarError::NotPresent) => None,
            _ => panic!("unknown learner fragment failure mode"),
        }
    } else {
        None
    };
    let mut delivered_learner_fragment = false;
    let mut report_checkpoint_tcp_failure = learner_bootstrap
        && id == 1
        && std::env::var_os("MATRIXRAFT_BENCH_REPORT_LEARNER_TCP_FAILURE").is_some();
    let mut unavailable = None;
    let lease_http = std::env::var_os("MATRIXRAFT_BENCH_LEASE_HTTP").is_some();
    let fresh_http = std::env::var_os("MATRIXRAFT_BENCH_HTTP_FRESH_READS").is_some();
    let overlap_lease_renewal =
        std::env::var_os("MATRIXRAFT_BENCH_OVERLAP_LEASE_RENEWAL").is_some() && !fresh_http;
    let early_send = std::env::var_os("MATRIXRAFT_BENCH_EARLY_SEND").is_some();
    let checkpoint_pipeline = std::env::var_os("MATRIXRAFT_BENCH_CHECKPOINT_PIPELINE").is_some();
    if checkpoint_pipeline {
        assert!(early_send, "checkpoint pipelining requires early transport");
        peer.set_checkpoint_fragment_pipelining(true).unwrap();
    }
    let mut frame = Vec::new();
    let persistent = std::env::var_os("MATRIXRAFT_BENCH_PERSISTENT_LEARNER_TCP").is_some()
        || std::env::var_os("MATRIXRAFT_BENCH_PERSISTENT_TRANSFER_TCP").is_some();
    let poll_checkpoint_on_idle =
        std::env::var_os("MATRIXRAFT_BENCH_POLL_SNAPSHOT_FINALIZATION").is_some();
    let wait_for_checkpoint_reply =
        std::env::var_os("MATRIXRAFT_BENCH_WAIT_FOR_CHECKPOINT_REPLY").is_some();
    assert!(!poll_checkpoint_on_idle || persistent);
    assert!(!wait_for_checkpoint_reply || poll_checkpoint_on_idle);
    let report_checkpoint_stages =
        std::env::var_os("MATRIXRAFT_BENCH_REPORT_CHECKPOINT_STAGES").is_some();
    let mut deferred_checkpoint_reply: Option<(TcpStream, PacketReply)> = None;
    let mut idle = Vec::new();
    let mut pending_checkpoint_packets = Vec::new();
    let mut last_checkpoint_poll = Instant::now();
    listener.set_nonblocking(persistent).unwrap();
    loop {
        let mut stream = if persistent {
            next_ready_connection(&listener, &mut idle, || {
                if poll_checkpoint_on_idle
                    && peer.checkpoint_receive_pending()
                    && last_checkpoint_poll.elapsed() >= Duration::from_millis(1)
                {
                    last_checkpoint_poll = Instant::now();
                    pending_checkpoint_packets.extend(collect_ready(
                        &mut peer,
                        &mut applied,
                        &mut snapshot_restores,
                    ));
                }
                if peer.checkpoint_receive_pending() {
                    return None;
                }
                let (mut stream, mut reply) = deferred_checkpoint_reply.take()?;
                reply.packets.extend(
                    pending_checkpoint_packets
                        .drain(..)
                        .map(|(destination, bytes)| TransportPacket { destination, bytes }),
                );
                let bytes = prost::Message::encode_to_vec(&reply);
                if write_frame(&mut stream, None, &bytes).is_err() {
                    return None;
                }
                stream.set_nonblocking(true).unwrap();
                Some(stream)
            })
        } else {
            let (stream, _) = listener.accept().unwrap();
            configure_stream(&stream);
            stream
        };
        let mut served = false;
        loop {
            if persistent && served {
                stream.set_nonblocking(true).unwrap();
                idle.push(stream);
                break;
            }
            served = true;
            let http = lease_http && lease_http_fixture::is_request(&stream);
            if http {
                frame.clear();
            } else if !receive_frame_into(&mut stream, &mut frame) {
                break;
            }
            let binary = matches!(
                frame.first(),
                Some(
                    &BINARY_PROPOSE
                        | &BINARY_STEP
                        | &BINARY_DIRECT_PROPOSE
                        | &BINARY_DIRECT_GROUP
                        | &BINARY_DIRECT_BATCH
                        | &BINARY_DIRECT_TICK
                        | &BINARY_TICK
                        | &BINARY_DRAIN_DIRECT_REPLIES
                )
            );
            let request = if http {
                lease_http_fixture::receive_request(&mut stream);
                if fresh_http {
                    Request::DirectReads(1)
                } else {
                    Request::ReadLease
                }
            } else if binary {
                match frame.remove(0) {
                    BINARY_PROPOSE => Request::Propose(std::mem::take(&mut frame)),
                    BINARY_STEP => Request::Step(std::mem::take(&mut frame)),
                    BINARY_DIRECT_TICK => Request::DirectTick,
                    BINARY_TICK => Request::Tick,
                    BINARY_DRAIN_DIRECT_REPLIES => Request::DrainDirectReplies,
                    BINARY_DIRECT_PROPOSE => Request::DirectPropose(std::mem::take(&mut frame)),
                    BINARY_DIRECT_GROUP => Request::DirectProposeGroup(
                        <DirectGroup as prost::Message>::decode(frame.as_slice())
                            .unwrap()
                            .entries,
                    ),
                    BINARY_DIRECT_BATCH => Request::DirectProposeBatch(
                        <DirectGroup as prost::Message>::decode(frame.as_slice())
                            .unwrap()
                            .entries,
                    ),
                    _ => unreachable!(),
                }
            } else {
                serde_json::from_slice(&frame).unwrap()
            };
            let can_defer_checkpoint_reply = wait_for_checkpoint_reply
                && binary
                && matches!(&request, Request::Step(_))
                && !peer.checkpoint_receive_pending()
                && deferred_checkpoint_reply.is_none();
            let inspect_range = match &request {
                Request::InspectRange { start, end } => Some(*start..*end),
                _ => None,
            };
            let inspect = matches!(&request, Request::Inspect) || inspect_range.is_some();
            let inspect_membership = matches!(&request, Request::InspectMembership);
            let inspect_count = matches!(&request, Request::AppliedCount);
            let direct_count = match &request {
                Request::DirectPropose(_) => 1,
                Request::DirectProposeGroup(entries) | Request::DirectProposeBatch(entries) => {
                    assert!(!entries.is_empty());
                    entries.len()
                }
                _ => 0,
            };
            let write = direct_count != 0;
            let direct_read = matches!(&request, Request::DirectReads(_));
            let direct_tick = matches!(&request, Request::DirectTick);
            let async_lease_dispatch =
                overlap_lease_renewal && matches!(&request, Request::DispatchLeaseRenewal);
            let transfer_target = match &request {
                Request::TransferLeader { target, .. } => Some(*target),
                Request::DriveTransfer { .. } => Some(id),
                _ => None,
            };
            let direct = write
                || direct_read
                || matches!(
                    &request,
                    Request::DirectTick
                        | Request::DrainDirectReplies
                        | Request::DispatchLeaseRenewal
                        | Request::TransferLeader { direct: true, .. }
                        | Request::DriveTransfer { .. }
                );
            if write && !peer.is_leader() {
                send_frame(&mut stream, Some(WRITE_NOT_LEADER), &[]);
                continue;
            }
            let controller_handoff = early_send
                && early.is_some()
                && matches!(&request, Request::TransferLeader { direct: false, .. });
            if controller_handoff {
                // Return the handoff packet to the controller while keeping voter links open.
                peer.set_early_packet_sink(None);
            }
            if direct && early.is_none() {
                let deferred_parallel =
                    std::env::var_os("MATRIXRAFT_BENCH_DEFERRED_PARALLEL").is_some();
                if early_send || deferred_parallel || fresh_http || async_lease_dispatch {
                    early = Some(EarlyReplication::start(
                        root,
                        id,
                        count,
                        &mut peer,
                        early_send,
                        fresh_http || checkpoint_pipeline,
                        unavailable,
                    ));
                }
            }
            let applied_before = applied.len();
            // Count request handling, Ready processing and packet collection on
            // this peer thread. The test transport decodes and encodes outside it.
            let before = ALLOCATIONS.get();
            let mut measured_allocations = None;
            let mut checkpoint_bytes = None;
            let mut reads = Vec::new();
            let mut handoff_probe = None;
            let mut lease_requests = Vec::new();
            match request {
                Request::Campaign => peer.campaign().unwrap(),
                Request::TransferLeader { target, .. } => peer.transfer_leadership(target).unwrap(),
                Request::BeginReads(count) | Request::DirectReads(count) => {
                    reads.extend((0..count).map(|_| peer.begin_read().unwrap()));
                }
                Request::BeginReadLease => {
                    lease_requests = peer
                        .begin_read_lease(Duration::from_secs(1))
                        .unwrap()
                        .into_iter()
                        .map(|packet| (packet.to, packet.bytes))
                        .collect();
                }
                Request::PrepareLeaseRenewal => {
                    assert!(queued_lease_grants.is_none());
                    queued_lease_grants =
                        Some(peer.begin_read_lease(Duration::from_secs(1)).unwrap());
                }
                Request::DispatchLeaseRenewal => {
                    lease_requests = queued_lease_grants
                        .take()
                        .expect("lease renewal was never prepared")
                        .into_iter()
                        .map(|packet| (packet.to, packet.bytes))
                        .collect();
                }
                Request::ApplyTimes => {
                    APPLY_TIMES.with(|times| send(&mut stream, &*times.borrow()));
                    continue;
                }
                Request::ReadLease => {
                    if overlap_lease_renewal {
                        if let Some(worker) = &early {
                            while worker.pending.load(Ordering::Relaxed) > 0 {
                                let outcome = match worker.receive.try_recv() {
                                    Ok(outcome) => outcome,
                                    Err(mpsc::TryRecvError::Empty) => break,
                                    Err(error) => {
                                        panic!("lease renewal workers disconnected: {error}")
                                    }
                                };
                                worker.pending.fetch_sub(1, Ordering::Relaxed);
                                let (_, reply) = outcome.unwrap_or_else(|(packet, error)| {
                                    panic!(
                                        "lease exchange with voter {} failed: {error}",
                                        packet.to
                                    )
                                });
                                for packet in reply.packets {
                                    assert_eq!(packet.destination, id);
                                    peer.step(&packet.bytes).unwrap();
                                }
                            }
                        }
                    }
                    let value = peer
                        .read_lease_position()
                        .unwrap()
                        .and_then(|_| applied.last())
                        .map_or(&[][..], Vec::as_slice);
                    #[cfg(target_os = "linux")]
                    let mut buffer = [0; READ_BENCHMARK_VALUE.len()];
                    #[cfg(target_os = "linux")]
                    let value = match (&lease_store, value.is_empty()) {
                        (Some(store), false) => store.read(&mut buffer),
                        _ => value,
                    };
                    if http {
                        lease_http_fixture::send_response(&mut stream, value);
                    } else {
                        send_frame(&mut stream, None, value);
                    }
                    continue;
                }
                #[cfg(target_os = "linux")]
                Request::SeedLeaseStore => {
                    assert!(lease_store.is_none());
                    let library = std::env::var_os("MATRIXRAFT_BENCH_LEASE_ROCKSDB_LIB").unwrap();
                    lease_store = Some(lease_rocks_fixture::RocksFixture::seed(
                        Path::new(&library),
                        &root.join(format!("{id}.lease-db")),
                        applied.last().unwrap(),
                    ));
                }
                Request::PollReads(tokens) => {
                    reads.extend(
                        tokens
                            .into_iter()
                            .filter(|token| peer.poll_read(*token).unwrap()),
                    );
                }
                Request::StartProcessAllocations | Request::StopProcessAllocations => {
                    measured_allocations = Some(set_process_allocation_window(matches!(
                        request,
                        Request::StartProcessAllocations
                    )));
                }
                Request::CloseDirectPeers => {
                    outbound.clear();
                    if let Some(worker) = early.take() {
                        worker.stop(&mut peer);
                    }
                }
                Request::Propose(bytes) | Request::DirectPropose(bytes) => {
                    peer.propose(bytes).unwrap();
                }
                Request::ProposeBatch(entries) | Request::DirectProposeBatch(entries) => {
                    for bytes in entries {
                        peer.propose(bytes).unwrap();
                    }
                }
                Request::Step(mut bytes) => {
                    let receive_started = (report_checkpoint_stages
                        && (bytes.starts_with(&[8, 3]) || bytes.starts_with(&[8, 6]))
                        && !peer.checkpoint_receive_pending())
                    .then(unix_micros);
                    if binary {
                        peer.step_reusing_buffer(&mut bytes).unwrap();
                        frame = bytes;
                    } else {
                        peer.step_owned(bytes).unwrap();
                    }
                    if let Some(received) =
                        receive_started.filter(|_| peer.checkpoint_receive_pending())
                    {
                        snapshot_restores.frame_received_unix_us = Some(received);
                        snapshot_restores.finalization_enqueued_unix_us = Some(unix_micros());
                    }
                }
                Request::DriveTransfer { packet, probe } => {
                    peer.step(&packet).unwrap();
                    handoff_probe = probe;
                }
                Request::ProposeGroup(entries) | Request::DirectProposeGroup(entries) => {
                    let count = entries.len();
                    let positions = peer.propose_batch(entries).unwrap();
                    assert_eq!(positions.len(), count);
                    assert!(positions.windows(2).all(|pair| {
                        pair[0].term == pair[1].term && pair[0].index + 1 == pair[1].index
                    }));
                }
                Request::StepBatch(packets) => {
                    for bytes in packets {
                        peer.step(&bytes).unwrap();
                    }
                }
                Request::SuppressDirectVoter(voter) => {
                    assert_ne!(voter, Some(id));
                    assert!(
                        early.is_none(),
                        "set failed voter before starting direct writes"
                    );
                    unavailable = voter;
                }
                Request::CreateCheckpoint {
                    compress,
                    file_backed,
                } => {
                    let snapshot = DirectGroup {
                        entries: std::mem::take(&mut applied),
                    };
                    if file_backed && !compress {
                        let length = prost::Message::encoded_len(&snapshot);
                        checkpoint_bytes = Some(length);
                        let mut reader = CheckpointEntries::new(&snapshot.entries);
                        peer.checkpoint_from_reader(&mut reader, length as u64)
                            .unwrap();
                        applied = snapshot.entries;
                    } else {
                        let mut payload = prost::Message::encode_to_vec(&snapshot);
                        applied = snapshot.entries;
                        if compress {
                            let candidate = gzip_checkpoint(&payload, &["-1", "-n", "-c"]);
                            if candidate.len() < payload.len() {
                                payload = candidate;
                            }
                        }
                        checkpoint_bytes = Some(payload.len());
                        if file_backed {
                            let mut reader = payload.as_slice();
                            peer.checkpoint_from_reader(&mut reader, payload.len() as u64)
                                .unwrap();
                        } else {
                            peer.checkpoint(payload).unwrap();
                        }
                    }
                }
                Request::AddAutomaticLearner(id) => {
                    peer.propose_membership(MembershipChange::AddLearnerAuto(id))
                        .unwrap();
                }
                Request::Inspect
                | Request::InspectRange { .. }
                | Request::AppliedCount
                | Request::InspectMembership => {}
                Request::Tick | Request::DirectTick => peer.tick().unwrap(),
                Request::DrainDirectReplies => {}
                Request::AddWitness(id) => {
                    peer.propose_membership_auto(MembershipChange::AddWitness(id))
                        .unwrap();
                }
                Request::ProposeCommand(bytes) => {
                    peer.propose_with_options(
                        PeerProposalOptions {
                            durable_command: true,
                            ..Default::default()
                        },
                        bytes,
                    )
                    .unwrap();
                }
                Request::WitnessCampaignForbidden => {
                    assert!(peer.campaign().is_err());
                }
                Request::WitnessVoting(enabled) => {
                    peer.propose_membership_auto(MembershipChange::SetWitnessVoting(enabled))
                        .unwrap();
                }
                Request::ForceCampaign => peer.force_campaign().unwrap(),
            }
            let ready_started_unix_us = if direct {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_micros() as u64
            } else {
                0
            };
            let ready_started = direct.then(Instant::now);
            let mut packets = if inspect_count {
                // A progress sample has no packet delivery path. Leave Ready
                // for the next transport exchange, including final snapshot acknowledgments.
                Vec::new()
            } else {
                collect_ready(&mut peer, &mut applied, &mut snapshot_restores)
            };
            if deferred_checkpoint_reply.is_some() && !peer.checkpoint_receive_pending() {
                pending_checkpoint_packets.append(&mut packets);
            }
            if !inspect_count
                && deferred_checkpoint_reply.is_none()
                && !pending_checkpoint_packets.is_empty()
            {
                pending_checkpoint_packets.append(&mut packets);
                packets = std::mem::take(&mut pending_checkpoint_packets);
            }
            if controller_handoff {
                early
                    .as_ref()
                    .unwrap()
                    .install_sink(&mut peer, count, unavailable);
            }
            packets.extend(lease_requests);
            let ready_finished = direct.then(Instant::now);
            let mut post_ready_us = 0;
            let mut read_quorum_us = None;
            let mut transfer_observed_us = None;
            let mut transfer_probe_us = None;
            let mut transfer_probe_started = None;
            let mut transfer_probe_index = None;
            let has_handoff_probe = handoff_probe.is_some();
            let expected_applied = applied_before + direct_count;
            let overlap_replies = write && overlap_write_replies;
            assert!(!overlap_replies || early.is_some());
            let direct_traffic = direct.then(|| {
                assert!(!write || binary, "direct writes require two binary replies");
                let mut queue: VecDeque<_> = std::mem::take(&mut packets).into();
                let mut traffic = ReplicationTraffic::default();
                let mut acknowledged = !(write || has_handoff_probe);
                let mut probe_ready_pending = false;
                loop {
                    if let Some((report, after_prefix)) =
                        drop_fragment.filter(|&(_, after_prefix)| !after_prefix || delivered_learner_fragment)
                    {
                        if let Some(index) = queue.iter().position(|(target, bytes)| {
                            *target == count && bytes.starts_with(&[8, 6]) && bytes.len() > 1 << 20
                        }) {
                            let failed = queue.remove(index).unwrap();
                            drop_fragment = None;
                            let mut stream = outbound
                                .remove(&count)
                                .unwrap_or_else(|| connect(&voter_address(root, count)));
                            const PREFIX_BYTES: usize = 64 * 1024;
                            let frame_len = (failed.1.len() + 1) as u32;
                            stream.write_all(&frame_len.to_be_bytes()).unwrap();
                            stream.write_all(&[BINARY_STEP]).unwrap();
                            stream.write_all(&failed.1[..PREFIX_BYTES]).unwrap();
                            drop(stream);
                            std::fs::write(
                                root.join("failed-learner-fragment"),
                                format!("learner_interrupted_fragment_prefix_bytes={PREFIX_BYTES} learner_interrupted_after_prefix={after_prefix}"),
                            )
                            .unwrap();
                            if report {
                                let committed = peer.commit_index();
                                peer.report_unreachable(count).unwrap();
                                assert!(peer.has_ready());
                                let retry =
                                    collect_ready(&mut peer, &mut applied, &mut snapshot_restores);
                                assert!(
                                    retry.contains(&failed),
                                    "the failed fragment must retry before another tick"
                                );
                                assert_eq!(peer.commit_index(), committed);
                                queue.extend(retry);
                            }
                        }
                    }
                    if transfer_observed_us.is_none()
                        && transfer_target.is_some_and(|target| peer.leader_id() == Some(target))
                    {
                        transfer_observed_us = Some(ready_started.unwrap().elapsed().as_micros());
                        if let Some(payload) = handoff_probe.take() {
                            transfer_probe_started = Some(Instant::now());
                            transfer_probe_index = Some(peer.propose(payload).unwrap().index);
                            probe_ready_pending = true;
                        }
                    }
                    if std::mem::take(&mut probe_ready_pending) {
                        queue.extend(collect_ready(
                            &mut peer,
                            &mut applied,
                            &mut snapshot_restores,
                        ));
                    }
                    if direct_read
                        && read_quorum_us.is_none()
                        && peer.poll_read(*reads.last().unwrap()).unwrap()
                    {
                        assert!(reads[..reads.len() - 1]
                            .iter()
                            .all(|token| peer.poll_read(*token).unwrap()));
                        read_quorum_us = Some(ready_started.unwrap().elapsed().as_micros());
                        if http {
                            let value = applied.last().unwrap().as_slice();
                            #[cfg(target_os = "linux")]
                            let mut buffer = [0; READ_BENCHMARK_VALUE.len()];
                            #[cfg(target_os = "linux")]
                            let value = lease_store
                                .as_ref()
                                .map_or(value, |store| store.read(&mut buffer));
                            lease_http_fixture::send_response(&mut stream, value);
                        } else {
                            assert_eq!(applied.last().unwrap().as_slice(), READ_BENCHMARK_VALUE);
                            send_frame(&mut stream, Some(CONFIRMED_READ), &[]);
                        }
                    }
                    let probe_applied =
                        transfer_probe_index.is_some_and(|index| peer.applied_index() >= index);
                    if !acknowledged
                        && (probe_applied || (write && applied.len() == expected_applied))
                    {
                        post_ready_us = ready_finished.unwrap().elapsed().as_micros() as u64;
                        transfer_probe_us =
                            transfer_probe_started.map(|at| at.elapsed().as_micros());
                        send_frame(&mut stream, Some(COMMITTED_WRITE), &[]);
                        acknowledged = true;
                    }
                    if let Some(worker) = &early {
                        while queue.front().is_some_and(|(to, _)| *to != id) {
                            let (to, bytes) = queue.pop_front().unwrap();
                            if Some(to) == unavailable {
                                continue;
                            }
                            if async_lease_dispatch {
                                traffic.packets += 1;
                                traffic.encoded_bytes += bytes.len();
                            }
                            worker.send[&to].send(PeerPacket { to, bytes }).unwrap();
                            worker.pending.fetch_add(1, Ordering::Relaxed);
                        }
                        if async_lease_dispatch && queue.is_empty() {
                            assert!(worker.pending.load(Ordering::Relaxed) <= count as usize * 4);
                            break;
                        }
                    }
                    if let Some(worker) = early.as_ref().filter(|worker| {
                        worker.pending.load(Ordering::Relaxed) > 0
                            && queue.front().is_none_or(|(to, _)| *to != id)
                    }) {
                        // After confirmation, leave bounded work for the next request.
                        let outcome = if ((overlap_replies && acknowledged)
                            || (http && direct_read && read_quorum_us.is_some()))
                            && worker.pending.load(Ordering::Relaxed) <= count as usize * 4
                        {
                            match worker.receive.try_recv() {
                                Ok(reply) => reply,
                                Err(mpsc::TryRecvError::Empty) => break,
                                Err(error) => panic!("replication workers disconnected: {error}"),
                            }
                        } else {
                            worker.receive.recv().unwrap()
                        };
                        worker.pending.fetch_sub(1, Ordering::Relaxed);
                        traffic.packets += 1;
                        assert!(traffic.packets <= 10_000, "direct exchange did not settle");
                        let (bytes, reply) = match outcome {
                            Ok(delivered) => delivered,
                            Err((packet, error))
                                if report_checkpoint_tcp_failure
                                    && packet.to == count
                                    && packet.bytes.starts_with(&[8, 6]) =>
                            {
                                report_checkpoint_tcp_failure = false;
                                traffic.encoded_bytes += packet.bytes.len();
                                queue.extend(retry_checkpoint_tcp_failure(
                                    &mut peer,
                                    &mut applied,
                                    &mut snapshot_restores,
                                    root,
                                    &packet,
                                    error,
                                ));
                                continue;
                            }
                            Err((packet, error)) => {
                                panic!("binary exchange with voter {} failed: {error}", packet.to)
                            }
                        };
                        traffic.encoded_bytes += bytes;
                        for packet in reply.packets.into_iter().rev() {
                            queue.push_front((packet.destination, packet.bytes));
                        }
                        continue;
                    }
                    let Some((to, bytes)) = queue.pop_front() else {
                        break;
                    };
                    if Some(to) == unavailable {
                        continue;
                    }
                    assert!((1..=count).contains(&to));
                    traffic.packets += 1;
                    assert!(traffic.packets <= 10_000, "direct exchange did not settle");
                    traffic.encoded_bytes += bytes.len();
                    if to == id {
                        peer.step(&bytes).unwrap();
                        if handoff_probe.is_some() && peer.is_leader() {
                            // Include the probe in the Ready that first makes the new
                            // leader's election entry durable.
                            probe_ready_pending = true;
                        } else {
                            queue.extend(collect_ready(
                                &mut peer,
                                &mut applied,
                                &mut snapshot_restores,
                            ));
                        }
                    } else {
                        let stream = outbound
                            .entry(to)
                            .or_insert_with(|| connect(&voter_address(root, to)));
                        let reply = match try_exchange_binary(stream, BINARY_STEP, &bytes) {
                            Ok(reply) => reply,
                            Err(error)
                                if report_checkpoint_tcp_failure
                                    && to == count
                                    && bytes.starts_with(&[8, 6]) =>
                            {
                                outbound.remove(&to);
                                report_checkpoint_tcp_failure = false;
                                queue.extend(retry_checkpoint_tcp_failure(
                                    &mut peer,
                                    &mut applied,
                                    &mut snapshot_restores,
                                    root,
                                    &PeerPacket { to, bytes },
                                    error,
                                ));
                                continue;
                            }
                            Err(error) => panic!("binary exchange with voter {to} failed: {error}"),
                        };
                        if drop_fragment.is_some_and(|(_, after_prefix)| after_prefix)
                            && to == count
                            && bytes.starts_with(&[8, 6])
                            && bytes.len() > 1 << 20
                        {
                            delivered_learner_fragment = true;
                        }
                        // Consume this follower's response before waiting for
                        // another follower so a quorum can acknowledge early.
                        for packet in reply.packets.into_iter().rev() {
                            queue.push_front((packet.destination, packet.bytes));
                        }
                    }
                }
                assert!(acknowledged && (!write || applied.len() == expected_applied));
                (traffic.packets, traffic.encoded_bytes)
            });
            if !persistent
                && std::env::var_os("MATRIXRAFT_BENCH_DIRECT_LEARNER").is_some()
                && direct_traffic.is_some()
            {
                outbound.clear();
                // Each voter handles one TCP connection at a time. Release
                // the worker connections before the next voter drives Ready.
                if let Some(worker) = early.take() {
                    worker.stop(&mut peer);
                }
            }
            if direct_read {
                assert!(
                    read_quorum_us.is_some(),
                    "read exchange did not reach quorum"
                );
                if http {
                    continue;
                }
            }
            if !inspect {
                let after = ALLOCATIONS.get();
                peer_allocations.calls += after.calls - before.calls;
                peer_allocations.requested_bytes += after.requested_bytes - before.requested_bytes;
            }
            if binary {
                let reply = PacketReply {
                    packets: packets
                        .into_iter()
                        .map(|(destination, bytes)| TransportPacket { destination, bytes })
                        .collect(),
                    direct_packets: direct_traffic.map_or(0, |traffic| traffic.0 as u64),
                    direct_bytes: direct_traffic.map_or(0, |traffic| traffic.1 as u64),
                    initial_ready_us: ready_started
                        .zip(ready_finished)
                        .map_or(0, |(start, end)| (end - start).as_micros() as u64),
                    post_ready_us,
                    ready_started_unix_us,
                    tick_leader: direct_tick && peer.is_leader(),
                };
                if can_defer_checkpoint_reply && peer.checkpoint_receive_pending() {
                    // Preserve request order on this connection while the
                    // listener keeps serving the other voters.
                    deferred_checkpoint_reply = Some((stream, reply));
                    break;
                }
                send_frame(&mut stream, None, &prost::Message::encode_to_vec(&reply));
                continue;
            }
            send(
                &mut stream,
                &Reply {
                    reads,
                    direct_traffic,
                    read_quorum_us,
                    transfer_observed_us,
                    transfer_probe_us,
                    packets,
                    applied: if let Some(range) = inspect_range {
                        applied[range].to_vec()
                    } else if inspect {
                        applied.clone()
                    } else {
                        Vec::new()
                    },
                    allocations: measured_allocations.or(inspect.then_some(peer_allocations)),
                    logical_wal_bytes: inspect.then(|| peer.persisted_wal_bytes().unwrap()),
                    wal_barriers: inspect.then(|| peer.persisted_wal_barriers().unwrap()),
                    wal_records: inspect.then(|| peer.persisted_wal_records().unwrap()),
                    applied_count: inspect_count.then_some(applied.len()),
                    snapshot_restores: inspect.then_some(snapshot_restores),
                    checkpoint_bytes,
                    membership: ((inspect || inspect_membership) && (roles || learner_bootstrap))
                        .then(|| {
                            let membership = peer.membership();
                            ProcessMembership {
                                voters: membership.voters,
                                learners: membership.learners,
                                outgoing: membership.outgoing_voters,
                                witnesses: membership.witnesses,
                                witness_voting: membership.witness_voting,
                                nonvoting_witnesses: membership.nonvoting_witnesses,
                                leader: peer.is_leader(),
                            }
                        }),
                },
            );
        }
    }
}

struct Voter {
    child: Child,
    address: String,
    connection: std::cell::RefCell<Option<TcpStream>>,
}
impl Drop for Voter {
    fn drop(&mut self) {
        self.stop();
    }
}
impl Voter {
    #[cfg(target_os = "linux")]
    fn read_lease_value(&self) -> Vec<u8> {
        self.with_connection(|stream| {
            send(stream, &Request::ReadLease);
            receive_frame(stream).unwrap()
        })
    }

    fn stop(&mut self) {
        if let Some(control) = self.child.stdin.take() {
            drop(control);
            let deadline = Instant::now() + Duration::from_secs(2);
            while Instant::now() < deadline {
                if !matches!(self.child.try_wait(), Ok(None)) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
    fn start(root: &Path, id: u64, count: u64) -> Self {
        Self::start_inner(root, id, count, false)
    }
    fn start_inner(root: &Path, id: u64, count: u64, roles: bool) -> Self {
        Self::start_with_bootstrap(root, id, count, roles, false)
    }
    fn start_with_bootstrap(
        root: &Path,
        id: u64,
        count: u64,
        roles: bool,
        bootstrap_disabled: bool,
    ) -> Self {
        Self::start_child(
            root,
            id,
            count,
            roles,
            bootstrap_disabled,
            "peer_transport_child",
        )
    }

    fn start_child(
        root: &Path,
        id: u64,
        count: u64,
        roles: bool,
        bootstrap_disabled: bool,
        entry: &str,
    ) -> Self {
        let address_file = root.join(format!("{id}.addr"));
        if address_file.exists() {
            std::fs::remove_file(&address_file).unwrap();
        }
        let executable = std::env::current_exe().unwrap();
        let mut command = if let Some(launcher) = std::env::var_os("MATRIXRAFT_BENCH_PEER_LAUNCHER")
        {
            let mut command = Command::new(launcher);
            command.arg(id.to_string()).arg(executable);
            if std::env::var_os("MATRIXRAFT_BENCH_SUPERVISE_PEERS").is_some() {
                command.stdin(Stdio::piped());
            }
            command
        } else {
            Command::new(executable)
        };
        command
            .args(["--exact", entry, "--ignored", "--nocapture"])
            .env("MATRIXRAFT_PROCESS_TEST_DIR", root)
            .env("MATRIXRAFT_PROCESS_TEST_ID", id.to_string())
            .env("MATRIXRAFT_PROCESS_TEST_COUNT", count.to_string())
            .env(
                "MATRIXRAFT_PROCESS_TEST_ROLES",
                if roles { "1" } else { "0" },
            )
            .env(
                "MATRIXRAFT_PROCESS_TEST_BOOTSTRAP_DATA_ONLY",
                if bootstrap_disabled { "1" } else { "0" },
            )
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());
        if let Some(preload) = std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD") {
            command
                .env("LD_PRELOAD", preload)
                .env("MATRIXRAFT_ALLOC_FILE", root.join(format!("{id}.alloc")));
        }
        let child = command.spawn().unwrap();
        let mut voter = Self {
            child,
            address: String::new(),
            connection: std::cell::RefCell::new(None),
        };
        let deadline = Instant::now() + Duration::from_secs(15);
        let configured = configured_voter_address(id)
            .map(|address| address.parse::<std::net::SocketAddr>().unwrap());
        loop {
            assert!(
                voter.child.try_wait().unwrap().is_none(),
                "child exited during startup"
            );
            if let Some(address) = configured {
                if TcpStream::connect_timeout(&address, Duration::from_millis(100)).is_ok() {
                    voter.address = address.to_string();
                    return voter;
                }
            } else if let Ok(address) = std::fs::read_to_string(&address_file) {
                voter.address = address;
                return voter;
            }
            assert!(Instant::now() < deadline, "child startup timed out");
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    fn request(&self, request: Request) -> Reply {
        if std::env::var_os("MATRIXRAFT_BENCH_BINARY_FRAMES").is_some() {
            let binary: Option<(u8, &[u8])> = match &request {
                Request::Propose(bytes) => Some((BINARY_PROPOSE, bytes)),
                Request::Step(bytes) => Some((BINARY_STEP, bytes)),
                Request::Tick => Some((BINARY_TICK, &[])),
                _ => None,
            };
            if let Some((tag, bytes)) = binary {
                return self.with_connection(|stream| {
                    let reply = exchange_binary(stream, tag, bytes);
                    Reply {
                        reads: Vec::new(),
                        direct_traffic: None,
                        read_quorum_us: None,
                        transfer_observed_us: None,
                        transfer_probe_us: None,
                        packets: reply
                            .packets
                            .into_iter()
                            .map(|packet| (packet.destination, packet.bytes))
                            .collect(),
                        applied: Vec::new(),
                        membership: None,
                        allocations: None,
                        logical_wal_bytes: None,
                        wal_barriers: None,
                        wal_records: None,
                        applied_count: None,
                        snapshot_restores: None,
                        checkpoint_bytes: None,
                    }
                });
            }
        }
        self.exchange(request)
    }

    fn direct_tick(&self) -> ReplicationTraffic {
        self.direct_control(BINARY_DIRECT_TICK)
    }

    fn direct_heartbeat(&self) -> ReplicationTraffic {
        let mut traffic = ReplicationTraffic::default();
        for _ in 0..200 / election_tick_millis() {
            let tick = self.direct_tick();
            traffic.packets += tick.packets;
            traffic.encoded_bytes += tick.encoded_bytes;
        }
        traffic
    }

    fn direct_control(&self, command: u8) -> ReplicationTraffic {
        let reply = self.with_connection(|stream| exchange_binary(stream, command, &[]));
        assert!(reply.packets.is_empty());
        ReplicationTraffic {
            packets: reply.direct_packets as usize,
            encoded_bytes: reply.direct_bytes as usize,
        }
    }

    fn direct_write(
        &self,
        entries: &[Vec<u8>],
        grouped: bool,
    ) -> (QuorumMeasurement, ReplicationTraffic) {
        self.try_direct_write(entries, grouped)
            .expect("direct write was sent to a non-leader")
    }

    fn direct_read(&self, width: usize) -> (Duration, Duration, Reply) {
        self.with_connection(|stream| {
            let started = Instant::now();
            send(stream, &Request::DirectReads(width));
            let ack = receive_frame(stream).expect("leader closed before confirming reads");
            let acknowledged = started.elapsed();
            assert_eq!(ack, [CONFIRMED_READ]);
            let reply = receive(stream);
            (acknowledged, started.elapsed(), reply)
        })
    }

    fn drive_transfer_with_probe(&self, packet: Vec<u8>, probe: Vec<u8>) -> (Duration, Reply) {
        let started = Instant::now();
        self.with_connection(|stream| {
            send(
                stream,
                &Request::DriveTransfer {
                    packet,
                    probe: Some(probe),
                },
            );
            let ack = receive_frame(stream).expect("target closed before committing the probe");
            let acknowledged = started.elapsed();
            assert_eq!(ack, [COMMITTED_WRITE]);
            (acknowledged, receive(stream))
        })
    }

    fn try_direct_write(
        &self,
        entries: &[Vec<u8>],
        grouped: bool,
    ) -> Option<(QuorumMeasurement, ReplicationTraffic)> {
        self.with_connection(|stream| {
            let started = Instant::now();
            if let [bytes] = entries {
                send_frame(stream, Some(BINARY_DIRECT_PROPOSE), bytes);
            } else {
                let group = DirectGroup {
                    entries: entries.to_vec(),
                };
                let encoded = prost::Message::encode_to_vec(&group);
                let tag = if grouped {
                    BINARY_DIRECT_GROUP
                } else {
                    BINARY_DIRECT_BATCH
                };
                send_frame(stream, Some(tag), &encoded);
            }
            let ack = receive_frame(stream).expect("leader closed before committing the write");
            let acknowledged = Instant::now();
            let committed = acknowledged.duration_since(started);
            let acknowledged_unix_us = measure_follower_apply().then(unix_micros);
            if ack == [WRITE_NOT_LEADER] {
                return None;
            }
            assert_eq!(ack, [COMMITTED_WRITE]);
            let metrics = receive_frame(stream).expect("leader closed before reporting traffic");
            let reply: PacketReply = prost::Message::decode(metrics.as_slice()).unwrap();
            assert!(reply.packets.is_empty());
            Some((
                QuorumMeasurement {
                    client_time: committed,
                    acknowledged,
                    acknowledged_unix_us,
                    initial_ready_us: reply.initial_ready_us,
                    post_ready_us: reply.post_ready_us,
                    ready_started_unix_us: reply.ready_started_unix_us,
                },
                ReplicationTraffic {
                    packets: reply.direct_packets as usize,
                    encoded_bytes: reply.direct_bytes as usize,
                },
            ))
        })
    }

    fn exchange<Response: serde::de::DeserializeOwned>(&self, request: impl Serialize) -> Response {
        self.with_connection(|stream| {
            send(stream, &request);
            receive(stream)
        })
    }

    fn with_connection<Response>(
        &self,
        action: impl FnOnce(&mut TcpStream) -> Response,
    ) -> Response {
        let mut connection = self.connection.borrow_mut();
        let stream = connection.get_or_insert_with(|| connect(&self.address));
        action(stream)
    }
}

struct QuorumMeasurement {
    acknowledged_unix_us: Option<u128>,
    client_time: Duration,
    acknowledged: Instant,
    initial_ready_us: u64,
    post_ready_us: u64,
    ready_started_unix_us: u64,
}

#[cfg(target_os = "linux")]
mod shared_processes {
    use super::*;
    use matrixraft::peer_runtime::SharedWalDurability;

    #[derive(Serialize, Deserialize)]
    enum GroupRequest {
        UseIndependent,
        Campaign,
        HoldElections,
        Tick,
        Propose([Option<Vec<u8>>; 2]),
        DirectPropose([Option<Vec<u8>>; 2]),
        CloseDirectConnections,
        Step(Vec<(usize, Vec<u8>)>),
        Inspect,
        ProcessAllocations(bool),
    }

    #[derive(Serialize, Deserialize)]
    struct GroupReply {
        packets: Vec<(u64, usize, Vec<u8>)>,
        applied: [Vec<Vec<u8>>; 2],
        applied_counts: [usize; 2],
        barriers: u64,
        wal_bytes: u64,
        allocations: PeerAllocations,
        leaders: [bool; 2],
        ready_nanos: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        direct: Option<DirectGroupReply>,
    }

    #[derive(Serialize, Deserialize)]
    struct DirectGroupReply {
        packets: usize,
        bytes: usize,
        proposal_ready_nanos: u64,
    }

    const GROUP_PROPOSE: u8 = 0x90;
    const GROUP_STEP: u8 = 0x91;
    const GROUP_DIRECT_PROPOSE: u8 = 0x92;
    const GROUP_COMMITTED: u8 = 0x93;

    #[derive(prost::Message)]
    struct GroupPacket {
        #[prost(uint64, tag = "1")]
        destination: u64,
        #[prost(uint32, tag = "2")]
        group: u32,
        #[prost(bytes = "vec", tag = "3")]
        bytes: Vec<u8>,
    }

    #[derive(prost::Message)]
    struct GroupFrame {
        #[prost(message, repeated, tag = "1")]
        packets: Vec<GroupPacket>,
        #[prost(bytes = "vec", tag = "2")]
        metadata: Vec<u8>,
    }

    fn push_group_packets(packets: Vec<(u64, usize, Vec<u8>)>) -> Vec<GroupPacket> {
        packets
            .into_iter()
            .map(|(destination, group, bytes)| GroupPacket {
                destination,
                group: group.try_into().unwrap(),
                bytes,
            })
            .collect()
    }

    fn take_group_packets(frame: GroupFrame) -> Vec<(u64, usize, Vec<u8>)> {
        frame
            .packets
            .into_iter()
            .map(|packet| (packet.destination, packet.group as usize, packet.bytes))
            .collect()
    }

    fn group_entries(payloads: [Option<Vec<u8>>; 2]) -> Vec<u8> {
        prost::Message::encode_to_vec(&DirectGroup {
            entries: payloads
                .into_iter()
                .map(Option::unwrap_or_default)
                .collect(),
        })
    }

    fn receive_group_reply(stream: &mut TcpStream) -> GroupReply {
        use prost::Message as _;
        let frame = receive_frame(stream).expect("group voter closed before replying");
        let frame = GroupFrame::decode(frame.as_slice()).unwrap();
        let mut reply: GroupReply = serde_json::from_slice(&frame.metadata).unwrap();
        reply.packets = take_group_packets(frame);
        reply
    }

    fn exchange_group_step(stream: &mut TcpStream, packets: Vec<(usize, Vec<u8>)>) -> GroupReply {
        let frame = GroupFrame {
            packets: push_group_packets(
                packets
                    .into_iter()
                    .map(|(group, bytes)| (0, group, bytes))
                    .collect(),
            ),
            metadata: Vec::new(),
        };
        send_frame(
            stream,
            Some(GROUP_STEP),
            &prost::Message::encode_to_vec(&frame),
        );
        receive_group_reply(stream)
    }

    fn exchange_group_packets(voter: &Voter, request: GroupRequest) -> GroupReply {
        if std::env::var_os("MATRIXRAFT_BENCH_BINARY_GROUP_PACKETS").is_none() {
            return voter.exchange(request);
        }
        voter.with_connection(|stream| match request {
            GroupRequest::Propose(payloads) => {
                send_frame(stream, Some(GROUP_PROPOSE), &group_entries(payloads));
                receive_group_reply(stream)
            }
            GroupRequest::Step(packets) => exchange_group_step(stream, packets),
            _ => unreachable!("only data-bearing requests use binary frames"),
        })
    }

    fn collect_group_ready(
        peers: &mut [DurablePeer; 2],
        coordinator: &SharedWalDurability,
        shared: bool,
        applied: &mut [Vec<Vec<u8>>; 2],
        results: &mut Vec<Result<Vec<PeerPacket>, matrixraft::RaftError>>,
    ) -> Vec<(u64, usize, Vec<u8>)> {
        let mut apply = |group: usize, batch: matrixraft::peer_runtime::ApplicationBatch<'_>| {
            applied[group].extend(
                batch
                    .iter()
                    .filter(|entry| !entry.payload.is_empty())
                    .map(|entry| entry.payload.to_vec()),
            );
            Ok(batch.len())
        };
        if shared {
            DurablePeer::process_ready_group_into(
                peers,
                coordinator,
                |group, _, batch| apply(group as usize - 1, batch),
                |_, _, _, _, _| panic!("unexpected checkpoint restore"),
                results,
            )
            .unwrap();
        } else {
            results.extend(
                peers
                    .iter_mut()
                    .enumerate()
                    .map(|(group, peer)| peer.process_ready_batch(|batch| apply(group, batch))),
            );
        }
        results
            .drain(..)
            .enumerate()
            .flat_map(|(group, result)| {
                result
                    .unwrap()
                    .into_iter()
                    .map(move |packet| (packet.to, group, packet.bytes))
            })
            .collect()
    }

    fn pump_direct_group_round(
        node: u64,
        root: &Path,
        connections: &mut [Option<TcpStream>],
        mut packets: Vec<(u64, usize, Vec<u8>)>,
        mut deliver_local: impl FnMut(Vec<(usize, Vec<u8>)>) -> Vec<(u64, usize, Vec<u8>)>,
    ) -> ReplicationTraffic {
        let remote_quorum = (connections.len() - 1).div_ceil(2);
        let mut traffic = ReplicationTraffic::default();
        for _ in 0..32 {
            if packets.is_empty() {
                return traffic;
            }
            let mut by_voter = (0..connections.len())
                .map(|_| Vec::new())
                .collect::<Vec<_>>();
            for (to, group, bytes) in packets.drain(..) {
                if to != node {
                    traffic.packets += 1;
                    traffic.encoded_bytes += bytes.len();
                }
                by_voter[to as usize - 1].push((group, bytes));
            }
            let local = std::mem::take(&mut by_voter[node as usize - 1]);
            if !local.is_empty() {
                packets.extend(deliver_local(local));
            }
            std::thread::scope(|scope| {
                let (send, receive) = mpsc::channel();
                let mut destinations = 0;
                for (slot, (connection, incoming)) in
                    connections.iter_mut().zip(by_voter).enumerate()
                {
                    if incoming.is_empty() {
                        continue;
                    }
                    destinations += 1;
                    let sender = send.clone();
                    scope.spawn(move || {
                        let stream = connection
                            .get_or_insert_with(|| connect(&voter_address(root, slot as u64 + 1)));
                        let reply = exchange_group_step(stream, incoming);
                        sender.send(reply.packets).unwrap();
                    });
                }
                drop(send);

                // Apply local responses as soon as a quorum of remote replies
                // arrives. Forward remaining traffic after that batch.
                let quorum = remote_quorum.min(destinations);
                let mut local = Vec::new();
                for (index, received) in receive.into_iter().enumerate() {
                    for (to, group, bytes) in received {
                        if to == node {
                            traffic.packets += 1;
                            traffic.encoded_bytes += bytes.len();
                            local.push((group, bytes));
                        } else {
                            packets.push((to, group, bytes));
                        }
                    }
                    if index + 1 == quorum && !local.is_empty() {
                        packets.extend(deliver_local(std::mem::take(&mut local)));
                    }
                }
                if !local.is_empty() {
                    packets.extend(deliver_local(local));
                }
            });
        }
        panic!("direct group exchange did not settle");
    }

    fn durable_quorum_writes() -> bool {
        std::env::var_os("MATRIXRAFT_BENCH_REPLAYABLE_QUORUM_WRITES").is_none()
    }

    fn follower_command_window() -> Duration {
        std::env::var("MATRIXRAFT_BENCH_FOLLOWER_COMMAND_WINDOW_MS")
            .ok()
            .map_or(Duration::ZERO, |milliseconds| {
                Duration::from_millis(milliseconds.parse().expect("invalid follower window"))
            })
    }

    #[test]
    #[ignore = "subprocess entry point for shared WAL TCP test"]
    fn child() {
        let Some(root) = std::env::var_os("MATRIXRAFT_PROCESS_TEST_DIR") else {
            return;
        };
        let root = Path::new(&root);
        let node: u64 = std::env::var("MATRIXRAFT_PROCESS_TEST_ID")
            .unwrap()
            .parse()
            .unwrap();
        let count: u64 = std::env::var("MATRIXRAFT_PROCESS_TEST_COUNT")
            .unwrap()
            .parse()
            .unwrap();
        let tuning = PeerTuning {
            compact_commit_watermarks: std::env::var_os("MATRIXRAFT_BENCH_COMPACT_WATERMARKS")
                .is_some(),
            short_commit_watermarks: std::env::var_os("MATRIXRAFT_BENCH_SHORT_WATERMARKS")
                .is_some(),
            compact_command_records: std::env::var_os("MATRIXRAFT_BENCH_COMPACT_COMMAND_RECORDS")
                .is_some(),
            follower_command_sync_window: follower_command_window(),
            ..Default::default()
        };
        let mut peers = [1, 2].map(|group| {
            DurablePeer::open_with_tuning(
                PeerOptions {
                    group_id: group,
                    node_id: node,
                    voters: (1..=count).collect(),
                    wal_path: root.join(format!("{node}-{group}.wal")),
                },
                tuning,
            )
            .unwrap()
        });
        let coordinator = SharedWalDurability::new(root, Duration::ZERO, peers.len()).unwrap();
        let bind = configured_voter_address(node).unwrap_or_else(|| "127.0.0.1:0".into());
        let listener = TcpListener::bind(bind).unwrap();
        let pending = root.join(format!("{node}.pending"));
        std::fs::write(&pending, listener.local_addr().unwrap().to_string()).unwrap();
        std::fs::rename(pending, root.join(format!("{node}.addr"))).unwrap();
        let mut applied: [Vec<Vec<u8>>; 2] = Default::default();
        let mut results = Vec::with_capacity(peers.len());
        let mut allocations = PeerAllocations::default();
        let mut shared = true;
        let mut ready_nanos = 0;
        let mut direct_connections = (0..count).map(|_| None).collect::<Vec<_>>();
        for connection in listener.incoming() {
            let mut stream = connection.unwrap();
            configure_stream(&stream);
            while let Some(frame) = receive_frame(&mut stream) {
                use prost::Message as _;
                let binary = matches!(
                    frame.first(),
                    Some(&GROUP_PROPOSE | &GROUP_DIRECT_PROPOSE | &GROUP_STEP)
                );
                let request = match frame.first() {
                    Some(&GROUP_PROPOSE | &GROUP_DIRECT_PROPOSE) => {
                        let entries = DirectGroup::decode(&frame[1..]).unwrap().entries;
                        let entries: [Vec<u8>; 2] = entries.try_into().unwrap();
                        let entries = entries.map(|entry| (!entry.is_empty()).then_some(entry));
                        if frame[0] == GROUP_DIRECT_PROPOSE {
                            GroupRequest::DirectPropose(entries)
                        } else {
                            GroupRequest::Propose(entries)
                        }
                    }
                    Some(&GROUP_STEP) => {
                        let frame = GroupFrame::decode(&frame[1..]).unwrap();
                        GroupRequest::Step(
                            take_group_packets(frame)
                                .into_iter()
                                .map(|(_, group, bytes)| (group, bytes))
                                .collect(),
                        )
                    }
                    _ => serde_json::from_slice(&frame).unwrap(),
                };
                if let GroupRequest::ProcessAllocations(active) = request {
                    send(&mut stream, &set_process_allocation_window(active));
                    continue;
                }
                let inspect = matches!(&request, GroupRequest::Inspect);
                let direct_target = match &request {
                    GroupRequest::DirectPropose(payloads) => {
                        Some(std::array::from_fn::<_, 2, _>(|group| {
                            applied[group].len() + usize::from(payloads[group].is_some())
                        }))
                    }
                    _ => None,
                };
                let proposal_started = direct_target.map(|_| Instant::now());
                let before = ALLOCATIONS.get();
                match request {
                    GroupRequest::UseIndependent => shared = false,
                    GroupRequest::Campaign => {
                        for peer in &mut peers {
                            peer.campaign().unwrap();
                        }
                    }
                    GroupRequest::HoldElections => {
                        for peer in &mut peers {
                            peer.set_automatic_elections(false).unwrap();
                        }
                    }
                    GroupRequest::Tick => {
                        for peer in &mut peers {
                            peer.tick().unwrap();
                        }
                    }
                    GroupRequest::Propose(payloads) | GroupRequest::DirectPropose(payloads) => {
                        for (peer, payload) in peers
                            .iter_mut()
                            .zip(payloads)
                            .filter_map(|(peer, payload)| payload.map(|payload| (peer, payload)))
                        {
                            peer.propose_with_options(
                                PeerProposalOptions {
                                    durable_command: durable_quorum_writes(),
                                    ..Default::default()
                                },
                                payload,
                            )
                            .unwrap();
                        }
                    }
                    GroupRequest::Step(packets) => {
                        for (group, bytes) in packets {
                            peers[group].step(&bytes).unwrap();
                        }
                    }
                    GroupRequest::Inspect => {}
                    GroupRequest::CloseDirectConnections => {
                        direct_connections
                            .iter_mut()
                            .for_each(|connection| *connection = None);
                    }
                    GroupRequest::ProcessAllocations(_) => unreachable!(),
                }
                let ready_started = Instant::now();
                let mut packets = collect_group_ready(
                    &mut peers,
                    &coordinator,
                    shared,
                    &mut applied,
                    &mut results,
                );
                if !inspect {
                    ready_nanos += ready_started.elapsed().as_nanos() as u64;
                }
                let proposal_ready_nanos =
                    proposal_started.map_or(0, |start| start.elapsed().as_nanos() as u64);
                let direct = direct_target.map(|target| {
                    let mut committed = false;
                    let traffic = pump_direct_group_round(
                        node,
                        root,
                        &mut direct_connections,
                        std::mem::take(&mut packets),
                        |incoming| {
                            for (group, bytes) in incoming {
                                peers[group].step(&bytes).unwrap();
                            }
                            let started = Instant::now();
                            let packets = collect_group_ready(
                                &mut peers,
                                &coordinator,
                                shared,
                                &mut applied,
                                &mut results,
                            );
                            ready_nanos += started.elapsed().as_nanos() as u64;
                            if !committed
                                && (0..2).all(|group| applied[group].len() == target[group])
                            {
                                send_frame(&mut stream, Some(GROUP_COMMITTED), &[]);
                                committed = true;
                            }
                            packets
                        },
                    );
                    assert!(committed, "direct group round must commit before replying");
                    DirectGroupReply {
                        packets: traffic.packets,
                        bytes: traffic.encoded_bytes,
                        proposal_ready_nanos,
                    }
                });
                if !inspect {
                    let after = ALLOCATIONS.get();
                    allocations.calls += after.calls - before.calls;
                    allocations.requested_bytes += after.requested_bytes - before.requested_bytes;
                }
                let mut reply = GroupReply {
                    packets,
                    applied: if inspect {
                        applied.clone()
                    } else {
                        Default::default()
                    },
                    applied_counts: std::array::from_fn(|group| applied[group].len()),
                    barriers: if shared {
                        coordinator.barriers()
                    } else {
                        peers
                            .iter()
                            .map(|peer| peer.persisted_wal_barriers().unwrap())
                            .sum()
                    },
                    wal_bytes: peers
                        .iter()
                        .map(|peer| peer.persisted_wal_bytes().unwrap())
                        .sum(),
                    allocations,
                    ready_nanos,
                    direct,
                    leaders: std::array::from_fn(|group| peers[group].is_leader()),
                };
                if binary {
                    let frame = GroupFrame {
                        packets: push_group_packets(std::mem::take(&mut reply.packets)),
                        metadata: serde_json::to_vec(&reply).unwrap(),
                    };
                    send_frame(&mut stream, None, &frame.encode_to_vec());
                } else {
                    send(&mut stream, &reply);
                }
            }
        }
    }

    #[test]
    fn shared_wal_batches_two_tcp_quorums_and_recovers_after_process_restart() {
        for count in [3, 5] {
            for payload_bytes in [64, 4096] {
                let independent = run_tcp_quorums(count, payload_bytes, 16, false, Some(1), false);
                let shared = run_tcp_quorums(count, payload_bytes, 16, true, Some(1), false);
                assert_eq!(
                    shared, independent,
                    "batching changed WAL growth or traffic with {count} voters and {payload_bytes}-byte writes",
                );
            }
        }
    }

    #[test]
    fn direct_two_group_writes_recover_after_restart() {
        let independent = run_tcp_quorums(3, 64, 4, false, Some(2), true);
        let shared = run_tcp_quorums(3, 64, 4, true, Some(2), true);
        assert_eq!(shared, independent);
    }

    #[test]
    #[ignore = "run explicitly to measure one five-voter two-quorum configuration"]
    fn five_voter_shared_quorum_measurements() {
        measure_shared_quorums(5);
    }

    #[test]
    #[ignore = "run explicitly to measure one nine-voter two-quorum configuration"]
    fn nine_voter_shared_quorum_measurements() {
        measure_shared_quorums(9);
    }

    fn measure_shared_quorums(count: u64) {
        let shared = std::env::var_os("MATRIXRAFT_BENCH_INDEPENDENT_QUORUM_WALS").is_none();
        let sparse = std::env::var_os("MATRIXRAFT_BENCH_SPARSE_QUORUM_WRITES").is_some();
        let rounds = std::env::var("MATRIXRAFT_BENCH_SHARED_QUORUM_ROUNDS").map_or(16, |value| {
            value
                .parse::<u8>()
                .ok()
                .filter(|rounds| (1..=128).contains(rounds))
                .expect("MATRIXRAFT_BENCH_SHARED_QUORUM_ROUNDS must be between 1 and 128")
        });
        let secondary_every = if sparse {
            None
        } else {
            Some(std::env::var("MATRIXRAFT_BENCH_SECONDARY_QUORUM_EVERY").map_or(1, |value| {
                value
                    .parse::<u8>()
                    .ok()
                    .filter(|interval| (1..=rounds).contains(interval))
                    .expect("MATRIXRAFT_BENCH_SECONDARY_QUORUM_EVERY must be between 1 and the number of rounds")
            }))
        };
        run_tcp_quorums(
            count,
            benchmark_payload_bytes(4096),
            rounds,
            shared,
            secondary_every,
            std::env::var_os("MATRIXRAFT_BENCH_DIRECT_GROUP_ROUNDS").is_some(),
        );
    }

    fn run_tcp_quorums(
        count: u64,
        payload_bytes: usize,
        rounds: u8,
        shared: bool,
        secondary_every: Option<u8>,
        direct: bool,
    ) -> (u64, usize, usize) {
        let sparse = secondary_every.is_none();
        let root = tempfile::tempdir().unwrap();
        let start_voter = |id| {
            let voter = Voter::start_child(
                root.path(),
                id,
                count,
                false,
                false,
                "shared_processes::child",
            );
            if !shared {
                let _: GroupReply = voter.exchange(GroupRequest::UseIndependent);
            }
            voter
        };
        let start = || (1..=count).map(start_voter).collect::<Vec<_>>();
        let parallel = std::env::var_os("MATRIXRAFT_BENCH_PARALLEL_QUORUM_DELIVERY").is_some();
        let quorum_first =
            parallel && std::env::var_os("MATRIXRAFT_BENCH_QUORUM_FIRST_DELIVERY").is_some();
        let apply_target = std::cell::Cell::new(None::<([usize; 2], Instant)>);
        let apply_observed = std::cell::Cell::new(None);
        let observe_apply = |reply: &GroupReply, received: Instant| {
            if let Some((counts, started)) = apply_target.get() {
                if reply.leaders == [true; 2] && reply.applied_counts == counts {
                    apply_observed.set(Some(received.duration_since(started)));
                    apply_target.set(None);
                }
            }
        };
        let pump = |voters: &mut [Voter],
                    mut packets: Vec<(u64, usize, Vec<u8>)>,
                    unavailable: Option<u64>| {
            let mut traffic = ReplicationTraffic::default();
            for _ in 0..32 {
                if packets.is_empty() {
                    return traffic;
                }
                let mut incoming = vec![Vec::new(); voters.len()];
                for (to, group, packet) in packets.drain(..) {
                    if unavailable == Some(to) {
                        continue;
                    }
                    traffic.packets += 1;
                    traffic.encoded_bytes += packet.len();
                    incoming[to as usize - 1].push((group, packet));
                }
                if quorum_first
                    && apply_target.get().is_some()
                    && incoming[0].is_empty()
                    && incoming[1..].iter().all(|packets| !packets.is_empty())
                {
                    let (leader, followers) = voters.split_first_mut().unwrap();
                    // The leader counts itself. Forward the first possible
                    // quorum while the remaining deliveries are still running.
                    let quorum = followers.len().div_ceil(2);
                    std::thread::scope(|scope| {
                        let (tx, rx) = mpsc::channel();
                        for (follower, input) in
                            followers.iter_mut().zip(incoming.into_iter().skip(1))
                        {
                            let tx = tx.clone();
                            scope.spawn(move || {
                                let reply: GroupReply =
                                    exchange_group_packets(follower, GroupRequest::Step(input));
                                tx.send(reply.packets).unwrap();
                            });
                        }
                        drop(tx);
                        let mut leader_input = Vec::new();
                        for received in rx.iter().take(quorum) {
                            for (to, group, bytes) in received {
                                if to == 1 {
                                    traffic.packets += 1;
                                    traffic.encoded_bytes += bytes.len();
                                    leader_input.push((group, bytes));
                                } else {
                                    packets.push((to, group, bytes));
                                }
                            }
                        }
                        if !leader_input.is_empty() {
                            let reply: GroupReply =
                                exchange_group_packets(leader, GroupRequest::Step(leader_input));
                            observe_apply(&reply, Instant::now());
                            packets.extend(reply.packets);
                        }
                        packets.extend(rx.into_iter().flatten());
                    });
                    continue;
                }
                let deliveries = voters
                    .iter_mut()
                    .zip(incoming)
                    .filter(|(_, packets)| !packets.is_empty());
                if parallel {
                    std::thread::scope(|scope| {
                        let sends: Vec<_> = deliveries
                            .map(|(voter, incoming)| {
                                scope.spawn(move || {
                                    let reply =
                                        exchange_group_packets(voter, GroupRequest::Step(incoming));
                                    (reply, Instant::now())
                                })
                            })
                            .collect();
                        for send in sends {
                            let (reply, received) = send.join().unwrap();
                            observe_apply(&reply, received);
                            packets.extend(reply.packets);
                        }
                    });
                } else {
                    for (voter, incoming) in deliveries {
                        let result: GroupReply =
                            exchange_group_packets(voter, GroupRequest::Step(incoming));
                        observe_apply(&result, Instant::now());
                        packets.extend(result.packets);
                    }
                }
            }
            panic!("TCP packet exchange did not settle");
        };
        let mut voters = start();
        let campaign: GroupReply = voters[0].exchange(GroupRequest::Campaign);
        pump(&mut voters, campaign.packets, None);
        let before: Vec<GroupReply> = voters
            .iter()
            .map(|voter| voter.exchange(GroupRequest::Inspect))
            .collect();
        let mut expected: [Vec<Vec<u8>>; 2] = Default::default();
        let mut latencies = Vec::new();
        let mut proposal_latencies = Vec::new();
        let mut leader_apply_latencies = Vec::new();
        let mut leader_apply_by_shape: [Vec<Duration>; 2] = Default::default();
        let mut traffic = ReplicationTraffic::default();
        let durable_commands = durable_quorum_writes();
        let barriers_per_append = 1 + u64::from(durable_commands);
        let mut leader_barrier_budget = 0;
        let mut paired_rounds = 0;
        let process_allocations = std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD").is_some();
        if process_allocations {
            for voter in &voters {
                let _: PeerAllocations = voter.exchange(GroupRequest::ProcessAllocations(true));
            }
        }
        if direct {
            for voter in voters.iter().skip(1) {
                voter.connection.borrow_mut().take();
            }
        }
        report_benchmark_boundary("workload", "start");
        for round in 0..rounds {
            let paired = secondary_every.is_some_and(|interval| (round + 1) % interval == 0);
            paired_rounds += usize::from(paired);
            let append_barriers = 1 + u64::from(paired && !shared);
            let payloads = [
                Some(vec![round; payload_bytes]),
                paired.then(|| vec![round + rounds; payload_bytes]),
            ];
            let expected_counts = std::array::from_fn(|group| expected[group].len());
            for (group, payload) in expected.iter_mut().zip(&payloads) {
                group.extend(payload.iter().cloned());
            }
            let started = Instant::now();
            let (leader_apply, exchange) = if direct {
                let (leader_apply, reply) = voters[0].with_connection(|stream| {
                    send_frame(stream, Some(GROUP_DIRECT_PROPOSE), &group_entries(payloads));
                    let committed =
                        receive_frame(stream).expect("group voter closed before applying");
                    assert_eq!(committed, [GROUP_COMMITTED]);
                    (started.elapsed(), receive_group_reply(stream))
                });
                assert_eq!(
                    reply.applied_counts,
                    std::array::from_fn(|group| expected[group].len())
                );
                assert_eq!(
                    reply.barriers - before[0].barriers,
                    leader_barrier_budget + barriers_per_append * append_barriers
                );
                assert!(reply.packets.is_empty());
                let direct = reply.direct.expect("missing direct round measurements");
                proposal_latencies.push(Duration::from_nanos(direct.proposal_ready_nanos));
                (
                    leader_apply,
                    ReplicationTraffic {
                        packets: direct.packets,
                        encoded_bytes: direct.bytes,
                    },
                )
            } else {
                let proposed = exchange_group_packets(&voters[0], GroupRequest::Propose(payloads));
                proposal_latencies.push(started.elapsed());
                assert_eq!(proposed.applied_counts, expected_counts);
                assert_eq!(
                    proposed.barriers - before[0].barriers,
                    leader_barrier_budget + append_barriers
                );
                apply_target.set(Some((
                    std::array::from_fn(|group| expected[group].len()),
                    started,
                )));
                let exchange = pump(&mut voters, proposed.packets, None);
                (
                    apply_observed
                        .take()
                        .expect("leader must apply the entire round"),
                    exchange,
                )
            };
            leader_apply_latencies.push(leader_apply);
            leader_apply_by_shape[usize::from(paired)].push(leader_apply);
            leader_barrier_budget += barriers_per_append * append_barriers;
            latencies.push(started.elapsed());
            traffic.packets += exchange.packets;
            traffic.encoded_bytes += exchange.encoded_bytes;
        }
        let follower_window = follower_command_window();
        if !follower_window.is_zero() {
            assert!(durable_commands, "follower batching needs durable commands");
            if direct {
                let _: GroupReply = voters[0].exchange(GroupRequest::CloseDirectConnections);
            }
            let started = Instant::now();
            std::thread::sleep(follower_window);
            let pending_counts = std::array::from_fn(|group| expected[group].len());
            for voter in voters.iter().skip(1) {
                let reply: GroupReply = voter.exchange(GroupRequest::Tick);
                assert_eq!(reply.applied_counts, pending_counts);
                assert!(reply.packets.is_empty());
            }
            println!(
                "follower_commit_window_ms={} final_follower_drain_us={}",
                follower_window.as_millis(),
                started.elapsed().as_micros(),
            );
        }
        report_benchmark_boundary("workload", "end");
        if direct && follower_window.is_zero() {
            let _: GroupReply = voters[0].exchange(GroupRequest::CloseDirectConnections);
        }
        if process_allocations {
            let mut total = PeerAllocations::default();
            for voter in &voters {
                let result: PeerAllocations =
                    voter.exchange(GroupRequest::ProcessAllocations(false));
                total.calls += result.calls;
                total.requested_bytes += result.requested_bytes;
            }
            assert!(total.calls > 0 && total.requested_bytes > 0);
            println!(
                "process_allocation_voters={count} allocation_calls={} requested_allocation_bytes={}",
                total.calls, total.requested_bytes,
            );
        }
        let mut wal_bytes = 0;
        let mut total_barriers = 0;
        let mut leader_barriers = 0;
        let mut voter_ready_nanos = 0;
        let mut allocations = PeerAllocations::default();
        for (index, (voter, initial)) in voters.iter().zip(&before).enumerate() {
            let reply: GroupReply = voter.exchange(GroupRequest::Inspect);
            assert_eq!(reply.applied, expected);
            wal_bytes += reply.wal_bytes - initial.wal_bytes;
            voter_ready_nanos += reply.ready_nanos - initial.ready_nanos;
            let barriers = reply.barriers - initial.barriers;
            total_barriers += barriers;
            if index == 0 {
                leader_barriers = barriers;
            }
            allocations.calls += reply.allocations.calls - initial.allocations.calls;
            allocations.requested_bytes +=
                reply.allocations.requested_bytes - initial.allocations.requested_bytes;
        }
        assert_eq!(leader_barriers, leader_barrier_budget);
        if follower_window.is_zero() {
            assert_eq!(total_barriers, count * leader_barrier_budget);
        } else {
            let append_barriers = leader_barrier_budget / barriers_per_append;
            let minimum = leader_barrier_budget + (count - 1) * append_barriers;
            assert!((minimum..=count * leader_barrier_budget).contains(&total_barriers));
        }
        latencies.sort_unstable();
        proposal_latencies.sort_unstable();
        leader_apply_latencies.sort_unstable();
        let submitted = (rounds as usize + paired_rounds) * payload_bytes;
        let mode = if shared { "shared" } else { "independent" };
        println!(
            "tcp_groups=2 mode={mode} direct={direct} sparse={sparse} parallel={parallel} voters={count} rounds={rounds} payload_bytes={payload_bytes} submitted_bytes={submitted} \
             leader_barriers={leader_barriers} total_barriers={total_barriers} \
             wal_bytes={wal_bytes} raft_packets={} raft_bytes={} allocation_calls={} \
             requested_allocation_bytes={} voter_ready_total_us={} router_proposal_p50_us={} router_round_p50_us={} router_round_max_us={} router_round_p99_us={} paired_rounds={paired_rounds} durable_commands={durable_commands} quorum_first={} router_leader_apply_p50_us={} router_leader_apply_p99_us={}",
            traffic.packets,
            traffic.encoded_bytes,
            allocations.calls,
            allocations.requested_bytes,
            voter_ready_nanos / 1000,
            proposal_latencies[(proposal_latencies.len() - 1) / 2].as_micros(),
            latencies[(latencies.len() - 1) / 2].as_micros(),
            latencies.last().unwrap().as_micros(),
            latencies[(latencies.len() * 99).div_ceil(100) - 1].as_micros(),
            quorum_first || direct,
            leader_apply_latencies[(leader_apply_latencies.len() - 1) / 2].as_micros(),
            leader_apply_latencies[(leader_apply_latencies.len() * 99).div_ceil(100) - 1].as_micros(),
        );
        for (index, latencies) in leader_apply_by_shape.iter_mut().enumerate() {
            if latencies.is_empty() {
                continue;
            }
            latencies.sort_unstable();
            println!(
                "leader_apply_round_groups={} samples={} p50_us={} p99_us={}",
                index + 1,
                latencies.len(),
                latencies[(latencies.len() - 1) / 2].as_micros(),
                latencies[(latencies.len() * 99).div_ceil(100) - 1].as_micros(),
            );
        }
        drop(voters);
        let mut recovered = start();
        for voter in &recovered {
            let reply: GroupReply = voter.exchange(GroupRequest::Inspect);
            assert_eq!(reply.applied, expected);
        }
        let election: GroupReply = recovered[1].exchange(GroupRequest::Campaign);
        pump(&mut recovered, election.packets, None);
        let payloads = [vec![0xa1; payload_bytes], vec![0xb2; payload_bytes]];
        for (group, payload) in expected.iter_mut().zip(&payloads) {
            group.push(payload.clone());
        }
        let proposed: GroupReply = recovered[1].exchange(GroupRequest::Propose(payloads.map(Some)));
        pump(&mut recovered, proposed.packets, None);
        if !follower_window.is_zero() {
            std::thread::sleep(follower_window);
        }
        for (index, voter) in recovered.iter().enumerate() {
            let reply: GroupReply = voter.exchange(GroupRequest::Inspect);
            assert!(
                reply.applied == expected,
                "voter {} missed a post-restart write",
                index + 1
            );
        }
        recovered[1].stop();
        // Keep one candidate eligible so the two groups can elect the same
        // replacement without depending on their randomized timeout order.
        for (index, voter) in recovered.iter().enumerate() {
            if index != 1 && index != 2 {
                let _: GroupReply = voter.exchange(GroupRequest::HoldElections);
            }
        }
        let mut elected = false;
        for _ in 0..60 {
            for index in 0..recovered.len() {
                if index != 1 {
                    let tick: GroupReply = recovered[index].exchange(GroupRequest::Tick);
                    pump(&mut recovered, tick.packets, Some(2));
                }
            }
            let candidate: GroupReply = recovered[2].exchange(GroupRequest::Inspect);
            if candidate.leaders == [true; 2] {
                elected = true;
                break;
            }
        }
        assert!(
            elected,
            "both groups must elect through their normal tick path"
        );
        let payloads = [vec![0xc3; payload_bytes], vec![0xd4; payload_bytes]];
        for (group, payload) in expected.iter_mut().zip(&payloads) {
            group.push(payload.clone());
        }
        let proposed: GroupReply = recovered[2].exchange(GroupRequest::Propose(payloads.map(Some)));
        pump(&mut recovered, proposed.packets, Some(2));
        if !follower_window.is_zero() {
            std::thread::sleep(follower_window);
        }
        for (index, voter) in recovered.iter().enumerate() {
            if index != 1 {
                let reply: GroupReply = voter.exchange(GroupRequest::Inspect);
                assert!(
                    reply.applied == expected,
                    "voter {} missed a post-failover write",
                    index + 1
                );
            }
        }
        recovered[1] = start_voter(2);
        let stale: GroupReply = recovered[1].exchange(GroupRequest::Inspect);
        for (applied, current) in stale.applied.iter().zip(&expected) {
            assert_eq!(applied, &current[..current.len() - 1]);
        }
        for _ in 0..4 {
            let heartbeat: GroupReply = recovered[2].exchange(GroupRequest::Tick);
            pump(&mut recovered, heartbeat.packets, None);
        }
        if !follower_window.is_zero() {
            std::thread::sleep(follower_window);
        }
        for (index, voter) in recovered.iter().enumerate() {
            let reply: GroupReply = voter.exchange(GroupRequest::Inspect);
            assert!(
                reply.applied == expected,
                "voter {} missed a catch-up write",
                index + 1
            );
        }
        (wal_bytes, traffic.packets, traffic.encoded_bytes)
    }
}
#[derive(Default)]
struct ReplicationTraffic {
    packets: usize,
    encoded_bytes: usize,
}

fn deliver(voters: &[Voter], packets: Vec<(u64, Vec<u8>)>) -> ReplicationTraffic {
    deliver_excluding(voters, packets, None)
}

fn deliver_excluding(
    voters: &[Voter],
    packets: Vec<(u64, Vec<u8>)>,
    unavailable: Option<u64>,
) -> ReplicationTraffic {
    let mut queue: VecDeque<_> = packets.into();
    let mut traffic = ReplicationTraffic::default();
    for _ in 0..10_000 {
        let Some((to, bytes)) = queue.pop_front() else {
            return traffic;
        };
        if unavailable == Some(to) {
            continue;
        }
        traffic.packets += 1;
        traffic.encoded_bytes += bytes.len();
        assert!((1..=voters.len() as u64).contains(&to));
        queue.extend(
            voters[to as usize - 1]
                .request(Request::Step(bytes))
                .packets,
        );
    }
    panic!("packet exchange did not settle");
}

fn deliver_parallel_excluding(
    voters: &mut [Voter],
    mut packets: Vec<(u64, Vec<u8>)>,
    unavailable: u64,
) {
    let mut delivered = 0;
    while !packets.is_empty() {
        let mut incoming = (0..voters.len()).map(|_| Vec::new()).collect::<Vec<_>>();
        for (to, bytes) in std::mem::take(&mut packets) {
            delivered += 1;
            assert!(
                delivered <= 10_000,
                "parallel packet exchange did not settle"
            );
            if to != unavailable {
                incoming[to as usize - 1].push(bytes);
            }
        }
        std::thread::scope(|scope| {
            let sends: Vec<_> = voters
                .iter_mut()
                .zip(incoming)
                .filter(|(_, packets)| !packets.is_empty())
                .map(|(voter, incoming)| {
                    scope.spawn(move || voter.request(Request::StepBatch(incoming)))
                })
                .collect();
            for send in sends {
                packets.extend(send.join().unwrap().packets);
            }
        });
    }
}
fn deliver_batched(voters: &[Voter], mut packets: Vec<(u64, Vec<u8>)>) -> ReplicationTraffic {
    let mut traffic = ReplicationTraffic::default();
    while !packets.is_empty() {
        let mut destinations = BTreeMap::<u64, Vec<Vec<u8>>>::new();
        for (to, bytes) in std::mem::take(&mut packets) {
            assert!((1..=voters.len() as u64).contains(&to));
            destinations.entry(to).or_default().push(bytes);
        }
        for (to, pending) in destinations {
            for batch in pending.chunks(16) {
                traffic.packets += batch.len();
                traffic.encoded_bytes += batch.iter().map(Vec::len).sum::<usize>();
                assert!(traffic.packets <= 10_000, "packet exchange did not settle");
                packets.extend(
                    voters[to as usize - 1]
                        .request(Request::StepBatch(batch.to_vec()))
                        .packets,
                );
            }
        }
    }
    traffic
}

#[test]
fn independent_tcp_witnesses_join_filter_payloads_and_recover_roles_and_commands() {
    let root = tempfile::tempdir().unwrap();
    let start = || {
        (1..=4)
            .map(|id| Voter::start_inner(root.path(), id, 4, true))
            .collect::<Vec<_>>()
    };
    let voters = start();
    for voter in &voters {
        deliver(&voters, voter.request(Request::Inspect).packets);
    }
    deliver(&voters, voters[0].request(Request::Campaign).packets);
    deliver(&voters, voters[0].request(Request::AddWitness(4)).packets);
    for _ in 0..25 {
        deliver(&voters, voters[0].request(Request::Tick).packets);
    }
    let ordinary = b"tcp-ordinary-payload-not-kept-by-witness".to_vec();
    let command = b"tcp-durable-command-kept-by-witness".to_vec();
    deliver(
        &voters,
        voters[0]
            .request(Request::Propose(ordinary.clone()))
            .packets,
    );
    deliver(
        &voters,
        voters[0]
            .request(Request::ProposeCommand(command.clone()))
            .packets,
    );
    for _ in 0..4 {
        deliver(&voters, voters[0].request(Request::Tick).packets);
    }
    let verify = |voters: &[Voter]| {
        for (index, voter) in voters.iter().enumerate() {
            let reply = voter.request(Request::Inspect);
            let membership = reply.membership.unwrap();
            assert_eq!(membership.voters, vec![1, 2, 3, 4]);
            assert!(membership.outgoing.is_empty());
            assert_eq!(membership.witnesses, vec![3, 4]);
            assert_eq!(
                reply.applied,
                if index >= 2 {
                    vec![command.clone()]
                } else {
                    vec![ordinary.clone(), command.clone()]
                }
            );
        }
    };
    verify(&voters);
    for id in [3, 4] {
        let bytes = std::fs::read(root.path().join(format!("{id}.wal"))).unwrap();
        assert!(!bytes.windows(ordinary.len()).any(|part| part == ordinary));
        assert!(bytes.windows(command.len()).any(|part| part == command));
        assert!(voters[id as usize - 1]
            .request(Request::WitnessCampaignForbidden)
            .packets
            .is_empty());
    }
    drop(voters);
    let voters = start();
    verify(&voters);
}

#[test]
fn independent_tcp_nonvoting_witnesses_replicate_but_do_not_commit_or_elect() {
    let root = tempfile::tempdir().unwrap();
    let start = || {
        (1..=4)
            .map(|id| Voter::start_inner(root.path(), id, 4, true))
            .collect::<Vec<_>>()
    };
    let voters = start();
    for voter in &voters {
        deliver(&voters, voter.request(Request::Inspect).packets);
    }
    deliver(&voters, voters[0].request(Request::Campaign).packets);
    deliver(&voters, voters[0].request(Request::AddWitness(4)).packets);
    for _ in 0..25 {
        deliver(&voters, voters[0].request(Request::Tick).packets);
    }
    deliver(
        &voters,
        voters[0].request(Request::WitnessVoting(false)).packets,
    );
    for _ in 0..25 {
        deliver(&voters, voters[0].request(Request::Tick).packets);
    }
    let exchange_except = |voters: &[Voter], packets: Vec<(u64, Vec<u8>)>, blocked: u64| {
        let mut queue: VecDeque<_> = packets.into();
        for _ in 0..10000 {
            let Some((to, bytes)) = queue.pop_front() else {
                return;
            };
            if to != blocked {
                queue.extend(
                    voters[to as usize - 1]
                        .request(Request::Step(bytes))
                        .packets,
                );
            }
        }
        panic!("filtered packet exchange did not settle");
    };
    let ordinary = b"ordinary-data-needs-data-votes".to_vec();
    let command = b"command-needs-data-votes".to_vec();
    exchange_except(
        &voters,
        voters[0]
            .request(Request::Propose(ordinary.clone()))
            .packets,
        2,
    );
    exchange_except(
        &voters,
        voters[0]
            .request(Request::ProposeCommand(command.clone()))
            .packets,
        2,
    );
    assert!(voters[0].request(Request::Inspect).applied.is_empty());
    for _ in 0..5 {
        deliver(&voters, voters[0].request(Request::Tick).packets);
    }
    let verify = |voters: &[Voter]| {
        for (index, voter) in voters.iter().enumerate() {
            let reply = voter.request(Request::Inspect);
            let membership = reply.membership.unwrap();
            assert_eq!(membership.voters, vec![1, 2]);
            assert_eq!(membership.witnesses, vec![3, 4]);
            assert_eq!(membership.nonvoting_witnesses, vec![3, 4]);
            assert!(!membership.witness_voting);
            assert!(membership.outgoing.is_empty());
            assert_eq!(
                reply.applied,
                if index >= 2 {
                    vec![command.clone()]
                } else {
                    vec![ordinary.clone(), command.clone()]
                }
            );
        }
    };
    verify(&voters);
    drop(voters);
    let voters = start();
    verify(&voters);
    exchange_except(
        &voters,
        voters[1].request(Request::ForceCampaign).packets,
        1,
    );
    assert!(
        !voters[1]
            .request(Request::Inspect)
            .membership
            .unwrap()
            .leader
    );
}

#[test]
fn independent_tcp_bootstrap_data_only_voting_uses_only_data_election_votes() {
    let root = tempfile::tempdir().unwrap();
    let start = || {
        (1..=4)
            .map(|id| Voter::start_with_bootstrap(root.path(), id, 4, true, true))
            .collect::<Vec<_>>()
    };
    let voters = start();
    for voter in &voters {
        let membership = voter.request(Request::Inspect).membership.unwrap();
        assert!(!membership.witness_voting);
        assert_eq!(membership.voters, vec![1, 2]);
        assert_eq!(membership.nonvoting_witnesses, vec![3]);
    }
    let requests = voters[0].request(Request::ForceCampaign).packets;
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|packet| packet.0 == 2));
    assert!(
        !voters[0]
            .request(Request::Inspect)
            .membership
            .unwrap()
            .leader
    );
    deliver(&voters, requests);
    assert!(
        voters[0]
            .request(Request::Inspect)
            .membership
            .unwrap()
            .leader
    );
    let ordinary = b"bootstrap-ordinary-data".to_vec();
    let command = b"bootstrap-durable-command".to_vec();
    deliver(
        &voters,
        voters[0]
            .request(Request::Propose(ordinary.clone()))
            .packets,
    );
    deliver(
        &voters,
        voters[0]
            .request(Request::ProposeCommand(command.clone()))
            .packets,
    );
    for _ in 0..4 {
        deliver(&voters, voters[0].request(Request::Tick).packets);
    }
    drop(voters);
    let voters = start();
    for (index, voter) in voters.iter().enumerate() {
        let reply = voter.request(Request::Inspect);
        let membership = reply.membership.unwrap();
        assert!(!membership.witness_voting);
        assert_eq!(membership.voters, vec![1, 2]);
        assert_eq!(membership.nonvoting_witnesses, vec![3]);
        assert_eq!(
            reply.applied,
            match index {
                0 | 1 => vec![ordinary.clone(), command.clone()],
                2 => vec![command.clone()],
                _ => Vec::new(),
            }
        );
    }
}

fn report_benchmark_boundary(phase: &str, boundary: &str) {
    if std::env::var_os("MATRIXRAFT_BENCH_REPORT_WINDOW").is_some() {
        let micros = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_micros();
        eprintln!("{phase}_{boundary}_unix_us={micros}");
    }
}

fn assert_application_history(voter: &Voter, expected: &[Vec<u8>]) {
    // Keep each JSON response below the frame limit, including byte escaping.
    const CHECK_SIZE: usize = 128;
    assert_eq!(
        voter.request(Request::AppliedCount).applied_count,
        Some(expected.len())
    );
    for (batch, entries) in expected.chunks(CHECK_SIZE).enumerate() {
        let start = batch * CHECK_SIZE;
        let end = start + entries.len();
        assert_eq!(
            voter.request(Request::InspectRange { start, end }).applied,
            entries
        );
    }
}

fn run_durable_batch(
    count: u64,
    payload_bytes: usize,
    proposals: usize,
    batch_size: usize,
    receive_batch: bool,
    multi_entry: bool,
) -> (u64, ReplicationTraffic, PeerAllocations) {
    let root = tempfile::tempdir().unwrap();
    let start = || {
        (1..=count)
            .map(|id| Voter::start(root.path(), id, count))
            .collect::<Vec<_>>()
    };
    let voters = start();
    let exchange = |voters: &[Voter], packets| {
        if receive_batch {
            deliver_batched(voters, packets)
        } else {
            deliver(voters, packets)
        }
    };
    exchange(&voters, voters[0].request(Request::Campaign).packets);
    let before: Vec<_> = voters
        .iter()
        .map(|voter| voter.request(Request::Inspect))
        .collect();
    let expected: Vec<_> = (0..proposals)
        .map(|value| vec![value as u8; payload_bytes])
        .collect();
    let mut traffic = ReplicationTraffic::default();
    let mut exchange_times = Vec::new();
    let mut commit_times = Vec::new();
    let direct = std::env::var_os("MATRIXRAFT_BENCH_DIRECT_WRITES").is_some();
    if direct {
        for voter in &voters[1..] {
            voter.connection.borrow_mut().take();
        }
        // Open the replication connections before measuring steady-state writes.
        assert!(
            voters[0].direct_heartbeat().packets > 0,
            "warmup heartbeat did not reach the followers"
        );
    }
    let remote_allocations = std::env::var_os("MATRIXRAFT_BENCH_REMOTE_ALLOCATIONS").is_some();
    if remote_allocations {
        assert!(std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD").is_none());
        for voter in &voters {
            voter.request(Request::StartProcessAllocations);
        }
    }
    let process_counters = std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD").map(|_| {
        (1..=count)
            .map(|id| root.path().join(format!("{id}.alloc")))
            .collect::<Vec<_>>()
    });
    if let Some(paths) = &process_counters {
        for path in paths {
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .write_all(&1u64.to_le_bytes())
                .unwrap();
        }
    }
    let mut acknowledged_at = if measure_follower_apply() {
        assert!(
            direct && batch_size == 1,
            "follower timing requires direct single writes"
        );
        Vec::with_capacity(proposals)
    } else {
        Vec::new()
    };
    let gate_workload = std::env::var("MATRIXRAFT_BENCH_GATE_WRITE_WORKLOAD").ok();
    let gate_width = if gate_workload.as_deref() == Some("batched_writes") {
        16
    } else {
        batch_size
    };
    let mut gate_times = Vec::new();
    let mut gate_started = None;
    if gate_workload.is_some() {
        assert!(
            direct && proposals.is_multiple_of(gate_width) && gate_width.is_multiple_of(batch_size)
        );
    }
    report_benchmark_boundary("workload", "start");
    let workload_start = Instant::now();
    for (batch_index, entries) in expected.chunks(batch_size).enumerate() {
        let started = Instant::now();
        let first = batch_index * batch_size;
        if gate_workload.is_some() && first.is_multiple_of(gate_width) {
            gate_started = Some(started);
        }
        let batch = if direct {
            let (committed, traffic) = voters[0].direct_write(entries, multi_entry);
            if let Some(start) =
                gate_started.filter(|_| (first + entries.len()).is_multiple_of(gate_width))
            {
                gate_started = None;
                gate_times.push(committed.acknowledged.duration_since(start).as_nanos());
            }
            if let Some(at) = committed.acknowledged_unix_us {
                acknowledged_at.push(at);
            }
            commit_times.push(committed);
            traffic
        } else {
            let request = if multi_entry {
                Request::ProposeGroup(entries.to_vec())
            } else if batch_size == 1 {
                Request::Propose(entries[0].clone())
            } else {
                Request::ProposeBatch(entries.to_vec())
            };
            let reply = voters[0].request(request);
            exchange(&voters, reply.packets)
        };
        exchange_times.push(started.elapsed());
        traffic.packets += batch.packets;
        traffic.encoded_bytes += batch.encoded_bytes;
    }
    let workload_elapsed = workload_start.elapsed();
    report_benchmark_boundary("workload", "end");
    if direct {
        let overlap = std::env::var_os("MATRIXRAFT_BENCH_OVERLAP_WRITE_REPLIES").is_some();
        let defer = std::env::var_os("MATRIXRAFT_BENCH_DEFER_COMMIT_BROADCAST").is_some();
        if overlap || defer {
            let drained = if defer {
                // The heartbeat exchange also drains any pending worker replies.
                voters[0].direct_heartbeat()
            } else {
                voters[0].direct_control(BINARY_DRAIN_DIRECT_REPLIES)
            };
            traffic.packets += drained.packets;
            traffic.encoded_bytes += drained.encoded_bytes;
            report_benchmark_boundary("replication_drain", "end");
        }
    }
    if let Some(paths) = process_counters {
        for path in &paths {
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .write_all(&0u64.to_le_bytes())
                .unwrap();
        }
        std::thread::sleep(Duration::from_millis(50));
        let mut calls = 0;
        let mut bytes = 0;
        for path in paths {
            let record = std::fs::read(path).unwrap();
            assert_eq!(record.len(), 24);
            calls += u64::from_le_bytes(record[8..16].try_into().unwrap());
            bytes += u64::from_le_bytes(record[16..24].try_into().unwrap());
        }
        assert!(calls > 0 && bytes > 0);
        println!(
            "process_allocation_voters={count} proposals={proposals} \
             allocation_calls={calls} requested_allocation_bytes={bytes}"
        );
    }
    if direct {
        voters[0].request(Request::CloseDirectPeers);
    }
    if remote_allocations {
        let mut total = PeerAllocations::default();
        for voter in &voters {
            let sample = voter
                .request(Request::StopProcessAllocations)
                .allocations
                .unwrap();
            total.calls += sample.calls;
            total.requested_bytes += sample.requested_bytes;
        }
        assert!(total.calls > 0 && total.requested_bytes > 0);
        println!(
            "remote_process_allocation_voters={count} proposals={proposals} allocation_calls={} requested_allocation_bytes={}",
            total.calls, total.requested_bytes
        );
    }
    let mut allocations = PeerAllocations::default();
    let mut growth = 0;
    for (voter, initial) in voters.iter().zip(before) {
        let reply = voter.request(Request::InspectRange { start: 0, end: 0 });
        assert_application_history(voter, &expected);
        growth += reply.logical_wal_bytes.unwrap() - initial.logical_wal_bytes.unwrap();
        let before = initial.allocations.unwrap();
        let after = reply.allocations.unwrap();
        allocations.calls += after.calls - before.calls;
        allocations.requested_bytes += after.requested_bytes - before.requested_bytes;
    }
    assert!(allocations.calls > 0 && allocations.requested_bytes > 0);
    let apply_times = measure_follower_apply().then(|| {
        assert_eq!(acknowledged_at.len(), proposals);
        let times: Vec<Vec<u128>> = voters
            .iter()
            .map(|voter| voter.exchange(Request::ApplyTimes))
            .collect();
        for series in &times {
            assert_eq!(series.len(), proposals);
            assert!(series.windows(2).all(|pair| pair[0] <= pair[1]));
        }
        (acknowledged_at, times)
    });
    // Kill every process without a graceful flush; acknowledged WAL writes must survive.
    drop(voters);
    let recovered = start();
    // Cold peers replay Ready on an exchange. Route any packets before
    // sampling the applied count, which intentionally leaves Ready untouched.
    for voter in &recovered {
        deliver(
            &recovered,
            voter
                .request(Request::InspectRange { start: 0, end: 0 })
                .packets,
        );
    }
    for voter in &recovered {
        assert_application_history(voter, &expected);
    }
    println!(
        "restart_verified_writes={} restart_verified_voters={}",
        expected.len(),
        recovered.len()
    );
    if let Some(workload) = gate_workload {
        assert_eq!(gate_times.len() * gate_width, proposals);
        println!(
            "gate_write_samples={}",
            serde_json::json!({
                "workload": workload,
                "payload_bytes": payload_bytes,
                "operations_per_timed_iteration": gate_width,
                "timed_set_nanos": gate_times,
            }),
        );
    }
    if let Some((acknowledged_at, apply_times)) = apply_times {
        println!(
            "follower_apply_times={}",
            serde_json::json!({
                "client_ack_unix_us": acknowledged_at,
                "voter_apply_unix_us": apply_times,
            }),
        );
    }
    exchange_times.sort_unstable();
    if direct {
        report_write_quorum_latency(&mut commit_times);
    }
    let submitted_bytes = expected.len() * payload_bytes;
    println!(
        "voters={count} payload={payload_bytes} entries_per_exchange={batch_size} \
         receive_batch={receive_batch} grouped={multi_entry} direct={direct} samples={} \
         proposals={} submitted_bytes={submitted_bytes} \
         workload_elapsed_us={} workload_ops_per_sec={:.2} \
         wal_growth_bytes={growth} wal_bytes_per_payload_byte={:.4} \
         raft_packets={} raft_bytes={} raft_bytes_per_payload_byte={:.4} \
         peer_allocation_calls={} peer_allocation_requested_bytes={} \
         router_exchange_p50_us={} router_exchange_p99_us={} router_exchange_max_us={}",
        exchange_times.len(),
        expected.len(),
        workload_elapsed.as_micros(),
        expected.len() as f64 / workload_elapsed.as_secs_f64(),
        growth as f64 / submitted_bytes as f64,
        traffic.packets,
        traffic.encoded_bytes,
        traffic.encoded_bytes as f64 / submitted_bytes as f64,
        allocations.calls,
        allocations.requested_bytes,
        exchange_times[(exchange_times.len() - 1) / 2].as_micros(),
        exchange_times[(exchange_times.len() * 99).div_ceil(100) - 1].as_micros(),
        exchange_times.last().unwrap().as_micros(),
    );
    (growth, traffic, allocations)
}

fn report_write_quorum_latency(commit_times: &mut [QuorumMeasurement]) -> u128 {
    println!(
        "first_client_quorum_us={}",
        commit_times[0].client_time.as_micros()
    );
    let mut values = Vec::with_capacity(commit_times.len());
    values.extend(commit_times[1..].iter().map(|m| m.client_time.as_micros()));
    if !values.is_empty() {
        values.sort_unstable();
        println!(
            "subsequent_client_quorum_samples={} subsequent_client_quorum_p50_us={} subsequent_client_quorum_p99_us={}",
            values.len(),
            values[(values.len() - 1) / 2],
            values[(values.len() * 99).div_ceil(100) - 1],
        );
    }
    commit_times.sort_unstable_by_key(|sample| sample.client_time);
    let p50 = &commit_times[(commit_times.len() - 1) / 2];
    let p99 = &commit_times[(commit_times.len() * 99).div_ceil(100) - 1];
    let slowest = commit_times.last().unwrap();
    println!(
        "client_quorum_samples={} client_quorum_p50_us={} client_quorum_p99_us={}",
        commit_times.len(),
        p50.client_time.as_micros(),
        p99.client_time.as_micros(),
    );
    let phases: [(&str, fn(&QuorumMeasurement) -> u128); 3] = [
        ("initial_ready", |sample| {
            u128::from(sample.initial_ready_us)
        }),
        ("post_ready", |sample| u128::from(sample.post_ready_us)),
        ("outside_ready", |sample| {
            sample.client_time.as_micros().saturating_sub(
                u128::from(sample.initial_ready_us) + u128::from(sample.post_ready_us),
            )
        }),
    ];
    for (phase, read) in phases {
        values.clear();
        values.extend(commit_times.iter().map(read));
        values.sort_unstable();
        println!(
            "quorum_latency_phase phase={phase} samples={} p50_us={} p99_us={} max_us={}",
            values.len(),
            values[(values.len() - 1) / 2],
            values[(values.len() * 99).div_ceil(100) - 1],
            values.last().unwrap(),
        );
    }
    for (rank, sample) in [("p50", p50), ("p99", p99), ("max", slowest)] {
        let client = sample.client_time.as_micros();
        let measured = u128::from(sample.initial_ready_us) + u128::from(sample.post_ready_us);
        println!(
            "quorum_latency_component rank={rank} client_us={client} \
             initial_ready_us={} post_ready_us={} outside_ready_us={} ready_started_unix_us={}",
            sample.initial_ready_us,
            sample.post_ready_us,
            client.saturating_sub(measured),
            sample.ready_started_unix_us,
        );
    }
    p99.client_time.as_micros()
}

#[test]
#[ignore = "run explicitly to measure three-voter writes around leader failover"]
fn three_voter_write_failover_measurements() {
    run_write_failover_measurements(3, benchmark_payload_bytes(4096));
}

#[test]
#[ignore = "run explicitly to measure five-voter writes around leader failover"]
fn five_voter_write_failover_measurements() {
    run_write_failover_measurements(5, benchmark_payload_bytes(4096));
}

#[test]
#[ignore = "run explicitly to measure write failover with nine voters"]
fn nine_voter_write_failover_measurements() {
    run_write_failover_measurements(9, benchmark_payload_bytes(4096));
}

fn run_write_failover_measurements(count: u64, payload_bytes: usize) {
    const POST_FAILOVER_WRITES: usize = 256;
    let seed_writes = std::env::var("MATRIXRAFT_BENCH_FAILOVER_SEED_WRITES").map_or(256, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|count| (1..=256).contains(count))
            .expect("MATRIXRAFT_BENCH_FAILOVER_SEED_WRITES must be between 1 and 256")
    });
    let batch_size = std::env::var("MATRIXRAFT_BENCH_FAILOVER_BATCH_SIZE").map_or(1, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|size| (1..=16).contains(size))
            .expect("MATRIXRAFT_BENCH_FAILOVER_BATCH_SIZE must be between 1 and 16")
    });
    let root = tempfile::tempdir().unwrap();
    let start = |id| Voter::start(root.path(), id, count);
    let mut voters: Vec<_> = (1..=count).map(start).collect();
    deliver(&voters, voters[0].request(Request::Campaign).packets);

    let defer_commit = std::env::var_os("MATRIXRAFT_BENCH_DEFER_COMMIT_BROADCAST").is_some();
    let tick_ms = election_tick_millis();
    let random_payloads = std::env::var_os("MATRIXRAFT_BENCH_RANDOM_PAYLOADS").is_some();
    let mut fill_payload = benchmark_payload_filler(random_payloads);
    let mut payload = |size, value| {
        let mut bytes = vec![0; size];
        fill_payload(&mut bytes, value);
        bytes
    };
    let mut expected = Vec::with_capacity(seed_writes + 1 + POST_FAILOVER_WRITES);
    for round in 0..seed_writes {
        let payload = payload(payload_bytes, round as u8);
        deliver(
            &voters,
            voters[0].request(Request::Propose(payload.clone())).packets,
        );
        expected.push(payload);
    }
    if defer_commit {
        for _ in 0..200 / tick_ms {
            deliver(&voters, voters[0].request(Request::Tick).packets);
        }
    }
    for voter in &voters {
        assert_eq!(voter.request(Request::Inspect).applied, expected);
    }

    let failed_at = Instant::now();
    voters[0].stop();
    let stop_us = failed_at.elapsed().as_micros();
    for voter in &voters[1..] {
        voter.request(Request::SuppressDirectVoter(Some(1)));
    }
    let direct_election = std::env::var_os("MATRIXRAFT_BENCH_DIRECT_ELECTION").is_some();
    let reuse_election = direct_election
        && std::env::var_os("MATRIXRAFT_BENCH_REUSE_ELECTION_CONNECTIONS").is_some();
    let probe_interval = Duration::from_millis(100);
    let probe = payload(payload_bytes, 0x5a);
    let mut attempts = 0;
    let mut tick_elapsed = Duration::ZERO;
    let mut first_tick_with_packets = None;
    let (leader, probe_scheduled, probe_started, probe_latency) = (0..=60)
        .find_map(|slot| {
            let deadline = failed_at + probe_interval * slot;
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
            let mut try_probe = |index: usize| {
                attempts += 1;
                let started = failed_at.elapsed();
                voters[index]
                    .try_direct_write(std::slice::from_ref(&probe), false)
                    .map(|(measurement, _)| {
                        (
                            index,
                            deadline - failed_at,
                            started,
                            measurement.client_time,
                        )
                    })
            };
            if slot != 0 && (u64::from(slot) * 100).is_multiple_of(tick_ms) {
                let tick_started = Instant::now();
                if direct_election {
                    for voter in &voters[1..] {
                        voter.connection.borrow_mut().take();
                    }
                    for (index, voter) in voters.iter().enumerate().skip(1) {
                        let reply = voter.with_connection(|stream| {
                            exchange_binary(stream, BINARY_DIRECT_TICK, &[])
                        });
                        assert!(reply.packets.is_empty());
                        if first_tick_with_packets.is_none() && reply.direct_packets > 0 {
                            first_tick_with_packets = Some(failed_at.elapsed());
                        }
                        if reuse_election && reply.tick_leader {
                            tick_elapsed += tick_started.elapsed();
                            return Some(
                                try_probe(index).expect("tick leader must accept the probe"),
                            );
                        }
                        voter.request(Request::CloseDirectPeers);
                        voter.connection.borrow_mut().take();
                    }
                } else {
                    for voter in &voters[1..] {
                        let packets = voter.request(Request::Tick).packets;
                        if first_tick_with_packets.is_none() && !packets.is_empty() {
                            first_tick_with_packets = Some(failed_at.elapsed());
                        }
                        deliver_excluding(&voters, packets, Some(1));
                    }
                }
                tick_elapsed += tick_started.elapsed();
            }
            (1..voters.len()).find_map(|index| {
                for (other, voter) in voters.iter().enumerate().skip(1) {
                    if other != index {
                        voter.connection.borrow_mut().take();
                    }
                }
                try_probe(index)
            })
        })
        .expect("a surviving voter must acknowledge a write after election");
    expected.push(probe);
    let first_ack = probe_started + probe_latency;
    println!(
        "failed_voter=1 replacement={} tick_ms={tick_ms} stop_us={stop_us} first_write_ack_us={} probe_attempts={attempts} \
         successful_probe_start_us={} successful_probe_latency_us={}",
        leader + 1,
        first_ack.as_micros(),
        probe_started.as_micros(),
        probe_latency.as_micros(),
    );

    println!(
        "successful_probe_scheduled_us={} election_tick_driver_total_us={} first_tick_with_packets_observed_us={} direct_election={direct_election} reuse_election_connections={reuse_election}",
        probe_scheduled.as_micros(),
        tick_elapsed.as_micros(),
        first_tick_with_packets.map_or_else(|| "none".into(), |elapsed| elapsed.as_micros().to_string()),
    );

    voters[leader].request(Request::CloseDirectPeers);
    let remote_allocations = std::env::var_os("MATRIXRAFT_BENCH_REMOTE_ALLOCATIONS").is_some();
    let before: Vec<_> = voters[1..]
        .iter()
        .map(|voter| {
            let reply = voter.request(Request::Inspect);
            let allocations = remote_allocations.then(|| {
                voter
                    .request(Request::StopProcessAllocations)
                    .allocations
                    .unwrap()
            });
            (
                reply.logical_wal_bytes.unwrap(),
                reply.wal_barriers.unwrap(),
                reply.wal_records.unwrap(),
                allocations,
            )
        })
        .collect();
    for (index, voter) in voters.iter().enumerate().skip(1) {
        if remote_allocations {
            voter.request(Request::StartProcessAllocations);
        }
        if index != leader {
            voter.connection.borrow_mut().take();
        }
    }
    report_benchmark_boundary("workload", "start");
    let mut timings = Vec::with_capacity(POST_FAILOVER_WRITES.div_ceil(batch_size));
    for start in (0..POST_FAILOVER_WRITES).step_by(batch_size) {
        let end = (start + batch_size).min(POST_FAILOVER_WRITES);
        if end - start == 1 {
            let entry = payload(payload_bytes, (start as u8).wrapping_add(1));
            let (measurement, _) = voters[leader].direct_write(std::slice::from_ref(&entry), false);
            timings.push(measurement);
            expected.push(entry);
        } else {
            let entries: Vec<_> = (start..end)
                .map(|round| payload(payload_bytes, (round as u8).wrapping_add(1)))
                .collect();
            let (measurement, _) = voters[leader].direct_write(&entries, false);
            timings.push(measurement);
            expected.extend(entries);
        }
    }
    report_benchmark_boundary("workload", "end");
    if defer_commit {
        voters[leader].direct_heartbeat();
    }
    report_benchmark_boundary("replication_drain", "end");
    voters[leader].request(Request::CloseDirectPeers);
    let mut allocations = PeerAllocations::default();
    let mut wal_growth = 0;
    let mut wal_barriers = 0;
    let mut wal_records = 0;
    for (voter, (bytes_before, barriers_before, records_before, allocations_before)) in
        voters[1..].iter().zip(before)
    {
        if let Some(allocations_before) = allocations_before {
            let sample = voter
                .request(Request::StopProcessAllocations)
                .allocations
                .unwrap();
            allocations.calls += sample.calls - allocations_before.calls;
            allocations.requested_bytes +=
                sample.requested_bytes - allocations_before.requested_bytes;
        }
        let inspected = voter.request(Request::Inspect);
        wal_growth += inspected.logical_wal_bytes.unwrap() - bytes_before;
        wal_barriers += inspected.wal_barriers.unwrap() - barriers_before;
        wal_records += inspected.wal_records.unwrap() - records_before;
        assert_eq!(inspected.applied, expected);
    }
    println!("post_failover_wal_growth_bytes={wal_growth}");
    println!("post_failover_wal_barriers={wal_barriers} post_failover_wal_records={wal_records}");
    if remote_allocations {
        assert!(allocations.calls > 0);
        println!(
            "post_failover_allocation_calls={} post_failover_allocation_requested_bytes={}",
            allocations.calls, allocations.requested_bytes,
        );
    }
    let checkpoint = std::env::var_os("MATRIXRAFT_BENCH_SNAPSHOT_CATCHUP").is_some();
    let file_backed = checkpoint && std::env::var_os("MATRIXRAFT_BENCH_FILE_CHECKPOINT").is_some();
    let retained_tail_writes = if checkpoint {
        std::env::var("MATRIXRAFT_BENCH_CHECKPOINT_TAIL_WRITES").map_or(
            if file_backed { 16 } else { 0 },
            |value| {
                value
                    .parse::<u8>()
                    .ok()
                    .filter(|count| *count <= 16)
                    .expect("MATRIXRAFT_BENCH_CHECKPOINT_TAIL_WRITES must be between 0 and 16")
            },
        )
    } else {
        0
    };
    let checkpoint_writes = expected.len();
    if checkpoint {
        let compress = std::env::var_os("MATRIXRAFT_BENCH_COMPRESSED_CHECKPOINT").is_some();
        let checkpoint_started = Instant::now();
        let reply = voters[leader].request(Request::CreateCheckpoint {
            compress,
            file_backed,
        });
        println!(
            "checkpoint_compression_requested={compress} random_payloads={random_payloads} stored_checkpoint_bytes={} checkpoint_creation_us={}",
            reply.checkpoint_bytes.unwrap(),
            checkpoint_started.elapsed().as_micros(),
        );
    }
    let trials = std::env::var("MATRIXRAFT_BENCH_STREAM_INSTALL_TRIALS").map_or(1, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|trials| (1..=128).contains(trials))
            .expect("MATRIXRAFT_BENCH_STREAM_INSTALL_TRIALS must be between 1 and 128")
    });
    let tail_payload_bytes = std::env::var("MATRIXRAFT_BENCH_CHECKPOINT_TAIL_PAYLOAD_BYTES")
        .map_or(payload_bytes, |value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|size| (1..=4096).contains(size))
                .expect("MATRIXRAFT_BENCH_CHECKPOINT_TAIL_PAYLOAD_BYTES must be between 1 and 4096")
        });
    let tail: Vec<_> = (0..retained_tail_writes)
        .map(|round| payload(tail_payload_bytes, 0xa0 + round))
        .collect();
    let append_tail = |voters: &[Voter]| {
        if tail.is_empty() {
            return;
        }
        for (index, voter) in voters.iter().enumerate().skip(1) {
            if index != leader {
                voter.connection.borrow_mut().take();
            }
        }
        for write in &tail {
            voters[leader].direct_write(std::slice::from_ref(write), false);
        }
        voters[leader].request(Request::CloseDirectPeers);
    };
    expected.extend(tail.iter().cloned());
    let measure_rejoin =
        remote_allocations && std::env::var_os("MATRIXRAFT_PROCESS_TEST_ALLOC_ON_REOPEN").is_some();
    let warm_rejoin = std::env::var_os("MATRIXRAFT_BENCH_WARM_SNAPSHOT_TARGET").is_some();
    assert!(!warm_rejoin || checkpoint);
    let reuse_checkpoint_connections =
        std::env::var_os("MATRIXRAFT_BENCH_REUSE_CHECKPOINT_CONNECTIONS").is_some();
    assert!(
        !reuse_checkpoint_connections
            || (checkpoint
                && std::env::var_os("MATRIXRAFT_BENCH_PERSISTENT_TRANSFER_TCP").is_some())
    );
    let drain_after_restore =
        std::env::var_os("MATRIXRAFT_BENCH_DRAIN_RETAINED_CHECKPOINT_REPLIES").is_some();
    assert!(!drain_after_restore || (reuse_checkpoint_connections && !tail.is_empty()));
    let catch_up = |voters: &mut [Voter], state: &Path| {
        if warm_rejoin {
            voters[leader].request(Request::SuppressDirectVoter(Some(1)));
            voters[0] = Voter::start(state, 1, count);
            let stale = voters[0].request(Request::Inspect);
            assert!(stale.applied.len() < checkpoint_writes);
            assert_eq!(stale.snapshot_restores.unwrap().restores, 0);
        }
        let mut catchup_before = Vec::new();
        if measure_rejoin {
            let first = usize::from(!warm_rejoin);
            if first != 0 {
                catchup_before.push(PeerAllocations::default());
            }
            for voter in &voters[first..] {
                let sample = voter
                    .request(Request::StopProcessAllocations)
                    .allocations
                    .unwrap();
                catchup_before.push(sample);
                voter.request(Request::StartProcessAllocations);
            }
        }
        if checkpoint && !warm_rejoin {
            voters[leader].request(Request::SuppressDirectVoter(None));
        }
        report_benchmark_boundary("snapshot", "start");
        let rejoin_started = Instant::now();
        if warm_rejoin {
            report_benchmark_boundary("snapshot", "voter_ready");
            voters[leader].request(Request::SuppressDirectVoter(None));
        } else {
            voters[0] = Voter::start(state, 1, count);
            report_benchmark_boundary("snapshot", "voter_started");
        }
        let tick_interval = Duration::from_millis(tick_ms);
        let mut catchup_traffic = ReplicationTraffic::default();
        let caught_up = (1..=30).any(|tick| {
            let deadline = rejoin_started + tick_interval * tick;
            std::thread::sleep(deadline.saturating_duration_since(Instant::now()));
            let delivered = if checkpoint {
                for (index, voter) in voters.iter().enumerate() {
                    if index != leader {
                        voter.connection.borrow_mut().take();
                    }
                }
                let delivered = voters[leader].direct_tick();
                if !reuse_checkpoint_connections {
                    voters[leader].request(Request::CloseDirectPeers);
                }
                delivered
            } else {
                deliver(voters, voters[leader].request(Request::Tick).packets)
            };
            catchup_traffic.packets += delivered.packets;
            catchup_traffic.encoded_bytes += delivered.encoded_bytes;
            let next_tick = deadline + tick_interval;
            loop {
                let applied = voters[0].request(Request::AppliedCount).applied_count;
                if applied == Some(expected.len()) {
                    return true;
                }
                if !drain_after_restore || Instant::now() >= next_tick {
                    return false;
                }
                if applied == Some(checkpoint_writes) {
                    // The restored follower can now deliver its completion
                    // reply and the leader can dispatch the retained suffix.
                    for voter in [&voters[0], &voters[leader]] {
                        let delivered = voter.direct_control(BINARY_DRAIN_DIRECT_REPLIES);
                        catchup_traffic.packets += delivered.packets;
                        catchup_traffic.encoded_bytes += delivered.encoded_bytes;
                    }
                }
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        assert!(caught_up, "the restarted voter must catch up");
        let catchup_us = rejoin_started.elapsed().as_micros();
        report_benchmark_boundary("snapshot", "end");
        if measure_rejoin {
            let mut growth = PeerAllocations::default();
            for (voter, baseline) in voters.iter().zip(catchup_before) {
                let sample = voter
                    .request(Request::StopProcessAllocations)
                    .allocations
                    .unwrap();
                growth.calls += sample.calls - baseline.calls;
                growth.requested_bytes += sample.requested_bytes - baseline.requested_bytes;
            }
            assert!(growth.calls > 0);
            println!(
                "catchup_allocation_calls={} catchup_allocation_requested_bytes={}",
                growth.calls, growth.requested_bytes,
            );
        }
        if reuse_checkpoint_connections {
            voters[leader].request(Request::CloseDirectPeers);
        }
        let recovered = voters[0].request(Request::Inspect);
        assert_eq!(recovered.applied, expected);
        let restored = recovered.snapshot_restores.unwrap();
        assert_eq!(restored.restores, usize::from(checkpoint));
        if checkpoint {
            assert_eq!(restored.writes, checkpoint_writes);
            if let (Some(received), Some(enqueued), Some(started)) = (
                restored.frame_received_unix_us,
                restored.finalization_enqueued_unix_us,
                restored.application_started_unix_us,
            ) {
                println!(
                    "snapshot_frame_received_unix_us={received} snapshot_finalization_enqueued_unix_us={enqueued} snapshot_application_started_unix_us={started}"
                );
            }
            println!(
                "snapshot_application_restore_us={} snapshot_application_restore_end_unix_us={}",
                restored.elapsed_us, restored.completed_unix_us
            );
        }
        println!("rejoin_snapshot_restores={}", restored.restores);
        println!(
        "rejoin_checkpoint_writes={} retained_tail_writes={} tail_payload_bytes={tail_payload_bytes} file_backed_checkpoint={file_backed}",
        restored.writes,
        if checkpoint {
            expected.len() - checkpoint_writes
        } else {
            0
        },
    );
        println!(
            "observed_catchup_us={catchup_us} applied_writes={}",
            expected.len()
        );
        println!(
            "catchup_raft_packets={} catchup_raft_bytes={} submitted_payload_bytes={}",
            catchup_traffic.packets,
            catchup_traffic.encoded_bytes,
            expected.iter().map(Vec::len).sum::<usize>(),
        );
    };
    let mut trial_state = None;
    if trials == 1 {
        append_tail(&voters);
        catch_up(&mut voters, root.path());
    } else {
        assert!(cfg!(target_os = "linux") && file_backed);
        let compress = std::env::var_os("MATRIXRAFT_BENCH_COMPRESSED_CHECKPOINT").is_some();
        for trial in 1..=trials {
            for voter in &mut voters {
                voter.stop();
            }
            let state = tempfile::tempdir().unwrap();
            let copy = Command::new("cp")
                .args(["-a", "--sparse=always"])
                .arg(root.path().join("."))
                .arg(state.path())
                .status()
                .unwrap();
            assert!(copy.success(), "copying the stopped cluster state failed");
            for (index, voter) in voters.iter_mut().enumerate().skip(1) {
                *voter = Voter::start(state.path(), index as u64 + 1, count);
            }
            deliver_excluding(
                &voters,
                voters[leader].request(Request::Campaign).packets,
                Some(1),
            );
            voters[leader].request(Request::CreateCheckpoint {
                compress,
                file_backed,
            });
            if !tail.is_empty() {
                voters[leader].request(Request::SuppressDirectVoter(Some(1)));
                append_tail(&voters);
            }
            println!("stream_install_trial={trial}");
            catch_up(&mut voters, state.path());
            trial_state = Some(state);
        }
        println!("stream_install_trials_completed={trials}");
    }
    let recovery_state = trial_state
        .as_ref()
        .map_or(root.path(), |state| state.path());
    drop(voters);
    let voters: Vec<_> = (1..=count)
        .map(|id| Voter::start(recovery_state, id, count))
        .collect();
    deliver(&voters, voters[leader].request(Request::Campaign).packets);
    for (index, voter) in voters.iter().enumerate() {
        assert_eq!(
            voter.request(Request::Inspect).applied,
            expected,
            "voter {} must recover the full history after restart",
            index + 1,
        );
    }
    println!(
        "restart_verified_writes={} restart_verified_voters={count}",
        expected.len(),
    );
    let p99 = report_write_quorum_latency(&mut timings);
    println!(
        "post_failover_batches={} max_batch_size={batch_size}",
        timings.len(),
    );
    println!(
        "post_failover_writes={POST_FAILOVER_WRITES} client_quorum_p99_us={p99} caught_up_voters={count}",
    );
}

#[test]
#[ignore = "run explicitly to measure a matched single-key write workload"]
fn three_voter_single_key_write_measurements() {
    run_durable_batch(3, 4096, 256, 1, false, false);
}

fn benchmark_payload_filler(random: bool) -> impl FnMut(&mut [u8], u8) {
    let mut state = 0x6a09_e667_f3bc_c909_u64;
    move |bytes, value| {
        if random {
            for chunk in bytes.chunks_mut(8) {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                chunk.copy_from_slice(&state.to_le_bytes()[..chunk.len()]);
            }
        } else {
            bytes.fill(value);
        }
    }
}

fn benchmark_payload_bytes(default_bytes: usize) -> usize {
    std::env::var("MATRIXRAFT_BENCH_PAYLOAD_BYTES").map_or(default_bytes, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|size| (1..=4096).contains(size))
            .expect("MATRIXRAFT_BENCH_PAYLOAD_BYTES must be between 1 and 4096")
    })
}

#[test]
#[ignore = "run explicitly to measure a matched five-voter write workload"]
fn five_voter_single_key_write_measurements() {
    let proposals = std::env::var("MATRIXRAFT_BENCH_PROPOSALS").map_or(256, |value| {
        // Inspect returns the full applied log in an 8 MiB JSON frame.
        value
            .parse::<usize>()
            .ok()
            .filter(|count| (1..=512).contains(count))
            .expect("MATRIXRAFT_BENCH_PROPOSALS must be between 1 and 512")
    });
    run_durable_batch(5, benchmark_payload_bytes(4096), proposals, 1, false, false);
}

#[test]
#[ignore = "run explicitly to measure the distributed write gate workloads"]
fn five_voter_write_gate_measurements() {
    let workload = std::env::var("MATRIXRAFT_BENCH_GATE_WRITE_WORKLOAD").unwrap();
    let (proposals, batch_size) = match workload.as_str() {
        "single_key_writes" => (128, 1),
        "batched_writes" => (128 * 16, 1),
        "replication_batching" => (128 * 16, 16),
        _ => panic!("unsupported write workload"),
    };
    run_durable_batch(5, 4096, proposals, batch_size, batch_size > 1, false);
}

#[test]
#[ignore = "run explicitly to measure grouped five-voter writes"]
fn five_voter_grouped_write_measurements() {
    run_durable_batch(5, benchmark_payload_bytes(4096), 512, 16, true, true);
}

#[test]
#[ignore = "run explicitly to measure coalesced independent five-voter writes"]
fn five_voter_coalesced_write_measurements() {
    let sets = std::env::var("MATRIXRAFT_BENCH_WRITE_SETS").map_or(32, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|sets| (1..=256).contains(sets))
            .expect("MATRIXRAFT_BENCH_WRITE_SETS must be between 1 and 256")
    });
    run_durable_batch(5, benchmark_payload_bytes(4096), sets * 16, 16, true, false);
}

#[test]
fn independent_tcp_voters_commit_and_recover_after_process_restart() {
    // The loopback router serializes delivery, so exchange timings are diagnostic.
    for count in [3, 5, 9] {
        for payload_bytes in [64, 4096] {
            let (single, single_traffic, _) =
                run_durable_batch(count, payload_bytes, 32, 1, false, false);
            let (batched, _, _) = run_durable_batch(count, payload_bytes, 32, 16, false, false);
            let (receive_batched, receive_traffic, receive_allocations) =
                run_durable_batch(count, payload_bytes, 32, 16, true, false);
            let (grouped, grouped_traffic, grouped_allocations) =
                run_durable_batch(count, payload_bytes, 32, 16, true, true);
            println!(
                "voters={count} payload={payload_bytes} single_wal={single} leader_batched_wal={batched} all_batched_wal={receive_batched} grouped_wal={grouped}"
            );
            assert!(
                batched < single,
                "batching did not reduce aggregate WAL growth"
            );
            assert!(
                receive_batched <= batched,
                "receive batching increased aggregate WAL growth"
            );
            assert!(grouped <= receive_batched);
            assert!(receive_traffic.packets < single_traffic.packets);
            assert!(grouped_traffic.packets <= receive_traffic.packets);
            assert!(grouped_traffic.encoded_bytes <= receive_traffic.encoded_bytes);
            assert!(grouped_allocations.calls <= receive_allocations.calls);
            assert!(grouped_allocations.requested_bytes <= receive_allocations.requested_bytes);
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
#[ignore = "run explicitly to measure three-voter lease reads"]
fn three_voter_read_lease_measurements() {
    let value = lease_http_fixture::value();

    let reads = std::env::var("MATRIXRAFT_BENCH_READ_SETS").map_or(512, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|&count| count > 0)
            .expect("MATRIXRAFT_BENCH_READ_SETS must be positive")
    });
    let sustained = std::env::var_os("MATRIXRAFT_BENCH_SUSTAIN_LEASE_READS").is_some();
    let http = std::env::var_os("MATRIXRAFT_BENCH_LEASE_HTTP").is_some();
    let fresh = std::env::var_os("MATRIXRAFT_BENCH_HTTP_FRESH_READS").is_some();
    let overlap_lease_renewal =
        std::env::var_os("MATRIXRAFT_BENCH_OVERLAP_LEASE_RENEWAL").is_some() && !fresh;
    assert!(!fresh || http);
    let count = match std::env::var("MATRIXRAFT_BENCH_HTTP_READ_VOTERS").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("3") => 3,
        Ok("5") => 5,
        _ => panic!("MATRIXRAFT_BENCH_HTTP_READ_VOTERS must be 3 or 5"),
    };
    let directory = tempfile::tempdir().unwrap();
    let voters: Vec<_> = (1..=count)
        .map(|id| Voter::start(directory.path(), id, count))
        .collect();
    let leader = &voters[0];
    deliver(&voters, leader.request(Request::Campaign).packets);
    deliver(
        &voters,
        leader.request(Request::Propose(value.to_vec())).packets,
    );
    let rocksdb = std::env::var_os("MATRIXRAFT_BENCH_LEASE_ROCKSDB_LIB").is_some();
    if rocksdb {
        for voter in &voters {
            voter.request(Request::SeedLeaseStore);
        }
    }
    let wal_sizes = || {
        voters
            .iter()
            .map(|voter| voter.request(Request::Inspect).logical_wal_bytes.unwrap())
            .collect::<Vec<_>>()
    };
    let before = wal_sizes();
    let read = || {
        if http {
            leader.with_connection(lease_http_fixture::read)
        } else {
            leader.read_lease_value()
        }
    };
    let (acquisition_us, traffic) = if fresh {
        (0, ReplicationTraffic::default())
    } else {
        assert!(read().is_empty());
        let acquisition = Instant::now();
        let traffic = deliver(&voters, leader.request(Request::BeginReadLease).packets);
        assert_eq!(read(), value);
        (acquisition.elapsed().as_micros(), traffic)
    };

    let measure_allocations = std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD").is_some();
    if measure_allocations {
        for voter in &voters {
            voter.request(Request::StartProcessAllocations);
        }
    }
    if sustained || fresh {
        for voter in &voters[1..] {
            voter.connection.borrow_mut().take();
        }
    }
    let mut timings = Vec::with_capacity(reads);
    let renewal_interval =
        std::env::var("MATRIXRAFT_BENCH_LEASE_RENEWAL_INTERVAL").map_or(100, |value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|&interval| (4..=100).contains(&interval))
                .expect("MATRIXRAFT_BENCH_LEASE_RENEWAL_INTERVAL must be between 4 and 100")
        });
    let renewal_delay = renewal_interval / 4;
    let renewal_starts = [1, 2, 3, 4].map(|round| round * renewal_interval);
    let mut renewal_pending = false;
    let mut renewal_traffic = ReplicationTraffic::default();
    let mut renewals = 0;
    let mut reads_during_renewal = 0;
    let workload_start = Instant::now();
    report_benchmark_boundary("workload", "start");
    for index in 0..reads {
        if sustained {
            let scheduled = workload_start + Duration::from_millis(index as u64 * 2);
            std::thread::sleep(scheduled.saturating_duration_since(Instant::now()));
            if !fresh && renewal_starts.contains(&index) {
                assert!(leader
                    .request(Request::PrepareLeaseRenewal)
                    .packets
                    .is_empty());
                renewal_pending = true;
            }
            if index % renewal_interval == renewal_delay && renewal_pending {
                let reply = leader.request(Request::DispatchLeaseRenewal);
                let (packets, bytes) = reply.direct_traffic.unwrap();
                assert!(reply.packets.is_empty());
                renewal_traffic.packets += packets;
                renewal_traffic.encoded_bytes += bytes;
                renewals += 1;
                renewal_pending = false;
            }
            reads_during_renewal += usize::from(renewal_pending);
        }
        let start = Instant::now();
        let value = read();
        timings.push(start.elapsed());
        assert_eq!(value, lease_http_fixture::value(), "read {index}");
    }
    if overlap_lease_renewal {
        leader.request(Request::DrainDirectReplies);
    }
    report_benchmark_boundary("workload", "end");
    if fresh {
        leader.request(Request::DrainDirectReplies);
        report_benchmark_boundary("replication_drain", "end");
    }
    if sustained || fresh {
        leader.request(Request::CloseDirectPeers);
    }
    if sustained && !fresh {
        assert_eq!(
            renewals,
            renewal_starts
                .into_iter()
                .filter(|&at| at + renewal_delay < reads)
                .count()
        );
        assert_eq!(
            reads_during_renewal,
            renewal_starts
                .into_iter()
                .map(|at| reads.saturating_sub(at).min(renewal_delay))
                .sum::<usize>()
        );
        println!(
            "lease_renewals={renewals} reads_during_renewal={reads_during_renewal} renewal_packets={} renewal_bytes={} overlapped={overlap_lease_renewal}",
            renewal_traffic.packets, renewal_traffic.encoded_bytes,
        );
    }
    if measure_allocations {
        let mut totals = PeerAllocations::default();
        for voter in &voters {
            let sample = voter
                .request(Request::StopProcessAllocations)
                .allocations
                .unwrap();
            totals.calls += sample.calls;
            totals.requested_bytes += sample.requested_bytes;
        }
        println!(
            "read_allocation_calls={} read_allocation_bytes={}",
            totals.calls, totals.requested_bytes
        );
    }
    assert_eq!(wal_sizes(), before);
    if !fresh {
        std::thread::sleep(Duration::from_millis(500));
        assert!(read().is_empty(), "an expired lease must not serve reads");
    }
    timings.sort_unstable();
    let mode = if fresh {
        "fresh_quorum_reads"
    } else {
        "lease_reads"
    };
    println!(
        "{mode}={reads} read_p50_us={} read_p99_us={} acquisition_us={acquisition_us} grant_packets={} grant_bytes={} wal_growth=0 rocksdb={rocksdb} http={http} voters={count}",
        timings[(reads - 1) / 2].as_micros(),
        timings[(reads * 99).div_ceil(100) - 1].as_micros(),
        traffic.packets,
        traffic.encoded_bytes,
    );
}

#[test]
#[ignore = "run explicitly against a seeded HTTP lease endpoint"]
fn external_lease_http_read_measurements() {
    let reads = std::env::var("MATRIXRAFT_BENCH_READ_SETS").map_or(512, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|&count| count > 0)
            .expect("MATRIXRAFT_BENCH_READ_SETS must be positive")
    });
    let target = std::env::var("MATRIXRAFT_BENCH_LEASE_HTTP_TARGET").unwrap();
    let mut stream = connect(&target);
    assert_eq!(
        lease_http_fixture::read(&mut stream),
        lease_http_fixture::value()
    );
    let mut timings = Vec::with_capacity(reads);
    let started = Instant::now();
    report_benchmark_boundary("workload", "start");
    for index in 0..reads {
        let scheduled = started + Duration::from_millis(index as u64 * 2);
        std::thread::sleep(scheduled.saturating_duration_since(Instant::now()));
        let before = Instant::now();
        let value = lease_http_fixture::read(&mut stream);
        timings.push(before.elapsed());
        assert_eq!(value, lease_http_fixture::value());
    }
    report_benchmark_boundary("workload", "end");
    timings.sort_unstable();
    println!(
        "http_reads={reads} read_p50_us={} read_p99_us={}",
        timings[(reads - 1) / 2].as_micros(),
        timings[(reads * 99).div_ceil(100) - 1].as_micros(),
    );
}

#[test]
#[cfg(target_os = "linux")]
fn a_paused_leader_does_not_serve_an_expired_lease_after_failover() {
    let directory = tempfile::tempdir().unwrap();
    let voters: Vec<_> = (1..=3)
        .map(|id| Voter::start(directory.path(), id, 3))
        .collect();
    let old = &voters[0];
    let replacement = &voters[1];
    let first = b"before pause".to_vec();
    let second = b"after failover".to_vec();
    deliver(&voters, old.request(Request::Campaign).packets);
    deliver(
        &voters,
        old.request(Request::Propose(first.clone())).packets,
    );
    deliver(&voters, old.request(Request::BeginReadLease).packets);
    assert_eq!(old.read_lease_value(), first);

    let pid = old.child.id().to_string();
    let signal = |kind: &str| {
        assert!(Command::new("kill")
            .args([kind, pid.as_str()])
            .status()
            .unwrap()
            .success());
    };
    signal("-STOP");
    // Wait out both the leader's deadline and the voters' longer grant fences.
    std::thread::sleep(Duration::from_secs(1));
    deliver_excluding(
        &voters,
        replacement.request(Request::ForceCampaign).packets,
        Some(1),
    );
    deliver_excluding(
        &voters,
        replacement
            .request(Request::Propose(second.clone()))
            .packets,
        Some(1),
    );
    assert_eq!(
        replacement.request(Request::Inspect).applied,
        vec![first.clone(), second.clone()]
    );

    signal("-CONT");
    // No election or replication packets from the replacement have reached
    // this process. The elapsed clock alone must invalidate the old lease.
    assert_eq!(old.request(Request::Inspect).applied, vec![first.clone()]);
    assert!(old.read_lease_value().is_empty());

    deliver_excluding(
        &voters,
        replacement.request(Request::BeginReadLease).packets,
        Some(1),
    );
    assert_eq!(replacement.read_lease_value(), second);
    for _ in 0..200 / election_tick_millis() {
        deliver(&voters, replacement.request(Request::Tick).packets);
    }
    for voter in &voters {
        assert_application_history(voter, &[first.clone(), second.clone()]);
    }
}

#[test]
#[ignore = "run explicitly to measure five-voter read-index batches"]
fn five_voter_read_index_measurements() {
    let sets = std::env::var("MATRIXRAFT_BENCH_READ_SETS").map_or(
        2048 / benchmark_read_width(),
        |value| {
            value
                .parse::<usize>()
                .ok()
                .filter(|&count| count > 0)
                .expect("MATRIXRAFT_BENCH_READ_SETS must be positive")
        },
    );
    let width = benchmark_read_width();
    let directory = tempfile::tempdir().unwrap();
    let voters: Vec<_> = (1..=5)
        .map(|id| Voter::start(directory.path(), id, 5))
        .collect();
    let leader = &voters[0];
    deliver(&voters, leader.request(Request::Campaign).packets);
    let seeded = vec![READ_BENCHMARK_VALUE.to_vec()];
    deliver(
        &voters,
        leader.request(Request::Propose(seeded[0].clone())).packets,
    );
    let before: Vec<_> = voters
        .iter()
        .map(|voter| {
            let reply = voter.request(Request::Inspect);
            assert_eq!(reply.applied, seeded);
            reply.logical_wal_bytes.unwrap()
        })
        .collect();
    let request = leader.request(Request::BeginReads(width));
    assert!(leader
        .request(Request::PollReads(request.reads.clone()))
        .reads
        .is_empty());
    let (reachable, withheld): (Vec<_>, Vec<_>) =
        request.packets.into_iter().partition(|(to, _)| *to == 2);
    assert!(!reachable.is_empty() && !withheld.is_empty());
    deliver(&voters, reachable);
    assert!(
        leader
            .request(Request::PollReads(request.reads.clone()))
            .reads
            .is_empty(),
        "a leader and one follower cannot confirm a five-voter read",
    );
    deliver(&voters, withheld);
    assert_eq!(
        leader
            .request(Request::PollReads(request.reads.clone()))
            .reads,
        request.reads
    );
    let measure_allocations = std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD").is_some();
    if measure_allocations {
        for voter in &voters {
            voter.request(Request::StartProcessAllocations);
        }
    }
    for voter in &voters[1..] {
        voter.connection.borrow_mut().take();
    }
    let mut times = Vec::new();
    let mut quorum_times = Vec::new();
    let mut client_times = Vec::new();
    let mut packets = 0;
    let mut bytes = 0;
    report_benchmark_boundary("workload", "start");
    for _ in 0..sets {
        let (acknowledged, settled, reply) = leader.direct_read(width);
        assert_eq!(reply.reads.len(), width);
        assert!(acknowledged <= settled);
        times.push(settled);
        client_times.push(acknowledged);
        quorum_times.push(reply.read_quorum_us.unwrap());
        let (packet_count, byte_count) = reply.direct_traffic.unwrap();
        packets += packet_count;
        bytes += byte_count;
    }
    report_benchmark_boundary("workload", "end");
    leader.request(Request::CloseDirectPeers);
    if measure_allocations {
        let mut totals = PeerAllocations::default();
        for voter in &voters {
            let sample = voter
                .request(Request::StopProcessAllocations)
                .allocations
                .unwrap();
            totals.calls += sample.calls;
            totals.requested_bytes += sample.requested_bytes;
        }
        println!(
            "read_allocation_calls={} read_allocation_bytes={}",
            totals.calls, totals.requested_bytes
        );
    }
    for (voter, prior) in voters.iter().zip(before) {
        assert_eq!(
            voter.request(Request::Inspect).logical_wal_bytes.unwrap(),
            prior
        );
    }
    times.sort_unstable();
    quorum_times.sort_unstable();
    client_times.sort_unstable();
    let p99 = (times.len() * 99).div_ceil(100) - 1;
    println!(
        "read_sets={} reads={} p99_us={} voter_packets={packets} voter_bytes={bytes} wal_growth=0",
        times.len(),
        times.len() * width,
        times[p99].as_micros()
    );
    println!("read_quorum_p99_us={}", quorum_times[p99]);
    println!("read_client_p99_us={}", client_times[p99].as_micros());
}

fn benchmark_read_width() -> usize {
    std::env::var("MATRIXRAFT_BENCH_READ_SET_WIDTH").map_or(1, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|width| matches!(width, 1 | 16))
            .expect("MATRIXRAFT_BENCH_READ_SET_WIDTH must be 1 or 16")
    })
}

#[test]
#[ignore = "run explicitly to verify learner onboarding over TCP"]
fn four_voter_learner_promotion_measurements() {
    run_learner_promotion_measurements(3);
}

#[test]
#[ignore = "run explicitly to measure learner onboarding with five starting voters"]
fn six_voter_learner_promotion_measurements() {
    run_learner_promotion_measurements(5);
}

fn run_learner_promotion_measurements(initial_voters: u64) {
    let learner_id = initial_voters + 1;
    let learner_index = initial_voters as usize;
    let final_voters: Vec<_> = (1..=learner_id).collect();
    assert!(std::env::var_os("MATRIXRAFT_BENCH_LEARNER_BOOTSTRAP").is_some());
    let root = tempfile::tempdir().unwrap();
    let start = |id| Voter::start(root.path(), id, learner_id);
    let mut voters: Vec<_> = (1..=initial_voters).map(start).collect();
    deliver(&voters, voters[0].request(Request::Campaign).packets);
    let value_size =
        std::env::var("PARITY_VALUE_SIZE").map_or(4096, |value| value.parse().unwrap());
    let value_count =
        std::env::var("PARITY_VALUE_COUNT").map_or(32, |value| value.parse().unwrap());
    assert!((1..=1024 * 1024).contains(&value_size));
    assert!(value_count > 0);
    let compress = std::env::var_os("MATRIXRAFT_BENCH_COMPRESS_CHECKPOINT").is_some();
    assert!(
        !compress || std::env::var_os("PARITY_STREAM_CHECKPOINT_VALUES").is_none(),
        "the incremental entry decoder requires an uncompressed checkpoint"
    );
    let fixture = std::env::var_os("PARITY_LEARNER_PAYLOAD_FILE").map(|path| {
        let bytes = std::fs::read(path).unwrap();
        assert_eq!(bytes.len(), (value_count + 1) * value_size);
        bytes
    });
    let payload = |index: usize| {
        if let Some(bytes) = &fixture {
            let start = index * value_size;
            bytes[start..start + value_size].to_vec()
        } else {
            vec![index as u8; value_size]
        }
    };
    let mut expected: Vec<_> = (0..value_count).map(payload).collect();
    for value in &expected {
        deliver(
            &voters,
            voters[0].request(Request::Propose(value.clone())).packets,
        );
    }
    let inspect_metadata =
        |voter: &Voter| voter.request(Request::InspectRange { start: 0, end: 0 });
    let verify_values = |voter: &Voter, values: &[Vec<u8>]| {
        assert_eq!(
            voter.request(Request::AppliedCount).applied_count,
            Some(values.len())
        );
        let width = (1024 * 1024 / value_size).clamp(1, 8);
        for (i, chunk) in values.chunks(width).enumerate() {
            let start = i * width;
            let reply = voter.request(Request::InspectRange {
                start,
                end: start + chunk.len(),
            });
            assert_eq!(reply.applied, chunk);
        }
    };
    voters.push(start(learner_id));
    let allocation_paths = std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD").map(|_| {
        (1..=learner_id)
            .map(|id| root.path().join(format!("{id}.alloc")))
            .collect::<Vec<_>>()
    });
    if let Some(paths) = &allocation_paths {
        for path in paths {
            std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .unwrap()
                .write_all(&1u64.to_le_bytes())
                .unwrap();
        }
    }
    let direct = std::env::var_os("MATRIXRAFT_BENCH_DIRECT_LEARNER").is_some();
    let persistent = std::env::var_os("MATRIXRAFT_BENCH_PERSISTENT_LEARNER_TCP").is_some();
    assert!(!persistent || direct);
    report_benchmark_boundary("learner", "start");
    let add_started = Instant::now();
    let membership_packets = voters[0]
        .request(Request::AddAutomaticLearner(learner_id))
        .packets;
    if std::env::var_os("MATRIXRAFT_BENCH_EARLY_SEND").is_some() {
        deliver_parallel_excluding(&mut voters, membership_packets, learner_id);
    } else {
        deliver_excluding(&voters, membership_packets, Some(learner_id));
    }
    let membership = inspect_metadata(&voters[0]).membership.unwrap();
    assert_eq!(membership.voters, final_voters[..learner_index]);
    assert_eq!(membership.learners, [learner_id]);
    // Include the learner membership in the checkpoint and its creation in the measurement.
    let checkpoint = voters[0].request(Request::CreateCheckpoint {
        compress,
        file_backed: true,
    });
    let checkpoint_bytes = checkpoint.checkpoint_bytes.unwrap();
    deliver_excluding(&voters, checkpoint.packets, Some(learner_id));
    let started = Instant::now();
    let mut catchup = ReplicationTraffic::default();
    let promoted = (0..100).any(|_| {
        let traffic = if direct {
            if !persistent {
                for voter in &voters {
                    voter.connection.borrow_mut().take();
                }
            }
            let leader = voters[0].direct_tick();
            if !persistent {
                voters[0].connection.borrow_mut().take();
            }
            let learner = voters[learner_index].direct_tick();
            ReplicationTraffic {
                packets: leader.packets + learner.packets,
                encoded_bytes: leader.encoded_bytes + learner.encoded_bytes,
            }
        } else {
            deliver(&voters, voters[0].request(Request::Tick).packets)
        };
        catchup.packets += traffic.packets;
        catchup.encoded_bytes += traffic.encoded_bytes;
        let reply = voters[learner_index].request(Request::InspectMembership);
        let membership = reply.membership.unwrap();
        let traffic = deliver(&voters, reply.packets);
        catchup.packets += traffic.packets;
        catchup.encoded_bytes += traffic.encoded_bytes;
        if membership.voters == final_voters && membership.outgoing.is_empty() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
        false
    });
    assert!(promoted, "the recovered learner must become a voter");
    if let Ok(failure) = std::env::var("MATRIXRAFT_BENCH_LEARNER_FRAGMENT_FAILURE") {
        let interruption =
            std::fs::read_to_string(root.path().join("failed-learner-fragment")).unwrap();
        println!("{interruption}");
        if failure == "reported-after-prefix" {
            assert!(
                catchup.encoded_bytes < checkpoint_bytes + (1 << 20),
                "catch-up resent a complete checkpoint fragment"
            );
        }
    }
    if std::env::var_os("MATRIXRAFT_BENCH_REPORT_LEARNER_TCP_FAILURE").is_some() {
        let failure = std::fs::read_to_string(root.path().join("reported-checkpoint-tcp-failure"))
            .expect("snapshot socket failure must be reported");
        println!("learner_reported_tcp_failure={failure}");
    }
    let finished = Instant::now();
    let promotion_us = finished.duration_since(started).as_micros();
    let add_to_promotion_us = finished.duration_since(add_started).as_micros();
    report_benchmark_boundary("learner", "end");
    if let Some(paths) = allocation_paths {
        let mut calls = 0;
        let mut bytes = 0;
        for (index, path) in paths.into_iter().enumerate() {
            std::fs::OpenOptions::new()
                .write(true)
                .open(&path)
                .unwrap()
                .write_all(&0u64.to_le_bytes())
                .unwrap();
            let counters = std::fs::read(path).unwrap();
            let peer_calls = u64::from_le_bytes(counters[8..16].try_into().unwrap());
            let peer_bytes = u64::from_le_bytes(counters[16..24].try_into().unwrap());
            println!(
                "voter={} allocation_calls={peer_calls} allocation_requested_bytes={peer_bytes}",
                index + 1
            );
            calls += peer_calls;
            bytes += peer_bytes;
        }
        assert!(calls > 0 && bytes > 0);
        println!("catchup_allocation_calls={calls} catchup_allocation_requested_bytes={bytes}");
    }
    if persistent {
        for voter in [&voters[0], &voters[learner_index]] {
            voter.request(Request::DrainDirectReplies);
            voter.request(Request::CloseDirectPeers);
        }
    }
    let restored = inspect_metadata(&voters[learner_index]);
    verify_values(&voters[learner_index], &expected);
    let restore = restored.snapshot_restores.unwrap();
    assert_eq!(restore.restores, 1);
    println!(
        "learner_restore_allocation_requested_bytes={} learner_restore_us={} learner_restore_completed_unix_us={}",
        restore.allocation_requested_bytes, restore.elapsed_us, restore.completed_unix_us
    );
    println!(
        "learner_promotion_after_restore_us={} learner_promotion_applied_unix_us={}",
        restore.promotion_after_restore_us.unwrap(),
        restore.promotion_applied_unix_us.unwrap(),
    );
    deliver(
        &voters,
        voters[0]
            .request(Request::TransferLeader {
                target: learner_id,
                direct: false,
            })
            .packets,
    );
    let learner = &voters[learner_index];
    assert!(inspect_metadata(learner).membership.unwrap().leader);
    let payload = payload(value_count);
    assert!(voters[0]
        .try_direct_write(std::slice::from_ref(&payload), false)
        .is_none());
    deliver(
        &voters,
        learner.request(Request::Propose(payload.clone())).packets,
    );
    expected.push(payload);
    drop(voters);
    for voter in (1..=learner_id).map(start) {
        let reply = inspect_metadata(&voter);
        let membership = reply.membership.unwrap();
        assert_eq!(membership.voters, final_voters);
        assert!(membership.learners.is_empty() && membership.outgoing.is_empty());
        verify_values(&voter, &expected);
    }
    println!(
        "promotion_us={promotion_us} add_to_promotion_us={add_to_promotion_us} checkpoint_bytes={checkpoint_bytes} catchup_raft_packets={} catchup_raft_bytes={} verified_writes={} initial_voters={initial_voters}",
        catchup.packets, catchup.encoded_bytes, expected.len()
    );
}

#[test]
#[ignore = "run explicitly to measure five-voter planned leader transfers"]
fn five_voter_leader_transfer_measurements() {
    let rounds = std::env::var("MATRIXRAFT_BENCH_TRANSFER_ROUNDS").map_or(32, |value| {
        value
            .parse::<usize>()
            .ok()
            .filter(|rounds| (1..=256).contains(rounds))
            .expect("MATRIXRAFT_BENCH_TRANSFER_ROUNDS must be between 1 and 256")
    });
    let payload_bytes = benchmark_payload_bytes(64);
    let random_payloads = std::env::var_os("MATRIXRAFT_BENCH_RANDOM_PAYLOADS").is_some();
    let mut fill_payload = benchmark_payload_filler(random_payloads);
    let target_drives = std::env::var_os("MATRIXRAFT_BENCH_TRANSFER_TARGET_DRIVES").is_some();
    let early_probe = std::env::var_os("MATRIXRAFT_BENCH_TRANSFER_EARLY_PROBE").is_some();
    let persistent = std::env::var_os("MATRIXRAFT_BENCH_PERSISTENT_TRANSFER_TCP").is_some();
    assert!(
        !persistent || target_drives,
        "persistent transfers require a target driver"
    );
    let serial_writes = std::env::var_os("MATRIXRAFT_BENCH_TRANSFER_SERIAL_WRITES").is_some();
    assert!(!early_probe || target_drives);
    let root = tempfile::tempdir().unwrap();
    let start = || {
        (1..=5)
            .map(|id| Voter::start(root.path(), id, 5))
            .collect::<Vec<_>>()
    };
    let mut voters = start();
    deliver(&voters, voters[0].request(Request::Campaign).packets);
    if std::env::var_os("MATRIXRAFT_BENCH_TRANSFER_PRECONNECT").is_some() {
        assert!(
            persistent && std::env::var_os("MATRIXRAFT_BENCH_EARLY_SEND").is_some(),
            "preconnecting requires persistent parallel replication",
        );
        let started = Instant::now();
        std::thread::scope(|scope| {
            for voter in &mut voters {
                scope.spawn(move || voter.direct_control(BINARY_DRAIN_DIRECT_REPLIES));
            }
        });
        println!(
            "transfer_connection_setup_us={}",
            started.elapsed().as_micros()
        );
    }
    let measure_allocations = std::env::var_os("MATRIXRAFT_BENCH_ALLOC_PRELOAD").is_some();
    let mut wal_before = 0;
    for voter in &voters {
        wal_before += voter
            .request(Request::InspectRange { start: 0, end: 0 })
            .logical_wal_bytes
            .unwrap();
        if measure_allocations {
            voter.request(Request::StartProcessAllocations);
        }
    }
    let mut leader = 0;
    let mut probe = vec![vec![0; payload_bytes]];
    let mut expected = Vec::new();
    let mut transfers = Vec::with_capacity(rounds);
    let mut transfer_packets = 0;
    let mut transfer_bytes = 0;
    report_benchmark_boundary("workload", "start");
    for round in 0..rounds {
        for (index, voter) in voters.iter().enumerate() {
            if index != leader {
                voter.connection.borrow_mut().take();
            }
        }
        let offset = round * 9;
        let writes: Vec<_> = (offset..offset + 8)
            .map(|entry| {
                let mut bytes = vec![0; payload_bytes];
                fill_payload(&mut bytes, entry as u8);
                bytes
            })
            .collect();
        let write_width = if serial_writes { 1 } else { writes.len() };
        for entries in writes.chunks(write_width) {
            voters[leader].direct_write(entries, false);
        }
        expected.extend(writes);
        let target = (leader + 1) % voters.len();
        if target_drives && !persistent {
            voters[leader].request(Request::CloseDirectPeers);
            if round > 0 {
                let former = (leader + voters.len() - 1) % voters.len();
                assert!(voters[former].try_direct_write(&probe, false).is_none());
                voters[former].connection.borrow_mut().take();
            }
        }
        fill_payload(&mut probe[0], (offset + 8) as u8);
        let started = Instant::now();
        let mut early_ack = None;
        let mut handoff = voters[leader].request(Request::TransferLeader {
            target: (target + 1) as u64,
            direct: !target_drives,
        });
        if target_drives {
            assert_eq!(handoff.packets.len(), 1);
            let (destination, packet) = handoff.packets.pop().unwrap();
            assert_eq!(destination, (target + 1) as u64);
            transfer_packets += 1;
            transfer_bytes += packet.len();
            // The preceding writes caught the target up. Give it the handoff
            // message and let it drive the election on its own connections.
            if !persistent {
                voters[leader].connection.borrow_mut().take();
            }
            if early_probe {
                let before_drive = started.elapsed();
                let (acknowledged, reply) =
                    voters[target].drive_transfer_with_probe(packet, probe[0].clone());
                early_ack = Some(before_drive + acknowledged);
                handoff = reply;
            } else {
                handoff = voters[target].request(Request::DriveTransfer {
                    packet,
                    probe: None,
                });
            }
        }
        let exchange = started.elapsed();
        assert!(handoff.packets.is_empty());
        let (packets, bytes) = handoff.direct_traffic.unwrap();
        transfer_packets += packets;
        transfer_bytes += bytes;
        if !target_drives {
            voters[leader].request(Request::CloseDirectPeers);
        }
        if !persistent {
            for (index, voter) in voters.iter().enumerate() {
                if index != target {
                    voter.connection.borrow_mut().take();
                }
            }
        }
        voters[target].with_connection(|_| ());
        let (total, turnover, write_us) = if let Some(acknowledged) = early_ack {
            (
                acknowledged,
                Duration::ZERO,
                handoff.transfer_probe_us.unwrap(),
            )
        } else {
            let before_probe = started.elapsed();
            let (acknowledgment, _) = voters[target].direct_write(&probe, false);
            (
                before_probe + acknowledgment.client_time,
                before_probe - exchange,
                acknowledgment.client_time.as_micros(),
            )
        };
        transfers.push((
            total,
            exchange,
            turnover,
            write_us,
            handoff.transfer_observed_us.unwrap(),
        ));
        // Keep target links for the next write set. Check the former leader
        // before the next handoff, after releasing those links.
        if persistent {
            assert!(voters[leader].try_direct_write(&probe, false).is_none());
        } else if !target_drives || round + 1 == rounds {
            voters[target].request(Request::CloseDirectPeers);
            assert!(voters[leader].try_direct_write(&probe, false).is_none());
        }
        expected.extend(probe.iter().cloned());
        leader = target;
    }
    report_benchmark_boundary("workload", "end");
    if std::env::var_os("MATRIXRAFT_BENCH_DEFER_COMMIT_BROADCAST").is_some() {
        for (index, voter) in voters.iter().enumerate() {
            if index != leader {
                voter.connection.borrow_mut().take();
            }
        }
        voters[leader].direct_heartbeat();
        voters[leader].request(Request::CloseDirectPeers);
        report_benchmark_boundary("replication_drain", "end");
    }
    let mut totals = PeerAllocations::default();
    let mut wal_after = 0;
    for voter in &voters {
        if measure_allocations {
            let sample = voter
                .request(Request::StopProcessAllocations)
                .allocations
                .unwrap();
            totals.calls += sample.calls;
            totals.requested_bytes += sample.requested_bytes;
        }
        wal_after += voter
            .request(Request::InspectRange { start: 0, end: 0 })
            .logical_wal_bytes
            .unwrap();
        assert_application_history(voter, &expected);
    }
    drop(voters);
    let recovered = start();
    for voter in &recovered {
        deliver(
            &recovered,
            voter
                .request(Request::InspectRange { start: 0, end: 0 })
                .packets,
        );
    }
    for voter in &recovered {
        assert_application_history(voter, &expected);
    }
    if std::env::var_os("MATRIXRAFT_BENCH_TRANSFER_SAMPLES").is_some() {
        let timed_transfer_nanos: Vec<_> = transfers
            .iter()
            .map(|(elapsed, ..)| u64::try_from(elapsed.as_nanos()).unwrap())
            .collect();
        println!(
            "transfer_samples={}",
            serde_json::json!({
                "node_count": 5,
                "payload_bytes": payload_bytes,
                "timed_transfers": timed_transfer_nanos.len(),
                "seed_writes_per_transfer": 8,
                "probe_writes_per_transfer": 1,
                "verified_writes_per_voter": expected.len(),
                "timed_transfer_nanos": timed_transfer_nanos,
            }),
        );
    }
    transfers.sort_unstable_by_key(|(total, ..)| *total);
    let (total, exchange, turnover, write_us, observed) =
        transfers[(transfers.len() * 99).div_ceil(100) - 1];
    let median = transfers[(transfers.len() - 1) / 2].0;
    println!(
        "transfers={} verified_writes={} transfer_p99_us={} transfer_p50_us={} transfer_raft_packets={transfer_packets} transfer_raft_bytes={transfer_bytes} target_drives={target_drives} early_probe={early_probe} serial_writes={serial_writes} payload_bytes={payload_bytes} random_payloads={random_payloads}",
        transfers.len(),
        expected.len(),
        total.as_micros(),
        median.as_micros(),
    );
    println!(
        "transfer_tail_exchange_us={} target_observed_us={observed} connection_turnover_us={} first_write_ack_us={write_us}",
        exchange.as_micros(),
        turnover.as_micros(),
    );
    println!("transfer_wal_growth_bytes={}", wal_after - wal_before);
    if measure_allocations {
        println!(
            "transfer_allocation_calls={} transfer_allocation_bytes={}",
            totals.calls, totals.requested_bytes
        );
    }
}
