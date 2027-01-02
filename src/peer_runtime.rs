// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
//! Independent durable peers backed by the raft-rs consensus core.
//!
//! This API does not simulate remote peers. Call `process_ready` after each bounded input batch,
//! deliver its packets to their destinations, and supply a fresh application on
//! restart: committed entries replay from the beginning or a checkpoint. Membership
//! changes require the opt-in API and initial recovery before peer inputs;
//! checkpoints require an application restore callback during recovery and transfer.
use crate::{LogId, RaftError};
use prost::Message as ProstMessage;
use raft_core::{
    eraftpb::{
        ConfState, Entry, EntryType, HardState, Message, MessageType, Snapshot, SnapshotMetadata,
    },
    storage::MemStorage,
    Config, ProgressState, RawNode, ReadOnlyOption, StateRole, Storage,
};
use std::{
    cell::Cell,
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    fs::{File, OpenOptions},
    future::{poll_fn, Future},
    io::{IoSlice, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::{Duration, Instant},
};

#[path = "peer_host.rs"]
mod host;
pub use host::{PeerHost, PeerHostHandle, PeerHostRequest, PeerPacketDispatch, PeerReadyHandler};

#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;

#[cfg(target_os = "linux")]
#[path = "peer_shared_durability.rs"]
mod shared_durability;
#[cfg(target_os = "linux")]
pub use shared_durability::SharedWalDurability;

#[path = "peer_append_reorder.rs"]
mod append_reorder;
#[path = "peer_apply_pipeline.rs"]
mod apply_pipeline;
pub use apply_pipeline::{PeerApplyCompletion, PeerApplyTask};
#[path = "peer_campaign_receipts.rs"]
mod campaign_receipts;
#[path = "peer_checkpoint_file.rs"]
mod checkpoint_file;
#[path = "peer_checkpoint_policy.rs"]
mod checkpoint_policy;
pub use campaign_receipts::{PeerCampaignReceipt, PeerCampaignStatus};
#[path = "peer_commands.rs"]
mod commands;
#[path = "peer_flushed_membership.rs"]
mod flushed_membership;
pub use commands::PeerProposalOptions;
#[cfg(test)]
#[path = "peer_journal_crash_tests.rs"]
mod journal_crash_tests;
#[path = "peer_journal_file.rs"]
mod journal_file;
#[path = "peer_read_deadlines.rs"]
mod read_deadlines;
#[path = "peer_read_lease_fence.rs"]
mod read_lease_fence;
#[path = "peer_replica_progress.rs"]
mod replica_progress;
pub use replica_progress::{PeerReplicaProgress, PeerReplicaState};
#[path = "peer_replica_retention.rs"]
mod replica_retention;
#[path = "peer_startup_hold.rs"]
mod startup_hold;
#[path = "peer_wal_recycle.rs"]
mod wal_recycle;
pub use append_reorder::AppendReorderTuning;
use journal_file::JournalFile;
pub use read_deadlines::{PeerReadStatus, PeerReadTicket};
#[path = "peer_proposal_receipts.rs"]
mod proposal_receipts;
pub use proposal_receipts::{PeerProposalReceipt, PeerProposalStatus};
#[path = "peer_log_reader.rs"]
mod log_reader;
pub use log_reader::{PeerLogReader, ScrubStep};
#[path = "peer_async_reads.rs"]
mod async_reads;
#[path = "peer_log_cache.rs"]
mod log_cache;
pub use async_reads::{PeerLogReadCompletion, PeerLogReadTask};
#[path = "peer_lifecycle.rs"]
mod lifecycle;
pub use lifecycle::PeerOpenMode;
#[path = "peer_membership.rs"]
mod membership;
#[path = "peer_membership_roles.rs"]
mod membership_roles;
#[path = "peer_snapshot_stream.rs"]
mod snapshot_stream;
#[path = "peer_witness.rs"]
mod witness;
#[path = "peer_witness_identity.rs"]
mod witness_identity;
#[path = "peer_witness_voting.rs"]
mod witness_voting;
#[path = "peer_witness_wire.rs"]
mod witness_wire;
pub use membership::{MembershipChange, MembershipState};
pub use membership_roles::{PeerRole, PeerRoles};

const LIMIT: usize = 8 * 1024 * 1024;
/// Maximum application checkpoint size. Transfers and WAL records are segmented.
pub const MAX_CHECKPOINT_BYTES: usize = 256 * 1024 * 1024;
/// Bound for the streaming file checkpoint API, independent of the inline API.
pub const MAX_FILE_CHECKPOINT_BYTES: u64 = checkpoint_file::MAX_FILE_BYTES;
const INLINE_CHECKPOINT_BYTES: usize = 4 * 1024 * 1024;
const SNAPSHOT_ENCODED_LIMIT: usize = MAX_CHECKPOINT_BYTES + 64 * 1024;
const SNAPSHOT_FRAGMENT_BYTES: usize = 1024 * 1024;
const WAL_LIMIT: u64 = 512 * 1024 * 1024;
const MAGIC: &[u8; 4] = b"MRPW";
const COMMIT_WATERMARK_MAGIC: &[u8; 8] = b"MRPC0001";
const SHORT_COMMIT_WATERMARK_MAGIC: &[u8; 4] = b"MRPD";
const COMPACT_COMMAND_RECORD_VERSION: u32 = 5;
/// Frame magic of a journal laid out for zero-filled preallocation. Its frames end in one
/// `FRAME_END` byte after the payload, which is what lets recovery tell a write that was cut short
/// from a record that was damaged after it was acknowledged. A reader that does not know this magic
/// refuses the file at its first header.
const MAGIC_ZERO_TAIL: &[u8; 4] = b"MRPZ";
/// Last byte of every frame in a zero-tail journal. Never zero, so a frame whose last byte is zero
/// was not written to its end.
const FRAME_END: u8 = 0xA5;
/// The data of a snapshot that records where the log now begins but carries no application state.
///
/// `DurablePeer::trim_log_to` writes one when the application already holds the state of the
/// entries it drops. The peer never serves it to a lagging follower and never hands it to a restore
/// callback; see `trim_log_to`.
pub const DEFERRED_SNAPSHOT: &[u8] = b"matrixraft-deferred-snapshot-v1";
/// Whether `data` is the marker a log trim leaves in place of an application snapshot.
pub fn is_deferred_snapshot(data: &[u8]) -> bool {
    data == DEFERRED_SNAPSHOT
}

/// Static identity and bootstrap voters. These options must match on every reopen.
#[derive(Clone, Debug)]
pub struct PeerOptions {
    pub group_id: u64,
    pub node_id: u64,
    pub voters: Vec<u64>,
    /// A file in an existing directory, exclusively locked while the peer is open.
    pub wal_path: PathBuf,
}

/// Local consensus timing and replication admission budgets. Tick duration is
/// supplied by the host; these settings are not journaled and may change on reopen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerTuning {
    /// Storage creation and application recovery intent for this open attempt.
    pub open_mode: PeerOpenMode,
    pub election_tick: usize,
    pub heartbeat_tick: usize,
    /// Optional handoff deadline independent of elections. None retains the
    /// core-managed election-timeout deadline. Host ticks advance both clocks.
    pub transfer_timeout_tick: Option<usize>,
    pub pre_vote: bool,
    pub check_quorum: bool,
    pub max_size_per_msg: u64,
    pub max_inflight_msgs: usize,
    pub max_uncommitted_size: u64,
    /// Optional encoded-entry byte target for one application batch per Ready call.
    /// A single larger entry is delivered whole. None retains drain-to-idle behavior.
    pub max_apply_bytes: Option<u64>,
    /// Optional resident-entry high watermark. Eviction does not advance the
    /// checkpoint or logical log floor; cold entries remain in the journal.
    pub max_log_cache_bytes: Option<u64>,
    /// Optional entry-count bound for journal-backed replication reads. Resident
    /// replication and committed application batches retain their own budgets.
    pub max_disk_replicate_entries: Option<usize>,
    /// Maximum admitted quorum reads, including confirmations waiting for local
    /// application or caller polling. The default retains single-read admission.
    pub max_pending_reads: usize,
    /// Optional simultaneous outgoing checkpoint limit. Some frames every
    /// snapshot; None retains one bulk sender and the direct small-image path.
    pub max_checkpoint_sends: Option<usize>,
    /// Optional inactivity window for checkpoint transfers and final installation
    /// responses, in host ticks. None retains the existing phase-specific windows.
    pub checkpoint_inactivity_tick: Option<usize>,
    /// Optional nonzero `u64` applied encoded-entry byte threshold for due capture
    /// requests. None keeps captures entirely manual. This is not a journal size cap.
    pub checkpoint_after_bytes: Option<u64>,
    /// Optional logical WAL growth threshold for automatic flushed-log recycling,
    /// 1 byte through `u64::MAX`. Ready processing and ticks attempt recycling only
    /// at settled application/read boundaries, up to the durable flushed index
    /// and protected replicas' acknowledged positions. None keeps recycling manual.
    /// This is a hint, not a size cap: blocked retention may keep growing the WAL.
    pub wal_recycle_after_bytes: Option<u64>,
    /// Optional record-aligned journal segment target, 4 KiB through 512 MiB.
    /// Selects segmented storage for new journals and checkpoint replacements.
    /// Existing segmented journals retain their format when this is None.
    pub wal_segment_bytes: Option<u64>,
    /// Optional WAL preallocation chunk, 4 KiB through 512 MiB. When set, the journal reserves
    /// disk blocks ahead of its end in chunks of at least this size, so appends write into space
    /// that is already allocated. The file length stays the logical length of the log, so
    /// recovery is unchanged. The reserved space is disk the file holds beyond its length until
    /// the WAL is replaced by a checkpoint, per open peer. Linux only; ignored elsewhere, and a
    /// filesystem that cannot reserve space is tolerated. None, the default, reserves nothing.
    pub wal_preallocate_bytes: Option<u64>,
    /// Optional zero-filled WAL preallocation chunk, 4 KiB through 512 MiB. When set, a WAL the
    /// peer creates (a new one, or the replacement written by a checkpoint) is laid out as a
    /// zero-tail journal: the file is filled with zeros ahead of the log in chunks of at least this
    /// size and appends overwrite in place, so no append grows the file. The file is then longer
    /// than the log; `persisted_wal_bytes` stays the log's length. Recovery stops at the first
    /// all-zero header and drops a final record only when its last byte is zero and nothing but
    /// zeros follows, which only a write cut short can leave. A journal written without this
    /// setting is read as before and keeps its layout until a checkpoint replaces it. None, the
    /// default, writes the original layout.
    pub wal_zero_fill_bytes: Option<u64>,
    /// Store commit-only advances in compact frames in ordinary WALs.
    /// Readers must support compact watermarks before this is enabled.
    pub compact_commit_watermarks: bool,
    /// With compact watermarks enabled, write a shorter frame for 32-bit indexes.
    /// Enable after all readers support the short frame format.
    pub short_commit_watermarks: bool,
    /// Store the command marker once per all-command WAL record.
    /// Enable after all readers support compact command records.
    pub compact_command_records: bool,
    /// How long synchronous follower application can wait for an append to
    /// sync a command's commit position. The host must continue polling Ready.
    /// Zero syncs immediately.
    pub follower_command_sync_window: Duration,
    /// Optional bounded waiting window for out-of-order follower appends.
    /// None retains immediate core processing and rejection of missing prefixes.
    pub append_reorder: Option<AppendReorderTuning>,
    /// Opt-in host-owned application pipeline, 1 through 64 outstanding batches.
    /// None retains synchronous callbacks. Tasks must mutate each application in order.
    pub max_inflight_apply_tasks: Option<usize>,
    /// Optional monotonic startup window inhibiting ordinary elections and newer-term votes.
    /// None retains immediate election eligibility. This does not enable lease-based reads.
    pub startup_election_delay: Option<std::time::Duration>,
    /// Opt-in outstanding proposal receipt limit, 1 through 65536. None disables
    /// tracked proposal admission without changing ordinary proposals.
    pub max_pending_proposal_receipts: Option<usize>,
    /// Opt-in outstanding campaign receipt limit, 1 through 65536. None disables
    /// tracked campaign admission without changing ordinary election behavior.
    pub max_pending_campaign_receipts: Option<usize>,
    /// Optional response-silence window for retention and closest-follower selection.
    /// None retains every replica for retention and the core's handoff activity test.
    pub replica_inactivity_tick: Option<usize>,
    /// Bootstrap-only data-only voting for role-aware groups. This setting is
    /// part of the immutable identity and must be repeated on every reopen.
    /// Later changes use MembershipChange::SetWitnessVoting.
    pub bootstrap_witness_voting_disabled: bool,
}
impl Default for PeerTuning {
    fn default() -> Self {
        Self {
            open_mode: PeerOpenMode::OpenOrCreate,
            election_tick: 10,
            heartbeat_tick: 2,
            transfer_timeout_tick: None,
            pre_vote: true,
            check_quorum: true,
            max_size_per_msg: 1024 * 1024,
            max_inflight_msgs: 64,
            max_uncommitted_size: 4 * 1024 * 1024,
            max_apply_bytes: None,
            max_log_cache_bytes: None,
            max_disk_replicate_entries: None,
            max_pending_reads: 1,
            max_checkpoint_sends: None,
            checkpoint_inactivity_tick: None,
            checkpoint_after_bytes: None,
            wal_recycle_after_bytes: None,
            wal_segment_bytes: None,
            wal_preallocate_bytes: None,
            wal_zero_fill_bytes: None,
            compact_commit_watermarks: false,
            short_commit_watermarks: false,
            compact_command_records: false,
            follower_command_sync_window: Duration::ZERO,
            append_reorder: None,
            max_inflight_apply_tasks: None,
            startup_election_delay: None,
            max_pending_proposal_receipts: None,
            max_pending_campaign_receipts: None,
            replica_inactivity_tick: None,
            bootstrap_witness_voting_disabled: false,
        }
    }
}
impl PeerTuning {
    fn application_read_budget(self) -> Option<u64> {
        self.max_apply_bytes
            .or_else(|| self.max_log_cache_bytes.map(|bytes| bytes.min(65536)))
            .or_else(|| self.max_inflight_apply_tasks.map(|_| 65536))
    }
    fn config(self, id: u64) -> Result<Config, RaftError> {
        self.open_mode.validate()?;
        startup_hold::Hold::validate(self.startup_election_delay)?;
        if self.election_tick > usize::MAX / 2
            || self
                .replica_inactivity_tick
                .is_some_and(|ticks| ticks == 0 || ticks > usize::MAX / 2)
            || self
                .checkpoint_inactivity_tick
                .is_some_and(|ticks| ticks == 0 || ticks > usize::MAX / 2)
            || self
                .max_pending_proposal_receipts
                .is_some_and(|limit| !(1..=65536).contains(&limit))
            || self
                .max_pending_campaign_receipts
                .is_some_and(|limit| !(1..=65536).contains(&limit))
            || self
                .max_inflight_apply_tasks
                .is_some_and(|limit| !(1..=64).contains(&limit))
            || self.checkpoint_after_bytes == Some(0)
            || self.wal_recycle_after_bytes == Some(0)
            || self
                .wal_segment_bytes
                .is_some_and(|bytes| !(4096..=WAL_LIMIT).contains(&bytes))
            || self
                .transfer_timeout_tick
                .is_some_and(|ticks| ticks == 0 || ticks > usize::MAX / 2)
            || self.max_size_per_msg == 0
            || self.max_size_per_msg > (LIMIT / 2) as u64
            || self.max_inflight_msgs > 65536
            || !(1..=1024).contains(&self.max_pending_reads)
            || self
                .max_disk_replicate_entries
                .is_some_and(|limit| !(1..=65536).contains(&limit))
            || self
                .max_checkpoint_sends
                .is_some_and(|limit| !(1..=64).contains(&limit))
            || self
                .max_apply_bytes
                .is_some_and(|bytes| bytes == 0 || bytes > 4 * 1024 * 1024)
            || self
                .max_log_cache_bytes
                .is_some_and(|bytes| bytes == 0 || bytes > WAL_LIMIT)
            || self
                .wal_preallocate_bytes
                .is_some_and(|bytes| !(4096..=WAL_LIMIT).contains(&bytes))
            || self
                .wal_zero_fill_bytes
                .is_some_and(|bytes| !(4096..=WAL_LIMIT).contains(&bytes))
        {
            return Err(invalid("peer tuning exceeds supported bounds"));
        }
        if let Some(reorder) = self.append_reorder {
            reorder.validate()?;
        }
        let config = Config {
            id,
            election_tick: self.election_tick,
            heartbeat_tick: self.heartbeat_tick,
            pre_vote: self.pre_vote,
            check_quorum: self.check_quorum,
            max_size_per_msg: self.max_size_per_msg,
            max_inflight_msgs: self.max_inflight_msgs,
            max_uncommitted_size: self.max_uncommitted_size,
            max_committed_size_per_ready: self.application_read_budget().unwrap_or(u64::MAX),
            read_only_option: ReadOnlyOption::Safe,
            ..Default::default()
        };
        config.validate().map_err(invalid)?;
        Ok(config)
    }
}
/// Outcome for one committed application entry. Retry must leave the entry
/// unconsumed; errors remain fatal to the open peer instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyDecision {
    Applied,
    Retry,
}

/// A restore retry must leave the application unchanged. Each attempt receives
/// a fresh reader at the beginning of the already persisted checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RestoreDecision {
    Restored,
    Retry,
}

/// One borrowed application entry, including empty election no-ops.
#[derive(Clone, Debug)]
pub struct ApplicationEntry<'a> {
    pub position: LogId,
    pub payload: &'a [u8],
    /// The committed position was synced before this entry became available.
    pub is_command: bool,
    /// A witness retained the log position without the ordinary proposal payload.
    pub is_metadata: bool,
}

/// A contiguous run of application entries that never crosses a membership change.
/// Payloads borrow the committed log batch and cannot outlive the callback.
#[derive(Clone, Copy)]
pub struct ApplicationBatch<'a> {
    entries: &'a [Entry],
}
fn application_entry(entry: &Entry) -> ApplicationEntry<'_> {
    ApplicationEntry {
        position: LogId {
            term: entry.term,
            index: entry.index,
        },
        payload: &entry.data,
        is_command: commands::is_command(entry),
        is_metadata: witness_wire::is_metadata(entry.entry_type, &entry.context),
    }
}
impl<'a> ApplicationBatch<'a> {
    pub fn len(self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(self) -> bool {
        self.entries.is_empty()
    }
    pub fn get(self, index: usize) -> Option<ApplicationEntry<'a>> {
        self.entries.get(index).map(application_entry)
    }
    pub fn iter(
        self,
    ) -> impl ExactSizeIterator<Item = ApplicationEntry<'a>> + DoubleEndedIterator + 'a {
        self.entries.iter().map(application_entry)
    }
}
struct ApplyProgress {
    consumed: usize,
    error: Option<RaftError>,
}

/// A binary protobuf packet. Delivery must preserve these bytes.
#[derive(Clone, Debug)]
pub struct PeerPacket {
    pub to: u64,
    pub bytes: Vec<u8>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Packet {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    group: u64,
    #[prost(bytes = "bytes", tag = "3")]
    message: prost::bytes::Bytes,
}

#[cfg(test)]
fn canonical_packet(packet: &Packet, bytes: &[u8]) -> bool {
    let header = Packet {
        version: packet.version,
        group: packet.group,
        message: Default::default(),
    };
    // Two scalar fields and the payload key/length fit in 28 bytes even with
    // maximum-width varints. Compare the payload without encoding another copy.
    let mut storage = [0u8; 32];
    let mut output = storage.as_mut_slice();
    if header.encode(&mut output).is_err() {
        return false;
    }
    if !packet.message.is_empty() {
        prost::encoding::encode_key(3, prost::encoding::WireType::LengthDelimited, &mut output);
        prost::encoding::encode_varint(packet.message.len() as u64, &mut output);
    }
    let length = 32 - output.len();
    bytes.len() == length + packet.message.len()
        && bytes[..length] == storage[..length]
        && bytes[length..] == packet.message
}

fn take_canonical_varint(input: &mut &[u8]) -> Option<u64> {
    let original = *input;
    let mut value = 0u64;
    for index in 0..10 {
        let byte = *input.first()?;
        *input = &input[1..];
        if index == 9 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 0x7f) << (7 * index);
        if byte & 0x80 == 0 {
            let used = original.len() - input.len();
            return (prost::encoding::encoded_len_varint(value) == used).then_some(value);
        }
    }
    None
}

fn decode_canonical_packet(bytes: &[u8]) -> Option<(u32, u64, &[u8])> {
    let (version, group, message, remaining) = decode_packet_prefix(bytes)?;
    remaining.is_empty().then_some((version, group, message))
}

fn decode_packet_prefix(bytes: &[u8]) -> Option<(u32, u64, &[u8], &[u8])> {
    let mut input = bytes;
    let version = if input.first() == Some(&0x08) {
        input = &input[1..];
        u32::try_from(take_canonical_varint(&mut input)?).ok()?
    } else {
        0
    };
    if version == 0 {
        return None;
    }
    let group = if input.first() == Some(&0x10) {
        input = &input[1..];
        let group = take_canonical_varint(&mut input)?;
        if group == 0 {
            return None;
        }
        group
    } else {
        0
    };
    let message = if input.first() == Some(&0x1a) {
        input = &input[1..];
        let length = usize::try_from(take_canonical_varint(&mut input)?).ok()?;
        if length == 0 || input.len() < length {
            return None;
        }
        let (message, remaining) = input.split_at(length);
        input = remaining;
        message
    } else {
        &[]
    };
    Some((version, group, message, input))
}

fn canonical_message_entry_count(bytes: &[u8]) -> Option<usize> {
    let mut input = bytes;
    for tag in 1..=6 {
        if input.first() == Some(&((tag << 3) as u8)) {
            input = &input[1..];
            take_canonical_varint(&mut input)?;
        }
    }
    let mut count = 0usize;
    while input.first() == Some(&0x3a) {
        input = &input[1..];
        let length = usize::try_from(take_canonical_varint(&mut input)?).ok()?;
        if input.len() < length {
            return None;
        }
        input = &input[length..];
        count = count.checked_add(1)?;
    }
    Some(count)
}

fn exact_message_without_snapshot(message: &Message, bytes: &[u8], metadata: &mut Vec<u8>) -> bool {
    fn consume(input: &mut &[u8], expected: &[u8]) -> bool {
        if input.len() < expected.len() || input[..expected.len()] != *expected {
            return false;
        }
        *input = &input[expected.len()..];
        true
    }
    fn consume_metadata(input: &mut &[u8], metadata: &mut Vec<u8>) -> bool {
        let matches = consume(input, metadata);
        metadata.clear();
        matches
    }

    if message.snapshot.is_some() {
        return false;
    }
    metadata.clear();
    if message.msg_type != 0 {
        prost::encoding::int32::encode(1, &message.msg_type, &mut *metadata);
    }
    if message.to != 0 {
        prost::encoding::uint64::encode(2, &message.to, &mut *metadata);
    }
    if message.from != 0 {
        prost::encoding::uint64::encode(3, &message.from, &mut *metadata);
    }
    if message.term != 0 {
        prost::encoding::uint64::encode(4, &message.term, &mut *metadata);
    }
    if message.log_term != 0 {
        prost::encoding::uint64::encode(5, &message.log_term, &mut *metadata);
    }
    if message.index != 0 {
        prost::encoding::uint64::encode(6, &message.index, &mut *metadata);
    }
    let mut input = bytes;
    if !consume_metadata(&mut input, metadata) {
        return false;
    }
    for entry in &message.entries {
        prost::encoding::encode_key(
            7,
            prost::encoding::WireType::LengthDelimited,
            &mut *metadata,
        );
        prost::encoding::encode_varint(entry.encoded_len() as u64, &mut *metadata);
        if entry.entry_type != 0 {
            prost::encoding::int32::encode(1, &entry.entry_type, &mut *metadata);
        }
        if entry.term != 0 {
            prost::encoding::uint64::encode(2, &entry.term, &mut *metadata);
        }
        if entry.index != 0 {
            prost::encoding::uint64::encode(3, &entry.index, &mut *metadata);
        }
        if !entry.data.is_empty() {
            prost::encoding::encode_key(
                4,
                prost::encoding::WireType::LengthDelimited,
                &mut *metadata,
            );
            prost::encoding::encode_varint(entry.data.len() as u64, &mut *metadata);
        }
        if !consume_metadata(&mut input, metadata) || !consume(&mut input, &entry.data) {
            return false;
        }
        if entry.sync_log {
            prost::encoding::bool::encode(5, &entry.sync_log, &mut *metadata);
        }
        if !entry.context.is_empty() {
            prost::encoding::encode_key(
                6,
                prost::encoding::WireType::LengthDelimited,
                &mut *metadata,
            );
            prost::encoding::encode_varint(entry.context.len() as u64, &mut *metadata);
        }
        if !consume_metadata(&mut input, metadata) || !consume(&mut input, &entry.context) {
            return false;
        }
    }
    if message.commit != 0 {
        prost::encoding::uint64::encode(8, &message.commit, &mut *metadata);
    }
    if message.reject {
        prost::encoding::bool::encode(10, &message.reject, &mut *metadata);
    }
    if message.reject_hint != 0 {
        prost::encoding::uint64::encode(11, &message.reject_hint, &mut *metadata);
    }
    if !message.context.is_empty() {
        prost::encoding::encode_key(
            12,
            prost::encoding::WireType::LengthDelimited,
            &mut *metadata,
        );
        prost::encoding::encode_varint(message.context.len() as u64, &mut *metadata);
    }
    if !consume_metadata(&mut input, metadata) || !consume(&mut input, &message.context) {
        return false;
    }
    if message.request_snapshot != 0 {
        prost::encoding::uint64::encode(13, &message.request_snapshot, &mut *metadata);
    }
    if message.deprecated_priority != 0 {
        prost::encoding::uint64::encode(14, &message.deprecated_priority, &mut *metadata);
    }
    if message.commit_term != 0 {
        prost::encoding::uint64::encode(15, &message.commit_term, &mut *metadata);
    }
    if message.priority != 0 {
        prost::encoding::int64::encode(16, &message.priority, &mut *metadata);
    }
    consume_metadata(&mut input, metadata) && input.is_empty()
}

fn exact_encoding(message: &impl ProstMessage, bytes: &[u8], output: &mut Vec<u8>) -> bool {
    output.clear();
    output.reserve(message.encoded_len());
    message.encode(&mut *output).is_ok() && output == bytes
}

fn exact_batch_encoding(batch: &WalBatch, bytes: &[u8], output: &mut Vec<u8>) -> bool {
    fn consume(input: &mut &[u8], output: &mut Vec<u8>) -> bool {
        if input.len() < output.len() || input[..output.len()] != *output {
            return false;
        }
        *input = &input[output.len()..];
        output.clear();
        true
    }
    fn consume_bytes(
        tag: u32,
        value: &[u8],
        present: bool,
        input: &mut &[u8],
        output: &mut Vec<u8>,
    ) -> bool {
        if !present {
            return true;
        }
        prost::encoding::encode_key(
            tag,
            prost::encoding::WireType::LengthDelimited,
            &mut *output,
        );
        prost::encoding::encode_varint(value.len() as u64, &mut *output);
        if !consume(input, output) || input.len() < value.len() || input[..value.len()] != *value {
            return false;
        }
        *input = &input[value.len()..];
        true
    }

    let mut input = bytes;
    output.clear();
    if batch.version != 0 {
        prost::encoding::uint32::encode(1, &batch.version, &mut *output);
    }
    if batch.group != 0 {
        prost::encoding::uint64::encode(2, &batch.group, &mut *output);
    }
    if batch.node != 0 {
        prost::encoding::uint64::encode(3, &batch.node, &mut *output);
    }
    prost::encoding::uint64::encode_packed(4, &batch.voters, &mut *output);
    if !consume(&mut input, output)
        || !consume_bytes(
            5,
            &batch.hard_state,
            !batch.hard_state.is_empty(),
            &mut input,
            output,
        )
    {
        return false;
    }
    for entry in &batch.entries {
        if !consume_bytes(6, entry, true, &mut input, output) {
            return false;
        }
    }
    if !consume_bytes(
        7,
        &batch.snapshot,
        !batch.snapshot.is_empty(),
        &mut input,
        output,
    ) {
        return false;
    }
    if batch.snapshot_offset != 0 {
        prost::encoding::uint64::encode(8, &batch.snapshot_offset, &mut *output);
    }
    if batch.snapshot_total != 0 {
        prost::encoding::uint64::encode(9, &batch.snapshot_total, &mut *output);
    }
    if batch.snapshot_digest != 0 {
        prost::encoding::uint64::encode(10, &batch.snapshot_digest, &mut *output);
    }
    if !consume(&mut input, output)
        || !consume_bytes(
            11,
            &batch.payload_manifest,
            !batch.payload_manifest.is_empty(),
            &mut input,
            output,
        )
    {
        return false;
    }
    prost::encoding::uint64::encode_packed(12, &batch.permitted, &mut *output);
    if batch.flushed_index != 0 {
        prost::encoding::uint64::encode(13, &batch.flushed_index, &mut *output);
    }
    if !batch.promotion_policy.is_empty() {
        prost::encoding::bytes::encode(14, &batch.promotion_policy, &mut *output);
    }
    if !batch.flushed_membership.is_empty() {
        prost::encoding::bytes::encode(15, &batch.flushed_membership, &mut *output);
    }
    if batch.durable_commands {
        prost::encoding::bool::encode(16, &true, &mut *output);
    }
    if !batch.witness_identity.is_empty() {
        prost::encoding::bytes::encode(17, &batch.witness_identity, &mut *output);
    }
    consume(&mut input, output) && input.is_empty()
}

fn exact_snapshot_encoding(snapshot: &Snapshot, bytes: &[u8], output: &mut Vec<u8>) -> bool {
    output.clear();
    if !snapshot.data.is_empty() {
        prost::encoding::encode_key(1, prost::encoding::WireType::LengthDelimited, &mut *output);
        prost::encoding::encode_varint(snapshot.data.len() as u64, &mut *output);
    }
    let prefix = output.len();
    if let Some(metadata) = &snapshot.metadata {
        prost::encoding::message::encode(2, metadata, &mut *output);
    }
    let data_end = prefix + snapshot.data.len();
    bytes.len() == data_end + output.len() - prefix
        && bytes[..prefix] == output[..prefix]
        && bytes[prefix..data_end] == snapshot.data
        && bytes[data_end..] == output[prefix..]
}

fn decode_owned_snapshot(
    bytes: prost::bytes::BytesMut,
    output: &mut Vec<u8>,
) -> Result<Arc<Snapshot>, RaftError> {
    let wire = bytes.as_ref();
    if wire.first() != Some(&0x0a) {
        return Err(storage_error("checkpoint snapshot encoding is invalid"));
    }
    let mut cursor = &wire[1..];
    let data_len =
        usize::try_from(prost::encoding::decode_varint(&mut cursor).map_err(storage_error)?)
            .map_err(storage_error)?;
    if data_len == 0 {
        return Err(storage_error("checkpoint snapshot data is empty"));
    }
    let data_start = wire.len() - cursor.len();
    let data_end = data_start
        .checked_add(data_len)
        .filter(|end| *end < wire.len())
        .ok_or_else(|| storage_error("checkpoint snapshot data is truncated"))?;
    if wire[data_end] != 0x12 {
        return Err(storage_error("checkpoint snapshot metadata is missing"));
    }
    let mut metadata_cursor = &wire[data_end + 1..];
    let metadata_len = usize::try_from(
        prost::encoding::decode_varint(&mut metadata_cursor).map_err(storage_error)?,
    )
    .map_err(storage_error)?;
    let metadata_start = wire.len() - metadata_cursor.len();
    let metadata_end = metadata_start
        .checked_add(metadata_len)
        .filter(|end| *end == wire.len())
        .ok_or_else(|| storage_error("checkpoint snapshot metadata is truncated"))?;
    let metadata =
        SnapshotMetadata::decode(&wire[metadata_start..metadata_end]).map_err(storage_error)?;

    let mut prefix = [0u8; 16];
    let prefix_capacity = prefix.len();
    let mut prefix_output = prefix.as_mut_slice();
    prost::encoding::encode_key(
        1,
        prost::encoding::WireType::LengthDelimited,
        &mut prefix_output,
    );
    prost::encoding::encode_varint(data_len as u64, &mut prefix_output);
    let prefix_len = prefix_capacity - prefix_output.len();
    output.clear();
    prost::encoding::message::encode(2, &metadata, &mut *output);
    if wire[..data_start] != prefix[..prefix_len] || wire[data_end..] != *output {
        return Err(storage_error(
            "checkpoint snapshot encoding is not canonical",
        ));
    }

    let mut data = Vec::from(bytes);
    data.copy_within(data_start..data_end, 0);
    data.truncate(data_len);
    Ok(Arc::new(Snapshot {
        data,
        metadata: Some(metadata),
    }))
}

fn encode_packet(group: u64, message: &Message) -> Result<Vec<u8>, RaftError> {
    encode_envelope(1, group, message)
}

fn encode_envelope(
    version: u32,
    group: u64,
    message: &impl ProstMessage,
) -> Result<Vec<u8>, RaftError> {
    encode_envelope_reserved(version, group, message, 0)
}

fn encode_envelope_reserved(
    version: u32,
    group: u64,
    message: &impl ProstMessage,
    reserve: usize,
) -> Result<Vec<u8>, RaftError> {
    let mut bytes = encode_envelope_prefix(version, group, message.encoded_len(), reserve)?;
    message.encode(&mut bytes).map_err(invalid)?;
    Ok(bytes)
}

fn encode_envelope_prefix(
    version: u32,
    group: u64,
    message_len: usize,
    reserve: usize,
) -> Result<Vec<u8>, RaftError> {
    let header = Packet {
        version,
        group,
        message: Default::default(),
    };
    let size = header.encoded_len()
        + if message_len == 0 {
            0
        } else {
            1 + prost::encoding::encoded_len_varint(message_len as u64) + message_len
        };
    if size.saturating_add(reserve) > LIMIT {
        return Err(invalid("outgoing peer packet exceeds size limit"));
    }
    let mut bytes = Vec::with_capacity(size + reserve);
    header.encode(&mut bytes).map_err(invalid)?;
    if message_len != 0 {
        prost::encoding::encode_key(3, prost::encoding::WireType::LengthDelimited, &mut bytes);
        prost::encoding::encode_varint(message_len as u64, &mut bytes);
    }
    Ok(bytes)
}
#[derive(Clone, PartialEq, prost::Message)]
struct WalBatch {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    group: u64,
    #[prost(uint64, tag = "3")]
    node: u64,
    #[prost(uint64, repeated, packed = "true", tag = "4")]
    voters: Vec<u64>,
    #[prost(bytes = "vec", tag = "5")]
    hard_state: Vec<u8>,
    #[prost(bytes = "bytes", repeated, tag = "6")]
    entries: Vec<prost::bytes::Bytes>,
    #[prost(bytes = "bytes", tag = "7")]
    snapshot: prost::bytes::Bytes,
    #[prost(uint64, tag = "8")]
    snapshot_offset: u64,
    #[prost(uint64, tag = "9")]
    snapshot_total: u64,
    #[prost(uint64, tag = "10")]
    snapshot_digest: u64,
    #[prost(bytes = "vec", tag = "11")]
    payload_manifest: Vec<u8>,
    #[prost(uint64, repeated, packed = "true", tag = "12")]
    permitted: Vec<u64>,
    /// How far the host's durable application has flushed, so a restart need not deliver entries
    /// at or below it again. Zero when absent. Only ever written by `set_flushed_index`.
    #[prost(uint64, tag = "13")]
    flushed_index: u64,
    #[prost(bytes = "vec", tag = "14")]
    promotion_policy: Vec<u8>,
    #[prost(bytes = "vec", tag = "15")]
    flushed_membership: Vec<u8>,
    /// Announces command semantics to readers with an exact-encoding fence.
    #[prost(bool, tag = "16")]
    durable_commands: bool,
    #[prost(bytes = "vec", tag = "17")]
    witness_identity: Vec<u8>,
}
fn invalid(s: impl ToString) -> RaftError {
    RaftError::InvalidRequest(s.to_string())
}
fn busy(s: impl ToString) -> RaftError {
    RaftError::Busy(s.to_string())
}
impl DurablePeer {
    /// A rejected proposal leaves the core's uncommitted accounting unchanged,
    /// so a drop that would have exceeded the budget is a full budget, which
    /// frees as entries commit. Any other core refusal stays an invalid request.
    fn refused_proposal(&self, error: raft_core::Error, added: usize) -> RaftError {
        let dropped = matches!(error, raft_core::Error::ProposalDropped);
        let used = self.raw.raft.uncommitted_size() as u64;
        if dropped && used.saturating_add(added as u64) > self.uncommitted_limit {
            return busy("uncommitted proposal bytes would exceed the limit");
        }
        invalid(error)
    }
}
fn storage_error(s: impl ToString) -> RaftError {
    RaftError::Storage(s.to_string())
}
fn digest(bytes: &[u8]) -> u64 {
    digest_extend(0xcbf29ce484222325, bytes)
}
fn digest_extend(state: u64, bytes: &[u8]) -> u64 {
    bytes.iter().fold(state, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x100000001b3)
    })
}

fn wal_configuration_digest(voters: &[u64], permitted: &[u64]) -> u64 {
    [voters, permitted]
        .into_iter()
        .fold(digest(b"matrixraft-wal-configuration"), |h, ids| {
            let h = digest_extend(h, &(ids.len() as u64).to_be_bytes());
            ids.iter()
                .fold(h, |h, id| digest_extend(h, &id.to_be_bytes()))
        })
}

fn wal_record_checksum(bytes: &[u8], configuration: &WalConfiguration<'_>) -> u64 {
    let checksum = digest(bytes);
    // Compact records start with the canonical one-byte version field.
    if bytes.starts_with(&[8, COMPACT_COMMAND_RECORD_VERSION as u8]) {
        digest_extend(checksum, &configuration.digest.to_be_bytes())
    } else {
        checksum
    }
}

struct WalConfiguration<'a> {
    voters: &'a [u64],
    permitted: &'a [u64],
    digest: u64,
}

impl<'a> WalConfiguration<'a> {
    fn new(voters: &'a [u64], permitted: &'a [u64]) -> Self {
        Self {
            voters,
            permitted,
            digest: wal_configuration_digest(voters, permitted),
        }
    }
}

impl WalBatch {
    fn matches_configuration(&self, configuration: &WalConfiguration<'_>, offset: u64) -> bool {
        if self.version == COMPACT_COMMAND_RECORD_VERSION {
            offset != 0
                && self.voters.is_empty()
                && self.permitted.is_empty()
                && !self.entries.is_empty()
                && self.durable_commands
                && self.witness_identity.is_empty()
                && self.snapshot.is_empty()
                && self.payload_manifest.is_empty()
                && self.promotion_policy.is_empty()
                && self.flushed_index == 0
                && self.flushed_membership.is_empty()
                && self.snapshot_offset == 0
                && self.snapshot_total == 0
                && self.snapshot_digest == 0
        } else {
            self.voters == configuration.voters && self.permitted == configuration.permitted
        }
    }
}
fn watermark_checksum(prefix: &[u8], group: u64, node: u64, offset: u64) -> u64 {
    let checksum = digest(prefix);
    let checksum = digest_extend(checksum, &group.to_be_bytes());
    let checksum = digest_extend(checksum, &node.to_be_bytes());
    digest_extend(checksum, &offset.to_be_bytes())
}

fn encode_commit_watermark(commit: u64, group: u64, node: u64, offset: u64) -> [u8; 24] {
    let mut frame = [0; 24];
    frame[..8].copy_from_slice(COMMIT_WATERMARK_MAGIC);
    frame[8..16].copy_from_slice(&commit.to_be_bytes());
    let checksum = watermark_checksum(&frame[..16], group, node, offset);
    frame[16..].copy_from_slice(&checksum.to_be_bytes());
    frame
}

fn encode_short_commit_watermark(commit: u32, group: u64, node: u64, offset: u64) -> [u8; 16] {
    let mut frame = [0; 16];
    frame[..4].copy_from_slice(SHORT_COMMIT_WATERMARK_MAGIC);
    frame[4..8].copy_from_slice(&commit.to_be_bytes());
    let checksum = watermark_checksum(&frame[..8], group, node, offset);
    frame[8..].copy_from_slice(&checksum.to_be_bytes());
    frame
}

fn decode_commit_watermark(
    frame: &[u8],
    group: u64,
    node: u64,
    offset: u64,
) -> Result<u64, RaftError> {
    let (commit, checksum_at) = match frame.len() {
        16 if &frame[..4] == SHORT_COMMIT_WATERMARK_MAGIC => (
            u64::from(u32::from_be_bytes(frame[4..8].try_into().unwrap())),
            8,
        ),
        24 if &frame[..8] == COMMIT_WATERMARK_MAGIC => {
            (u64::from_be_bytes(frame[8..16].try_into().unwrap()), 16)
        }
        _ => return Err(storage_error("invalid peer WAL commit watermark")),
    };
    let checksum = u64::from_be_bytes(frame[checksum_at..].try_into().unwrap());
    if offset == 0
        || commit == 0
        || checksum != watermark_checksum(&frame[..checksum_at], group, node, offset)
    {
        return Err(storage_error("invalid peer WAL commit watermark"));
    }
    Ok(commit)
}

fn write_all_vectored(file: &mut impl Write, buffers: &mut [IoSlice<'_>]) -> std::io::Result<()> {
    let mut remaining = buffers;
    while !remaining.is_empty() {
        match file.write_vectored(remaining) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write complete peer WAL record",
                ));
            }
            Ok(written) => IoSlice::advance_slices(&mut remaining, written),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}
fn write_parts_vectored<'a>(
    file: &mut impl Write,
    parts: impl IntoIterator<Item = &'a [u8]>,
) -> std::io::Result<()> {
    let mut parts = parts.into_iter().filter(|part| !part.is_empty());
    // Descriptor staging stays bounded even when one Ready contains a long suffix.
    let mut buffers: [IoSlice<'a>; 64] = std::array::from_fn(|_| IoSlice::new(&[]));
    loop {
        let mut count = 0;
        for (buffer, part) in buffers.iter_mut().zip(parts.by_ref()) {
            *buffer = IoSlice::new(part);
            count += 1;
        }
        if count == 0 {
            return Ok(());
        }
        write_all_vectored(file, &mut buffers[..count])?;
    }
}
fn batch(options: &PeerOptions, hs: Option<&HardState>, entries: &[Entry]) -> WalBatch {
    WalBatch {
        version: 1,
        group: options.group_id,
        node: options.node_id,
        voters: options.voters.clone(),
        hard_state: hs.map(ProstMessage::encode_to_vec).unwrap_or_default(),
        entries: entries
            .iter()
            .map(|entry| entry.encode_to_vec().into())
            .collect(),
        snapshot: Default::default(),
        snapshot_offset: 0,
        snapshot_total: 0,
        snapshot_digest: 0,
        payload_manifest: Vec::new(),
        permitted: Vec::new(),
        flushed_index: 0,
        promotion_policy: Vec::new(),
        flushed_membership: Vec::new(),
        durable_commands: entries.iter().any(commands::is_command),
        witness_identity: Vec::new(),
    }
}
#[derive(Clone)]
struct PeerStorage {
    journal_reader: Arc<Mutex<journal_file::ReaderSource>>,
    witness_identity: Option<Arc<witness_identity::Identity>>,
    cache: log_cache::Cache,
    max_disk_replicate_entries: Option<usize>,
    permitted: Vec<u64>,
    memory: MemStorage,
    async_reads: Arc<Mutex<Option<async_reads::State>>>,
    checkpoint: Arc<Mutex<Option<Arc<Snapshot>>>>,
    checkpoint_promotions: Arc<Mutex<Vec<u8>>>,
    payload_directory: PathBuf,
    payload: Arc<Mutex<Option<Arc<checkpoint_file::Blob>>>>,
    /// Raised when a follower needed a snapshot and only a deferred one existed.
    snapshot_wanted: Arc<std::sync::atomic::AtomicBool>,
    /// What the current journal generation holds, shared by every cold reader of it. The outer
    /// cell names the current generation's index: a checkpoint swaps in a fresh one, and a reader
    /// captured earlier keeps the index of the file it is still reading.
    log_index: Arc<Mutex<Arc<Mutex<log_reader::LogIndex>>>>,
}
impl PeerStorage {
    /// The index for the journal generation that is current now.
    fn current_log_index(&self) -> Arc<Mutex<log_reader::LogIndex>> {
        Arc::clone(&self.log_index.lock().unwrap())
    }
}
impl std::ops::Deref for PeerStorage {
    type Target = MemStorage;
    fn deref(&self) -> &Self::Target {
        &self.memory
    }
}
impl Storage for PeerStorage {
    fn initial_state(&self) -> raft_core::Result<raft_core::RaftState> {
        self.memory.initial_state()
    }
    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: raft_core::GetEntriesContext,
    ) -> raft_core::Result<Vec<Entry>> {
        let result = async_reads::fetch(self, low, high, max_size.into(), context);
        if result.is_err() && self.cache.check().is_err() {
            // Ready generation panics on Storage errors. An empty slice leaves
            // its committed cursor unchanged; the peer raises the sticky fatal
            // error before exposing Ready contents or advancing the core.
            return Ok(Vec::new());
        }
        result
    }
    fn term(&self, index: u64) -> raft_core::Result<u64> {
        if self.cache.enabled() && index < self.memory.first_index()? {
            let checkpoint = self.checkpoint.lock().unwrap();
            let floor = checkpoint
                .as_ref()
                .map_or(0, |image| image.get_metadata().index);
            if index < floor {
                return Err(raft_core::Error::Store(raft_core::StorageError::Compacted));
            }
            if index == floor {
                return Ok(checkpoint
                    .as_ref()
                    .map_or(0, |image| image.get_metadata().term));
            }
            drop(checkpoint);
            return self
                .cache
                .entries(index, index + 1, None)
                .map_err(|_| raft_core::Error::Store(raft_core::StorageError::Unavailable))?
                .first()
                .map(|entry| entry.term)
                .ok_or(raft_core::Error::Store(
                    raft_core::StorageError::Unavailable,
                ));
        }
        self.memory.term(index)
    }
    fn first_index(&self) -> raft_core::Result<u64> {
        if self.cache.enabled() {
            return Ok(self
                .checkpoint
                .lock()
                .unwrap()
                .as_ref()
                .map_or(1, |image| image.get_metadata().index + 1));
        }
        self.memory.first_index()
    }
    fn last_index(&self) -> raft_core::Result<u64> {
        self.memory.last_index()
    }
    fn snapshot(&self, request_index: u64, _to: u64) -> raft_core::Result<Snapshot> {
        let checkpoint = self.checkpoint.lock().unwrap();
        if checkpoint
            .as_ref()
            .is_some_and(|snapshot| is_deferred_snapshot(&snapshot.data))
        {
            // The log below this point is gone and no application image replaces it yet. Say so,
            // so the host can produce a checkpoint; the follower waits for the next attempt.
            self.snapshot_wanted
                .store(true, std::sync::atomic::Ordering::Relaxed);
            return Err(raft_core::Error::Store(
                raft_core::StorageError::SnapshotTemporarilyUnavailable,
            ));
        }
        let result = checkpoint
            .as_ref()
            .filter(|snapshot| snapshot.get_metadata().index >= request_index)
            .map(|snapshot| snapshot.as_ref().clone())
            .ok_or(raft_core::Error::Store(
                raft_core::StorageError::SnapshotTemporarilyUnavailable,
            ));
        if result.is_err() {
            self.snapshot_wanted
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }
}
fn validate_snapshot_for(
    snapshot: &Snapshot,
    voters: &[u64],
    permitted: &[u64],
) -> Result<(), RaftError> {
    let meta = snapshot.get_metadata();
    let expected = ConfState {
        voters: voters.to_vec(),
        ..Default::default()
    };
    if meta.index == 0
        || meta.index == u64::MAX
        || meta.term == 0
        || meta.term == u64::MAX
        || (permitted.is_empty() && meta.get_conf_state() != &expected)
        || snapshot.data.len() > MAX_CHECKPOINT_BYTES
        || snapshot.encoded_len() > SNAPSHOT_ENCODED_LIMIT - 1024
    {
        return Err(invalid("invalid peer snapshot identity, position or size"));
    }
    if !permitted.is_empty() {
        membership::validate_conf(meta.get_conf_state(), permitted)?;
    }
    Ok(())
}
enum SnapshotSource {
    Journal,
    /// A deferred snapshot written by a log trim: local, like a capture, but with no payload.
    Trim,
    LocalCapture(Arc<checkpoint_file::Blob>),
    Received(Arc<checkpoint_file::Blob>),
}
#[cfg(test)]
fn install(store: &PeerStorage, batch: &WalBatch) -> Result<(), RaftError> {
    install_from(
        store,
        batch,
        SnapshotSource::Journal,
        None,
        false,
        &mut Vec::new(),
    )
}
fn install_with_scratch(
    store: &PeerStorage,
    recovered: snapshot_stream::RecoveredBatch,
    validation: &mut Vec<u8>,
) -> Result<(), RaftError> {
    let snapshot_stream::RecoveredBatch { record, snapshot } = recovered;
    if snapshot.is_none() && record.snapshot.is_empty() && !record.entries.is_empty() {
        return install_recovered_entries(store, record);
    }
    let snapshot_wire_validated = snapshot.is_some();
    install_from(
        store,
        &record,
        SnapshotSource::Journal,
        snapshot,
        snapshot_wire_validated,
        validation,
    )
}
fn merge_entry_reusing_payload_storage(
    encoded: prost::bytes::Bytes,
    entry: &mut Entry,
) -> Result<(), RaftError> {
    entry.clear();
    entry.merge(encoded).map_err(storage_error)
}
#[derive(Clone, Copy)]
struct RecoveredEntryHeader {
    index: u64,
    term: u64,
}
fn install_recovered_entries(store: &PeerStorage, batch: WalBatch) -> Result<(), RaftError> {
    let compact = batch.version == COMPACT_COMMAND_RECORD_VERSION;
    let hs = if batch.hard_state.is_empty() {
        None
    } else {
        Some(HardState::decode(batch.hard_state.as_slice()).map_err(storage_error)?)
    };
    let previous = store.initial_state().map_err(storage_error)?.hard_state;
    let last = store.last_index().map_err(storage_error)?;
    let first = store.first_index().unwrap_or(u64::MAX);
    let mut headers = Vec::with_capacity(batch.entries.len());
    let mut cache_sizes = Vec::new();
    let mut decoded = Entry::default();
    for encoded in &batch.entries {
        merge_entry_reusing_payload_storage(encoded.clone(), &mut decoded)?;
        restore_wal_command_context(compact, decoded.entry_type, &mut decoded.context)?;
        if !witness_wire::valid_entry_role(
            &store.witness_identity,
            decoded.entry_type,
            &decoded.data,
            &decoded.context,
        ) {
            return Err(storage_error("invalid durable witness entry role"));
        }
        if !batch.durable_commands && commands::is_command(&decoded) {
            return Err(storage_error(
                "command entries require an extended journal record",
            ));
        }
        if decoded.entry_type != EntryType::EntryNormal as i32 {
            membership::decode_change_for(&decoded, &store.permitted, &store.witness_identity)
                .map_err(storage_error)?;
        }
        if decoded.index <= previous.commit {
            let saved = store
                .entries(
                    decoded.index,
                    decoded.index + 1,
                    None,
                    raft_core::GetEntriesContext::empty(false),
                )
                .map_err(storage_error)?;
            if saved.as_slice() != std::slice::from_ref(&decoded) {
                return Err(storage_error("peer WAL changes a committed entry"));
            }
        }
        headers.push(RecoveredEntryHeader {
            index: decoded.index,
            term: decoded.term,
        });
        if store.cache.enabled() {
            cache_sizes.push((decoded.index, log_cache::charge(&decoded)));
        }
    }
    if headers
        .windows(2)
        .any(|w| w[0].index.checked_add(1) != Some(w[1].index) || w[0].term > w[1].term)
        || headers
            .first()
            .is_some_and(|entry| entry.index < first || entry.index > last.saturating_add(1))
    {
        return Err(storage_error("peer WAL log positions are invalid"));
    }
    let next = hs.as_ref().unwrap_or(&previous);
    let next_last = headers.last().map_or(last, |entry| entry.index);
    if next.term < previous.term
        || next.commit < previous.commit
        || next.commit > next_last
        || (next.term == previous.term && previous.vote != 0 && next.vote != previous.vote)
        || (next.vote != 0
            && !if store.permitted.is_empty() {
                &batch.voters
            } else {
                &store.permitted
            }
            .contains(&next.vote))
        || headers
            .iter()
            .any(|entry| entry.term == 0 || entry.term > next.term)
    {
        return Err(storage_error("peer WAL hard state is invalid"));
    }

    let cached_first = if store.cache.enabled() {
        store.memory.first_index().map_err(storage_error)?
    } else {
        0
    };
    let mut core = store.wl();
    for encoded in batch.entries {
        merge_entry_reusing_payload_storage(encoded, &mut decoded)?;
        restore_wal_command_context(compact, decoded.entry_type, &mut decoded.context)?;
        if decoded.index >= cached_first {
            core.append(std::slice::from_ref(&decoded))
                .map_err(storage_error)?;
        }
    }
    if let Some(hs) = hs {
        core.set_hardstate(hs);
    }
    drop(core);
    store.cache.account(
        cache_sizes
            .into_iter()
            .filter(|(index, _)| *index >= cached_first),
    );
    Ok(())
}

fn restore_wal_command_context(
    compact: bool,
    entry_type: i32,
    context: &mut Vec<u8>,
) -> Result<(), RaftError> {
    if compact {
        if entry_type != EntryType::EntryNormal as i32 || !context.is_empty() {
            return Err(storage_error("invalid compact WAL command"));
        }
        context.extend_from_slice(commands::COMMAND_CONTEXT);
    }
    Ok(())
}
fn install_local(
    store: &PeerStorage,
    batch: &WalBatch,
    snapshot: Arc<Snapshot>,
    captured: Option<Arc<checkpoint_file::Blob>>,
    entries: &[Entry],
    hard_state: HardState,
) -> Result<(), RaftError> {
    install_decoded_with_scratch(
        store,
        batch,
        captured.map_or_else(
            || {
                if is_deferred_snapshot(&snapshot.data) {
                    SnapshotSource::Trim
                } else {
                    SnapshotSource::Journal
                }
            },
            SnapshotSource::LocalCapture,
        ),
        Some(snapshot),
        false,
        entries,
        Some(hard_state),
        &mut Vec::new(),
    )
}
fn install_received(
    store: &PeerStorage,
    batch: &WalBatch,
    snapshot: Arc<Snapshot>,
    payload: Option<Arc<checkpoint_file::Blob>>,
) -> Result<(), RaftError> {
    install_from(
        store,
        batch,
        payload.map_or(SnapshotSource::Journal, SnapshotSource::Received),
        Some(snapshot),
        false,
        &mut Vec::new(),
    )
}
fn install_from(
    store: &PeerStorage,
    batch: &WalBatch,
    source: SnapshotSource,
    snapshot: Option<Arc<Snapshot>>,
    snapshot_wire_validated: bool,
    validation: &mut Vec<u8>,
) -> Result<(), RaftError> {
    let entries = batch
        .entries
        .iter()
        .map(|b| Entry::decode(b.clone()).map_err(storage_error))
        .collect::<Result<Vec<_>, _>>()?;
    let hs = if batch.hard_state.is_empty() {
        None
    } else {
        Some(HardState::decode(batch.hard_state.as_slice()).map_err(storage_error)?)
    };
    install_decoded_with_scratch(
        store,
        batch,
        source,
        snapshot,
        snapshot_wire_validated,
        &entries,
        hs,
        validation,
    )
}

// Live Ready entries already have their decoded form. Journal recovery decodes
// first; both paths use the same state and membership validation below.
fn install_decoded(
    store: &PeerStorage,
    batch: &WalBatch,
    source: SnapshotSource,
    entries: &[Entry],
    hs: Option<HardState>,
) -> Result<(), RaftError> {
    install_decoded_with_scratch(
        store,
        batch,
        source,
        None,
        false,
        entries,
        hs,
        &mut Vec::new(),
    )
}
fn install_decoded_with_scratch(
    store: &PeerStorage,
    batch: &WalBatch,
    source: SnapshotSource,
    snapshot: Option<Arc<Snapshot>>,
    snapshot_wire_validated: bool,
    entries: &[Entry],
    hs: Option<HardState>,
    validation: &mut Vec<u8>,
) -> Result<(), RaftError> {
    // A validated incoming payload does not authorize local compaction rules.
    // It still must not replace state below the durable commit position.
    let local_capture = matches!(
        &source,
        SnapshotSource::LocalCapture(_) | SnapshotSource::Trim
    );
    let captured = match source {
        SnapshotSource::Journal | SnapshotSource::Trim => None,
        SnapshotSource::LocalCapture(payload) | SnapshotSource::Received(payload) => Some(payload),
    };
    if !batch.durable_commands && entries.iter().any(commands::is_command) {
        return Err(storage_error(
            "command entries require an extended journal record",
        ));
    }
    if store.witness_identity.is_some()
        && entries.iter().any(|entry| {
            !witness_wire::valid_entry_role(
                &store.witness_identity,
                entry.entry_type,
                &entry.data,
                &entry.context,
            )
        })
    {
        return Err(storage_error("invalid durable witness entry role"));
    }
    for entry in entries
        .iter()
        .filter(|e| e.entry_type != EntryType::EntryNormal as i32)
    {
        membership::decode_change_for(entry, &store.permitted, &store.witness_identity)
            .map_err(storage_error)?;
    }
    let previous = store.initial_state().map_err(storage_error)?.hard_state;
    // Local compaction may retain committed entries after the captured index.
    // Compare them before replacing the in-memory snapshot, which clears the log.
    if local_capture {
        for entry in entries.iter().filter(|e| e.index <= previous.commit) {
            let saved = store
                .entries(
                    entry.index,
                    entry.index + 1,
                    None,
                    raft_core::GetEntriesContext::empty(false),
                )
                .map_err(storage_error)?;
            if saved.as_slice() != std::slice::from_ref(entry) {
                return Err(storage_error("local checkpoint changes a committed entry"));
            }
        }
    }
    if snapshot.is_some() || !batch.snapshot.is_empty() {
        let snapshot = match snapshot {
            Some(snapshot) => snapshot,
            None => Arc::new(Snapshot::decode(batch.snapshot.as_ref()).map_err(storage_error)?),
        };
        let payload = if batch.version == 4 {
            if !snapshot.data.is_empty() {
                return Err(storage_error("file checkpoint contains inline data"));
            }
            Some(if let Some(payload) = captured {
                if !exact_encoding(&payload.manifest, &batch.payload_manifest, validation) {
                    return Err(storage_error("captured checkpoint manifest mismatch"));
                }
                payload
            } else {
                checkpoint_file::Blob::open(&store.payload_directory, &batch.payload_manifest)?
            })
        } else {
            None
        };
        validate_snapshot_for(&snapshot, &batch.voters, &store.permitted)?;
        membership_roles::decode(
            &batch.promotion_policy,
            snapshot.get_metadata().get_conf_state(),
            &store.permitted,
            &store.witness_identity,
        )?;
        let meta = snapshot.get_metadata();
        let next = hs
            .as_ref()
            .ok_or_else(|| storage_error("snapshot needs hard state"))?;
        if (!snapshot_wire_validated
            && !exact_snapshot_encoding(&snapshot, &batch.snapshot, validation))
            || (!local_capture && meta.index < previous.commit)
            || meta.index > next.commit
            || meta.term > next.term
            || next.term < previous.term
            || (next.term == previous.term && previous.vote != 0 && next.vote != previous.vote)
        {
            return Err(storage_error("peer snapshot conflicts with durable state"));
        }
        // The core storage keeps only metadata; the application payload stays
        // in the retained checkpoint used by restoration and snapshot serving.
        // The core storage refuses a snapshot that is not newer than the one it holds, so a real
        // checkpoint taking the place of a deferred one at the same index starts it afresh, as a
        // cache-enabled peer does for every checkpoint.
        let replaces_marker = store
            .checkpoint
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|old| {
                is_deferred_snapshot(&old.data)
                    && !is_deferred_snapshot(&snapshot.data)
                    && old.get_metadata().index == snapshot.get_metadata().index
            });
        if store.cache.enabled() || replaces_marker {
            *store.wl() = Default::default();
        }
        store
            .wl()
            .apply_snapshot(Snapshot {
                metadata: snapshot.metadata.clone(),
                ..Default::default()
            })
            .map_err(storage_error)?;
        store.cache.reset();
        *store.checkpoint.lock().unwrap() = Some(snapshot);
        *store.checkpoint_promotions.lock().unwrap() = batch.promotion_policy.clone();
        let mut current = store.payload.lock().unwrap();
        if let Some(old) = current.as_ref() {
            if payload
                .as_ref()
                .is_none_or(|new| new.manifest.name != old.manifest.name)
            {
                old.retire();
            }
        }
        *current = payload;
    }

    let last = store.last_index().map_err(storage_error)?;
    if entries
        .windows(2)
        .any(|w| w[0].index.checked_add(1) != Some(w[1].index) || w[0].term > w[1].term)
        || entries.first().is_some_and(|e| {
            e.index < store.first_index().unwrap_or(u64::MAX) || e.index > last.saturating_add(1)
        })
    {
        return Err(storage_error("peer WAL log positions are invalid"));
    }
    for entry in entries
        .iter()
        .filter(|e| !local_capture && e.index <= previous.commit)
    {
        let saved = store
            .entries(
                entry.index,
                entry.index + 1,
                None,
                raft_core::GetEntriesContext::empty(false),
            )
            .map_err(storage_error)?;
        if saved.as_slice() != std::slice::from_ref(entry) {
            return Err(storage_error("peer WAL changes a committed entry"));
        }
    }
    let next = hs.as_ref().unwrap_or(&previous);
    let next_last = entries.last().map_or(last, |e| e.index);
    if next.term < previous.term
        || next.commit < previous.commit
        || next.commit > next_last
        || (next.term == previous.term && previous.vote != 0 && next.vote != previous.vote)
        || (next.vote != 0
            && !if store.permitted.is_empty() {
                &batch.voters
            } else {
                &store.permitted
            }
            .contains(&next.vote))
        || entries.iter().any(|e| e.term == 0 || e.term > next.term)
    {
        return Err(storage_error("peer WAL hard state is invalid"));
    }
    let cached_first = if store.cache.enabled() {
        store.memory.first_index().map_err(storage_error)?
    } else {
        0
    };
    let entries = entries
        .iter()
        .position(|entry| entry.index >= cached_first)
        .map_or(&[][..], |start| &entries[start..]);
    let mut core = store.wl();
    core.append(entries).map_err(storage_error)?;
    if let Some(hs) = hs {
        core.set_hardstate(hs);
    }
    drop(core);
    store.cache.account(
        entries
            .iter()
            .map(|entry| (entry.index, log_cache::charge(entry))),
    );
    Ok(())
}
/// One past the last nonzero byte in `[from, to)` of the file, or `from` when all of it is zero.
fn zero_scan(file: &mut JournalFile, from: u64, to: u64) -> Result<u64, RaftError> {
    file.seek(SeekFrom::Start(from)).map_err(storage_error)?;
    let mut buffer = vec![0u8; 1 << 20];
    let mut at = from;
    let mut last = from;
    while at < to {
        let want = ((to - at) as usize).min(buffer.len());
        file.read_exact(&mut buffer[..want])
            .map_err(storage_error)?;
        if let Some(position) = buffer[..want].iter().rposition(|byte| *byte != 0) {
            last = at + position as u64 + 1;
        }
        at += want as u64;
    }
    Ok(last)
}
/// Write zeros over `[from, to)`, extending the file if it ends earlier, and make them durable
/// before anything relies on them. The file cursor does not move.
fn zero_range(file: &mut JournalFile, from: u64, to: u64) -> Result<(), RaftError> {
    #[cfg(unix)]
    {
        static ZERO_BUFFER: std::sync::OnceLock<Box<[u8]>> = std::sync::OnceLock::new();
        let zeros = ZERO_BUFFER.get_or_init(|| vec![0; 1 << 20].into_boxed_slice());
        let position = file.stream_position().map_err(storage_error)?;
        file.seek(SeekFrom::Start(from)).map_err(storage_error)?;
        let mut at = from;
        while at < to {
            let want = ((to - at) as usize).min(zeros.len());
            file.write_all(&zeros[..want]).map_err(storage_error)?;
            at += want as u64;
        }
        file.seek(SeekFrom::Start(position))
            .map_err(storage_error)?;
        file.sync_data().map_err(storage_error)
    }
    #[cfg(not(unix))]
    {
        let _ = (file, from, to);
        Err(storage_error(
            "zero-filled WAL preallocation needs a unix file",
        ))
    }
}
struct Journal {
    segment_bytes: Option<u64>,
    recycle_base: u64,
    compact_configuration_digest: Option<u64>,
    ready_record_buffer: Vec<u8>,
    ready_batch: WalBatch,
    #[cfg(target_os = "linux")]
    shared_durability: Option<Arc<SharedWalDurability>>,
    witness_identity: Option<Arc<witness_identity::Identity>>,
    /// Durability barriers this journal has issued, and records it has written.
    ///
    /// A durable append costs about one block whatever the record holds, so what one append costs
    /// is decided by how many entries share a barrier -- not by the size of the record. Batching
    /// is therefore the first lever and the envelope only the second: `append_ready` writes a
    /// prefix hard state, a record per span of entries and a final hard state, then issues ONE
    /// barrier for all of them. These two counters are what let a test assert that, so a change
    /// that quietly returns to a barrier per entry fails instead of merely getting slower.
    barriers: u64,
    records: u64,
    /// The highest flushed index any record in this WAL reports; see `set_flushed_index`.
    flushed_index: u64,
    flushed_membership: Vec<u8>,
    /// End of the disk space reserved ahead of the log, and the chunk to reserve at a time; zero
    /// chunk means no preallocation. See `PeerTuning::wal_preallocate_bytes`.
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    reserved: u64,
    #[cfg_attr(not(target_os = "linux"), allow(dead_code))]
    reserve_chunk: u64,
    permitted: Vec<u64>,
    file: JournalFile,
    #[cfg(target_os = "linux")]
    file_device: u64,
    _lock: Arc<File>,
    /// The LOGICAL length of the log: where the next record goes. In a zero-tail journal the
    /// file is longer than this, and nothing keyed to the log's size may use the file's length.
    length: u64,
    /// True when the file is a zero-tail journal (`MAGIC_ZERO_TAIL` frames).
    chain: bool,
    /// Zero-fill chunk for a zero-tail journal; zero fills nothing ahead.
    zero_chunk: u64,
    /// How far the file has been filled with zeros or written, in a zero-tail journal.
    physical: u64,
}

struct StagedReadyAppend {
    record: WalBatch,
    durable_commit: Option<u64>,
}

#[derive(Clone, Copy)]
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
enum ReadyBarrier<'a> {
    Deferred {
        #[cfg(target_os = "linux")]
        coordinator: &'a SharedWalDurability,
        signal: &'a Cell<Option<ReadyBarrierResume>>,
    },
    #[cfg(target_os = "linux")]
    Single(&'a SharedWalDurability),
}

enum ReadyBarrierResume {
    GroupSynced(Result<(), RaftError>),
    SyncFile,
}

impl Journal {
    fn sync_append(&mut self) -> Result<(), RaftError> {
        self.barriers = self.barriers.saturating_add(1);
        #[cfg(target_os = "linux")]
        if let Some(shared) = &self.shared_durability {
            let result = match self.file.single_file() {
                Some(file) => shared.sync(file),
                None => shared.sync_filesystem(),
            };
            if result.is_ok() {
                self.file.mark_synced();
            }
            return result;
        }
        self.file.sync_all().map_err(storage_error)
    }

    #[cfg(test)]
    fn open(
        options: &PeerOptions,
        store: &PeerStorage,
        zero_chunk: u64,
    ) -> Result<Self, RaftError> {
        Self::open_with_mode(options, store, zero_chunk, PeerOpenMode::OpenOrCreate, None)
    }
    fn open_with_mode(
        options: &PeerOptions,
        store: &PeerStorage,
        zero_chunk: u64,
        mode: PeerOpenMode,
        segment_bytes: Option<u64>,
    ) -> Result<Self, RaftError> {
        let path = &options.wal_path;
        mode.check_path(path)?;
        let create_new = matches!(mode, PeerOpenMode::CreateNew { .. });
        let lock_path = path.with_extension("runtime.lock");
        let lock_existed = lock_path.exists();
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(!create_new)
            .create_new(create_new)
            .truncate(false)
            .open(&lock_path)
            .map_err(storage_error)?;
        fs2::FileExt::try_lock_exclusive(&lock).map_err(storage_error)?;
        mode.check_path(path)?;
        let existed = path.exists();
        if lock_existed && !existed {
            return Err(storage_error("peer WAL is missing beside its runtime lock"));
        }
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(mode == PeerOpenMode::OpenOrCreate)
            .create_new(create_new)
            .truncate(false)
            .open(path)
            .map_err(storage_error)?;
        fs2::FileExt::try_lock_exclusive(&file).map_err(storage_error)?;
        let metadata = file.metadata().map_err(storage_error)?;
        if existed && metadata.len() == 0 {
            return Err(storage_error("existing peer WAL is empty"));
        }
        let mut file = JournalFile::open(file, path, segment_bytes, true).map_err(storage_error)?;
        *store.journal_reader.lock().unwrap() = file.reader_source();
        let segment_bytes = segment_bytes.or(file.segment_bytes());
        let length = file.len().map_err(storage_error)?;
        if existed && length == 0 {
            return Err(storage_error("existing peer WAL is empty"));
        }
        // A new file takes the layout the host asked for; an existing one keeps the layout its own
        // first frame names, whatever the setting is now.
        let mut chain = zero_chunk != 0 && !existed;
        if existed && length >= 4 {
            let mut first = [0u8; 4];
            file.read_exact(&mut first).map_err(storage_error)?;
            file.seek(SeekFrom::Start(0)).map_err(storage_error)?;
            chain = &first == MAGIC_ZERO_TAIL;
        }
        // The file of a zero-tail journal is longer than its log, by at most one fill chunk.
        if length
            > if chain {
                file.limit().saturating_mul(2)
            } else {
                file.limit()
            }
        {
            return Err(storage_error("peer WAL exceeds size limit"));
        }
        let expected_magic = if chain { MAGIC_ZERO_TAIL } else { MAGIC };
        let tail_bytes = u64::from(chain);
        let mut offset = 0;
        let mut assembly = snapshot_stream::WalAssembly::new(length);
        let mut bytes = prost::bytes::BytesMut::new();
        let mut validation = Vec::new();
        let mut flushed_index = 0u64;
        let mut flushed_membership = Vec::new();
        let mut identity_seen = false;
        let configuration = WalConfiguration::new(&options.voters, &store.permitted);
        while offset < length {
            let remaining = length - offset;
            let mut header = [0; 24];
            let read = remaining.min(header.len() as u64) as usize;
            file.read_exact(&mut header[..read])
                .map_err(storage_error)?;
            let short = !chain && read >= 16 && &header[..4] == SHORT_COMMIT_WATERMARK_MAGIC;
            if read < header.len() && !short {
                if offset == 0 {
                    return Err(storage_error("incomplete initial peer WAL record"));
                }
                let tail = &header[..read];
                let prefix = tail.len().min(4);
                let zeros = chain && tail.iter().all(|byte| *byte == 0);
                let compact_prefix = tail.len().min(COMMIT_WATERMARK_MAGIC.len());
                let compact = !chain
                    && (tail[..compact_prefix] == COMMIT_WATERMARK_MAGIC[..compact_prefix]
                        || tail[..prefix] == SHORT_COMMIT_WATERMARK_MAGIC[..prefix]);
                if !zeros && !compact && tail[..prefix] != expected_magic[..prefix] {
                    return Err(storage_error("damaged peer WAL tail"));
                }
                break;
            }
            if !chain && (short || header[..4] == COMMIT_WATERMARK_MAGIC[..4]) {
                assembly.finish()?;
                let size = if short { 16 } else { 24 };
                let commit = decode_commit_watermark(
                    &header[..size],
                    options.group_id,
                    options.node_id,
                    offset,
                )?;
                let mut hard_state = store.initial_state().map_err(storage_error)?.hard_state;
                if commit <= hard_state.commit
                    || commit > store.last_index().map_err(storage_error)?
                {
                    return Err(storage_error("peer WAL commit watermark out of bounds"));
                }
                hard_state.commit = commit;
                store.wl().set_hardstate(hard_state);
                offset += size as u64;
                if read > size {
                    file.seek(SeekFrom::Start(offset)).map_err(storage_error)?;
                }
                store.refresh_cache(options, offset, false)?;
                continue;
            }
            if chain && header == [0u8; 24] {
                // The end of the log. Zeros are all that may follow it: a nonzero byte further on
                // is a record the log cannot reach, which is damage, not an unwritten tail.
                if offset == 0 {
                    return Err(storage_error("incomplete initial peer WAL record"));
                }
                if zero_scan(&mut file, offset + 24, length)? != offset + 24 {
                    return Err(storage_error("peer WAL has data beyond its end"));
                }
                break;
            }
            if &header[..4] != expected_magic
                || digest(&header[..8]) != u64::from_be_bytes(header[8..16].try_into().unwrap())
            {
                // A header cut short has only zeros after it. A header damaged after its record
                // was acknowledged has that record's payload and terminator after it.
                if chain && offset != 0 && zero_scan(&mut file, offset + 24, length)? == offset + 24
                {
                    break;
                }
                return Err(storage_error("peer WAL header checksum mismatch"));
            }
            let size = u32::from_be_bytes(header[4..8].try_into().unwrap()) as usize;
            if size == 0 || size > LIMIT {
                return Err(storage_error("peer WAL record exceeds size limit"));
            }
            if remaining - 24 < size as u64 + tail_bytes {
                if offset == 0 {
                    return Err(storage_error("incomplete initial peer WAL payload"));
                }
                break;
            }
            bytes.resize(size, 0);
            file.read_exact(&mut bytes).map_err(storage_error)?;
            let mut terminator = FRAME_END;
            if chain {
                let mut last = [0u8; 1];
                file.read_exact(&mut last).map_err(storage_error)?;
                terminator = last[0];
            }
            if wal_record_checksum(&bytes, &configuration)
                != u64::from_be_bytes(header[16..24].try_into().unwrap())
            {
                // Cut short: the last byte of the frame was never written, and nothing was
                // written after it. A frame whose last byte is present, or that has anything
                // after it, was written in full and then damaged.
                let end = offset + 24 + size as u64 + 1;
                if chain
                    && offset != 0
                    && terminator == 0
                    && zero_scan(&mut file, end, length)? == end
                {
                    break;
                }
                return Err(storage_error("peer WAL payload checksum mismatch"));
            }
            if chain && terminator != 0 && terminator != FRAME_END {
                return Err(storage_error("peer WAL frame terminator damaged"));
            }
            let wire = bytes.freeze();
            let mut record = WalBatch::decode(wire.clone()).map_err(storage_error)?;
            if !witness_identity::matches(&store.witness_identity, &record.witness_identity)
                || (offset == 0
                    && record.witness_identity.is_empty()
                    && store
                        .witness_identity
                        .as_ref()
                        .is_some_and(|identity| !identity.can_adopt_full_history()))
            {
                return Err(storage_error("peer WAL witness identity mismatch"));
            }
            identity_seen |= !record.witness_identity.is_empty();
            if !matches!(
                (record.version, record.snapshot.is_empty()),
                (1 | COMPACT_COMMAND_RECORD_VERSION, true) | (2, false) | (3, false) | (4, false)
            ) || (record.version == 4) == record.payload_manifest.is_empty()
                || (record.snapshot.is_empty() && !record.promotion_policy.is_empty())
                || record.group != options.group_id
                || record.node != options.node_id
                || !record.matches_configuration(&configuration, offset)
                || !exact_batch_encoding(&record, &wire, &mut validation)
            {
                return Err(storage_error("peer WAL identity or encoding mismatch"));
            }
            if record.version == COMPACT_COMMAND_RECORD_VERSION && store.permitted.is_empty() {
                record.voters.clone_from(&options.voters);
            }
            flushed_membership::validate_record_for(
                &record,
                &store.permitted,
                &store.witness_identity,
            )?;
            if record.flushed_index != 0 {
                if record.flushed_index < flushed_index
                    || (record.flushed_index == flushed_index
                        && record.flushed_membership != flushed_membership)
                {
                    return Err(storage_error("inconsistent flushed application floor"));
                }
                flushed_index = record.flushed_index;
                flushed_membership.clone_from(&record.flushed_membership);
            }
            if record.version == 2 {
                drop(wire);
                if let Some(record) = assembly.accept(record, offset, &mut validation)? {
                    install_with_scratch(store, record, &mut validation)?;
                }
                bytes = Default::default();
            } else {
                if let Some(record) = assembly.accept(record, offset, &mut validation)? {
                    install_with_scratch(store, record, &mut validation)?;
                }
                // A future retained field may keep the wire alive; allocate on the
                // next record in that case instead of making recovery depend on reuse.
                bytes = wire.try_into_mut().unwrap_or_default();
            }
            offset += 24 + size as u64 + tail_bytes;
            store.refresh_cache(options, offset, false)?;
        }
        assembly.finish()?;
        mode.check_checkpoint(store)?;
        checkpoint_file::cleanup(
            &store.payload_directory,
            store
                .payload
                .lock()
                .unwrap()
                .as_ref()
                .map(|b| b.manifest.name.as_str()),
        )?;
        if chain {
            // Whatever a cut-short write left past the log is zeroed, so the next record is
            // not followed by the rest of the one that was lost.
            let residue = zero_scan(&mut file, offset, length)?;
            if residue > offset {
                zero_range(&mut file, offset, residue)?;
            }
            file.seek(SeekFrom::Start(offset)).map_err(storage_error)?;
        } else {
            if offset != length {
                file.set_len(offset).map_err(storage_error)?;
            }
            file.seek(SeekFrom::End(0)).map_err(storage_error)?;
        }
        file.sync_all().map_err(storage_error)?;
        #[cfg(unix)]
        File::open(
            path.parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )
        .and_then(|f| f.sync_all())
        .map_err(storage_error)?;
        let mut journal = Self {
            segment_bytes,
            recycle_base: 0,
            compact_configuration_digest: None,
            ready_record_buffer: Vec::new(),
            ready_batch: WalBatch::default(),
            #[cfg(target_os = "linux")]
            shared_durability: None,
            witness_identity: store.witness_identity.clone(),
            permitted: store.permitted.clone(),
            file,
            #[cfg(target_os = "linux")]
            file_device: metadata.dev(),
            _lock: Arc::new(lock),
            length: offset,
            barriers: 0,
            records: 0,
            flushed_index,
            flushed_membership,
            reserved: 0,
            reserve_chunk: 0,
            chain,
            zero_chunk,
            physical: length,
        };
        // Fill the first chunk now, while the peer is not serving, so no request waits on it.
        journal.prefill()?;
        if offset == 0 || (!identity_seen && journal.witness_identity.is_some()) {
            let initial = mode.initial_record(options, store)?;
            if !initial.snapshot.is_empty() {
                install_from(
                    store,
                    &initial,
                    SnapshotSource::Journal,
                    None,
                    false,
                    &mut Vec::new(),
                )?;
            }
            journal.append(&initial)?;
        }
        store.refresh_cache(options, journal.length, false)?;
        journal
            .file
            .cleanup(&options.wal_path)
            .map_err(storage_error)?;
        Ok(journal)
    }
    fn rewrite(
        &mut self,
        options: &PeerOptions,
        snapshot: &Snapshot,
        snapshot_wire: prost::bytes::Bytes,
        hs: &HardState,
        entries: &[Entry],
        payload: Option<&checkpoint_file::Blob>,
        promotion_policy: &[u8],
    ) -> Result<(), RaftError> {
        membership_roles::decode(
            promotion_policy,
            snapshot.get_metadata().get_conf_state(),
            &self.permitted,
            &self.witness_identity,
        )?;
        let temporary = options.wal_path.with_extension("checkpoint.tmp");
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&temporary)
            .map_err(storage_error)?;
        fs2::FileExt::try_lock_exclusive(&file).map_err(storage_error)?;
        file.set_len(0).map_err(storage_error)?;
        let file = JournalFile::open(file, &options.wal_path, self.segment_bytes, true)
            .map_err(storage_error)?;
        let mut replacement = Journal {
            segment_bytes: self.segment_bytes,
            recycle_base: 0,
            compact_configuration_digest: self.compact_configuration_digest,
            ready_record_buffer: Vec::new(),
            ready_batch: WalBatch::default(),
            #[cfg(target_os = "linux")]
            shared_durability: self.shared_durability.clone(),
            witness_identity: self.witness_identity.clone(),
            permitted: self.permitted.clone(),
            #[cfg(target_os = "linux")]
            file_device: file.metadata().map_err(storage_error)?.dev(),
            file,
            length: 0,
            _lock: Arc::clone(&self._lock),
            barriers: 0,
            records: 0,
            flushed_index: self.flushed_index,
            flushed_membership: self.flushed_membership.clone(),
            reserved: 0,
            reserve_chunk: self.reserve_chunk,
            chain: self.zero_chunk != 0,
            zero_chunk: self.zero_chunk,
            physical: 0,
        };
        #[cfg(target_os = "linux")]
        if let Some(shared) = &replacement.shared_durability {
            shared.check_device(replacement.file_device)?;
        }
        let mut record_buffer = Vec::new();
        let mut floor_state = hs.clone();
        floor_state.commit = snapshot.get_metadata().index;
        let mut first = batch(options, Some(&floor_state), &[]);
        first.witness_identity = witness_identity::bytes(&self.witness_identity).to_vec();
        first.version = 2;
        first.snapshot = snapshot_wire;
        first.promotion_policy = promotion_policy.to_vec();
        if let Some(payload) = payload {
            if !snapshot.data.is_empty() {
                return Err(invalid("file checkpoint must not contain inline data"));
            }
            // Retain before publication: an error after rename must never delete a live payload.
            // Orphans before publication are removed while holding the runtime lock on reopen.
            payload.retain();
            #[cfg(test)]
            checkpoint_crash_point("after_payload_sync");
            first.version = 4;
            first.payload_manifest = payload.manifest.encode_to_vec();
            replacement.write_snapshot_record_into(&first, &mut record_buffer)?;
        } else if snapshot.data.len() <= INLINE_CHECKPOINT_BYTES {
            replacement.write_snapshot_record_into(&first, &mut record_buffer)?;
        } else {
            let encoded = std::mem::take(&mut first.snapshot);
            first.version = 3;
            first.snapshot_total = encoded.len() as u64;
            first.snapshot_digest = digest(&encoded);
            for (number, start) in (0..encoded.len())
                .step_by(SNAPSHOT_FRAGMENT_BYTES)
                .enumerate()
            {
                let end = (start + SNAPSHOT_FRAGMENT_BYTES).min(encoded.len());
                first.snapshot_offset = start as u64;
                first.snapshot = encoded.slice(start..end);
                if number != 0 {
                    first.hard_state.clear();
                }
                replacement.write_snapshot_record_into(&first, &mut record_buffer)?;
                #[cfg(test)]
                checkpoint_crash_point("during_write");
            }
        }
        // Bound rewrite staging while amortizing frame headers and write calls.
        // A single larger entry keeps the existing per-record size limit.
        let mut suffix = batch(options, None, &[]);
        suffix.permitted.clone_from(&self.permitted);
        suffix.durable_commands = entries.iter().any(commands::is_command);
        let overhead = suffix.encoded_len();
        let mut size = overhead;
        let mut start = 0;
        for (index, entry) in entries.iter().enumerate() {
            let length = entry.encoded_len();
            let field = 1 + prost::encoding::encoded_len_varint(length as u64) + length;
            if overhead.saturating_add(field) > LIMIT {
                return Err(storage_error("peer WAL entry exceeds record bound"));
            }
            if index > start && (index - start == 1024 || size.saturating_add(field) > 1024 * 1024)
            {
                replacement.write_decoded_entry_record_into(
                    &suffix,
                    &entries[start..index],
                    &mut record_buffer,
                )?;
                start = index;
                size = overhead;
            }
            size += field;
        }
        if start < entries.len() {
            replacement.write_decoded_entry_record_into(
                &suffix,
                &entries[start..],
                &mut record_buffer,
            )?;
        }
        if hs != &floor_state {
            replacement.write_record_into(&batch(options, Some(hs), &[]), &mut record_buffer)?;
        }
        // No replacement record is observable until publication. Flush the
        // complete image and retained suffix once, before replacing the live WAL.
        // A floor the host reported must survive the replacement: it is what lets a restart skip
        // entries the application already holds, and the old file is about to disappear.
        if self.flushed_index != 0 {
            let mut floor = batch(options, None, &[]);
            floor.flushed_index = self.flushed_index;
            floor
                .flushed_membership
                .clone_from(&self.flushed_membership);
            replacement.write_record_into(&floor, &mut record_buffer)?;
        }
        #[cfg(test)]
        checkpoint_crash_point("before_sync");
        replacement.file.sync_all().map_err(storage_error)?;
        #[cfg(test)]
        checkpoint_crash_point("before_publish");
        // The replacement inode is synced and locked before it becomes the WAL.
        // The stable runtime lock excludes openers across the inode replacement.
        std::fs::rename(&temporary, &options.wal_path).map_err(storage_error)?;
        replacement.recycle_base = replacement.length;
        // The replacement was synced above, which is one more barrier, and the count is of the
        // peer's lifetime, so it carries over instead of restarting with the new file.
        let barriers = self.barriers.saturating_add(1);
        let retirement = self.file.retirement();
        *self = replacement;
        self.barriers = barriers;
        #[cfg(test)]
        checkpoint_crash_point("after_publish");
        #[cfg(unix)]
        File::open(
            options
                .wal_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new(".")),
        )
        .and_then(|directory| directory.sync_all())
        .map_err(storage_error)?;
        if let Some(retirement) = retirement {
            retirement.retire();
        }
        Ok(())
    }
    // A Ready can accumulate many independently bounded append packets. Its
    // entries need not fit one WAL record. Persist the new term/vote first,
    // entries in order, and the commit watermark last. The caller must sync
    // before installing this Ready or exposing any acknowledgment.
    // Every complete prefix reopens.
    fn stage_decoded_ready(
        &mut self,
        record: &mut WalBatch,
        entries: &[Entry],
        previous: &HardState,
    ) -> Result<(), RaftError> {
        record.durable_commands = entries.iter().any(commands::is_command);
        if entries.is_empty() {
            return self.write_record(record);
        }
        if !record.entries.is_empty()
            || record.version != 1
            || !record.snapshot.is_empty()
            || !record.payload_manifest.is_empty()
        {
            return Err(storage_error("decoded append record shape is invalid"));
        }
        record.permitted.clone_from(&self.permitted);
        let complete_size = entries
            .iter()
            .try_fold(record.encoded_len(), |size, entry| {
                let length = entry.encoded_len();
                size.checked_add(1 + prost::encoding::encoded_len_varint(length as u64) + length)
            });
        let Some(complete_size) = complete_size else {
            return Err(storage_error("peer WAL record exceeds size bound"));
        };
        if complete_size <= LIMIT {
            let mut buffer = std::mem::take(&mut self.ready_record_buffer);
            let result = self.write_decoded_entry_record_into(record, entries, &mut buffer);
            // A large Ready should not pin its metadata capacity on every peer.
            if buffer.capacity() <= 64 * 1024 {
                self.ready_record_buffer = buffer;
            }
            return result;
        }

        let envelope = WalBatch {
            version: 1,
            group: record.group,
            node: record.node,
            voters: record.voters.clone(),
            permitted: self.permitted.clone(),
            durable_commands: record.durable_commands,
            witness_identity: record.witness_identity.clone(),
            ..Default::default()
        };
        let overhead = envelope.encoded_len();
        let mut spans = Vec::new();
        let mut start = 0;
        let mut size = overhead;
        for (index, entry) in entries.iter().enumerate() {
            let length = entry.encoded_len();
            let field = 1 + prost::encoding::encoded_len_varint(length as u64) + length;
            if overhead.saturating_add(field) > LIMIT {
                return Err(storage_error("peer WAL entry exceeds record bound"));
            }
            if size + field > LIMIT {
                spans.push((start, index, size));
                start = index;
                size = overhead;
            }
            size += field;
        }
        spans.push((start, entries.len(), size));
        let mut prefix = envelope.clone();
        if !record.hard_state.is_empty() {
            let mut floor =
                HardState::decode(record.hard_state.as_slice()).map_err(storage_error)?;
            floor.commit = previous.commit;
            prefix.hard_state = floor.encode_to_vec();
        }
        let mut final_state = envelope.clone();
        if record.hard_state != prefix.hard_state {
            final_state.hard_state.clone_from(&record.hard_state);
        }
        let overhead = self.overhead();
        let mut bytes = spans
            .iter()
            .map(|(_, _, size)| overhead + *size as u64)
            .sum::<u64>();
        for state in [&prefix, &final_state] {
            if !state.hard_state.is_empty() {
                if state.encoded_len() > LIMIT {
                    return Err(storage_error("peer WAL hard state exceeds record bound"));
                }
                bytes = bytes.saturating_add(overhead + state.encoded_len() as u64);
            }
        }
        if self.length.saturating_add(bytes) > self.file.limit() {
            return Err(storage_error(
                "peer WAL capacity reached; checkpoint support is required",
            ));
        }
        if self.file.segment_bytes().is_none() {
            self.reserve(bytes)?;
        }
        if !prefix.hard_state.is_empty() {
            self.write_record(&prefix)?;
        }
        let mut metadata = Vec::new();
        for (start, end, _) in spans {
            self.write_decoded_entry_record_into(&envelope, &entries[start..end], &mut metadata)?;
        }
        if !final_state.hard_state.is_empty() {
            self.write_record(&final_state)?;
        }
        Ok(())
    }
    #[cfg(test)]
    fn append_ready(
        &mut self,
        record: &mut WalBatch,
        previous: &HardState,
    ) -> Result<(), RaftError> {
        // Updating routing metadata must not duplicate the encoded entry payloads.
        if record.permitted != self.permitted {
            record.permitted.clone_from(&self.permitted);
        }
        if record.encoded_len() <= LIMIT {
            return self.append(record);
        }
        if record.version != 1 || !record.snapshot.is_empty() || !record.payload_manifest.is_empty()
        {
            return Err(storage_error(
                "oversized peer record is not an append batch",
            ));
        }
        let mut envelope = WalBatch {
            version: 1,
            group: record.group,
            node: record.node,
            voters: record.voters.clone(),
            permitted: self.permitted.clone(),
            durable_commands: record.durable_commands,
            witness_identity: record.witness_identity.clone(),
            ..Default::default()
        };
        let overhead = envelope.encoded_len();
        let mut spans = Vec::new();
        let mut start = 0;
        let mut size = overhead;
        for (index, entry) in record.entries.iter().enumerate() {
            let field = 1 + prost::encoding::encoded_len_varint(entry.len() as u64) + entry.len();
            if overhead.saturating_add(field) > LIMIT {
                return Err(storage_error("peer WAL entry exceeds record bound"));
            }
            if size + field > LIMIT {
                spans.push((start, index, size));
                start = index;
                size = overhead;
            }
            size += field;
        }
        if start < record.entries.len() {
            spans.push((start, record.entries.len(), size));
        }
        let mut prefix = envelope.clone();
        if !record.hard_state.is_empty() {
            let mut floor =
                HardState::decode(record.hard_state.as_slice()).map_err(storage_error)?;
            floor.commit = previous.commit;
            prefix.hard_state = floor.encode_to_vec();
        }
        let mut final_state = envelope.clone();
        if record.hard_state != prefix.hard_state {
            final_state.hard_state = record.hard_state.clone();
        }
        let overhead = self.overhead();
        let mut bytes = spans
            .iter()
            .map(|(_, _, size)| overhead + *size as u64)
            .sum::<u64>();
        for state in [&prefix, &final_state] {
            if !state.hard_state.is_empty() {
                if state.encoded_len() > LIMIT {
                    return Err(storage_error("peer WAL hard state exceeds record bound"));
                }
                bytes = bytes.saturating_add(overhead + state.encoded_len() as u64);
            }
        }
        // Refuse a bound violation before writing even a valid prefix.
        if self.length.saturating_add(bytes) > self.file.limit() {
            return Err(storage_error(
                "peer WAL capacity reached; checkpoint support is required",
            ));
        }
        if self.file.segment_bytes().is_none() {
            self.reserve(bytes)?;
        }
        if !prefix.hard_state.is_empty() {
            self.write_record(&prefix)?;
        }
        for (start, end, _) in spans {
            let entries = &mut record.entries[start..end];
            envelope
                .entries
                .extend(entries.iter_mut().map(std::mem::take));
            let result = self.write_record(&envelope);
            // Installation still needs the complete batch, including on write failure.
            for (entry, encoded) in entries.iter_mut().zip(envelope.entries.drain(..)) {
                *entry = encoded;
            }
            result?;
        }
        if !final_state.hard_state.is_empty() {
            self.write_record(&final_state)?;
        }
        self.sync_append()
    }
    fn magic(&self) -> &'static [u8; 4] {
        if self.chain {
            MAGIC_ZERO_TAIL
        } else {
            MAGIC
        }
    }
    /// Bytes a frame adds around its payload.
    fn overhead(&self) -> u64 {
        24 + u64::from(self.chain)
    }
    fn frame(&self, size: usize) -> u64 {
        self.overhead() + size as u64
    }
    /// Zero-fill one chunk ahead of the log if the file does not already hold that much, so the
    /// fill is paid when the journal opens and not by a write. A later refill, once a chunk of log
    /// has been written, is still paid by the write that needs it.
    fn prefill(&mut self) -> Result<(), RaftError> {
        if self.chain && self.zero_chunk != 0 {
            let target = self
                .length
                .saturating_add(self.zero_chunk)
                .min(self.file.allocation_limit());
            if target > self.physical {
                zero_range(&mut self.file, self.physical, target)?;
                self.physical = target;
            }
        }
        Ok(())
    }
    /// Make room for `extra` more bytes of log. A zero-tail journal fills the file with zeros ahead
    /// of the log, so appends overwrite space that already exists and no append changes the
    /// file length; the original layout reserves disk blocks without changing the length. Called
    /// with the bytes about to be written.
    fn reserve(&mut self, extra: u64) -> Result<(), RaftError> {
        if self
            .file
            .start_record(self.length, extra)
            .map_err(storage_error)?
        {
            self.physical = self.length;
            self.reserved = self.length;
        }
        if self.chain {
            self.physical = self.physical.max(self.length);
            let end = self.length.saturating_add(extra);
            if self.zero_chunk != 0 && end > self.physical {
                let target = self
                    .physical
                    .saturating_add(end.saturating_sub(self.physical).max(self.zero_chunk))
                    .min(self.file.allocation_limit());
                zero_range(&mut self.file, self.physical, target)?;
                self.physical = target;
            }
            return Ok(());
        }
        self.reserve_blocks(extra);
        Ok(())
    }
    /// Reserve disk blocks ahead of the end of the log, without changing the file length, so the
    /// next appends write into space that is already allocated. Best effort: a filesystem that
    /// cannot reserve space only loses the benefit. Called with the bytes about to be written.
    fn reserve_blocks(&mut self, extra: u64) {
        #[cfg(target_os = "linux")]
        if self.reserve_chunk != 0 {
            let end = self.length.saturating_add(extra);
            if end > self.reserved {
                let start = self.reserved.max(self.length);
                let size = end.saturating_sub(start).max(self.reserve_chunk);
                // Even a refusal is remembered, so an unsupported filesystem is asked once.
                self.reserved = self.file.reserve_blocks(start, size);
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = extra;
    }
    fn append(&mut self, batch: &WalBatch) -> Result<(), RaftError> {
        self.write_record(batch)?;
        self.sync_append()
    }
    /// Writes a record and leaves it for the next barrier to make durable.
    ///
    /// Only a record that can be lost without losing anything acknowledged may use this. A commit
    /// watermark is such a record: it names how much of the log a quorum had already made durable,
    /// so it can only trail the entries, and a restart that finds it behind commits the difference
    /// again under the next leader. The entries it refers to were each fsynced before the watermark
    /// moved, which is what an acknowledgment rests on.
    ///
    /// A term or a vote must not come through here. Losing one of those can let a peer vote twice.
    fn append_unsynced(&mut self, batch: &WalBatch) -> Result<(), RaftError> {
        let mut buffer = std::mem::take(&mut self.ready_record_buffer);
        let result = self.write_record_into(batch, &mut buffer);
        self.ready_record_buffer = buffer;
        result
    }
    fn append_compact_watermark(
        &mut self,
        commit: u64,
        group: u64,
        node: u64,
        allow_short: bool,
    ) -> Result<(), RaftError> {
        let short;
        let long;
        let index = u32::try_from(commit).ok().filter(|_| allow_short);
        let frame: &[u8] = if let Some(index) = index {
            short = encode_short_commit_watermark(index, group, node, self.length);
            &short
        } else {
            long = encode_commit_watermark(commit, group, node, self.length);
            &long
        };
        let size = frame.len() as u64;
        if self.length.saturating_add(size) > self.file.limit() {
            return Err(storage_error(
                "peer WAL capacity reached; checkpoint support is required",
            ));
        }
        self.reserve(size)?;
        self.file.write_all(frame).map_err(storage_error)?;
        self.length += size;
        self.records = self.records.saturating_add(1);
        Ok(())
    }
    // Only rewrite may defer durability until the entire replacement is written.
    fn write_record(&mut self, batch: &WalBatch) -> Result<(), RaftError> {
        self.write_record_into(batch, &mut Vec::new())
    }
    fn write_snapshot_record_into(
        &mut self,
        batch: &WalBatch,
        metadata: &mut Vec<u8>,
    ) -> Result<(), RaftError> {
        if batch.snapshot.is_empty() || !batch.entries.is_empty() {
            return Err(storage_error("snapshot WAL record shape is invalid"));
        }
        metadata.clear();
        if batch.version != 0 {
            prost::encoding::uint32::encode(1, &batch.version, &mut *metadata);
        }
        if batch.group != 0 {
            prost::encoding::uint64::encode(2, &batch.group, &mut *metadata);
        }
        if batch.node != 0 {
            prost::encoding::uint64::encode(3, &batch.node, &mut *metadata);
        }
        prost::encoding::uint64::encode_packed(4, &batch.voters, &mut *metadata);
        if !batch.hard_state.is_empty() {
            prost::encoding::bytes::encode(5, &batch.hard_state, &mut *metadata);
        }
        prost::encoding::encode_key(
            7,
            prost::encoding::WireType::LengthDelimited,
            &mut *metadata,
        );
        prost::encoding::encode_varint(batch.snapshot.len() as u64, &mut *metadata);
        let prefix_len = metadata.len();
        if batch.snapshot_offset != 0 {
            prost::encoding::uint64::encode(8, &batch.snapshot_offset, &mut *metadata);
        }
        if batch.snapshot_total != 0 {
            prost::encoding::uint64::encode(9, &batch.snapshot_total, &mut *metadata);
        }
        if batch.snapshot_digest != 0 {
            prost::encoding::uint64::encode(10, &batch.snapshot_digest, &mut *metadata);
        }
        if !batch.payload_manifest.is_empty() {
            prost::encoding::bytes::encode(11, &batch.payload_manifest, &mut *metadata);
        }
        prost::encoding::uint64::encode_packed(12, &self.permitted, &mut *metadata);
        if !batch.promotion_policy.is_empty() {
            prost::encoding::bytes::encode(14, &batch.promotion_policy, &mut *metadata);
        }
        if batch.durable_commands {
            prost::encoding::bool::encode(16, &true, &mut *metadata);
        }
        if !batch.witness_identity.is_empty() {
            prost::encoding::bytes::encode(17, &batch.witness_identity, &mut *metadata);
        }

        let size = metadata.len() + batch.snapshot.len();
        if size > LIMIT {
            return Err(storage_error("peer WAL record exceeds size bound"));
        }
        if self.length.saturating_add(self.frame(size)) > self.file.limit() {
            return Err(storage_error(
                "peer WAL capacity reached; checkpoint support is required",
            ));
        }
        self.reserve(self.frame(size))?;
        let mut checksum = digest(&metadata[..prefix_len]);
        checksum = digest_extend(checksum, &batch.snapshot);
        checksum = digest_extend(checksum, &metadata[prefix_len..]);
        let mut header = [0u8; 24];
        header[..4].copy_from_slice(self.magic());
        header[4..8].copy_from_slice(&(size as u32).to_be_bytes());
        let header_checksum = digest(&header[..8]).to_be_bytes();
        header[8..16].copy_from_slice(&header_checksum);
        header[16..24].copy_from_slice(&checksum.to_be_bytes());
        let tail: &[u8] = if self.chain { &[FRAME_END] } else { &[] };
        write_parts_vectored(
            &mut self.file,
            [
                header.as_slice(),
                &metadata[..prefix_len],
                batch.snapshot.as_ref(),
                &metadata[prefix_len..],
                tail,
            ],
        )
        .map_err(storage_error)?;
        self.length += self.frame(size);
        self.records = self.records.saturating_add(1);
        Ok(())
    }
    fn write_record_into(
        &mut self,
        batch: &WalBatch,
        record: &mut Vec<u8>,
    ) -> Result<(), RaftError> {
        if !batch.entries.is_empty() && batch.snapshot.is_empty() {
            return self.write_entry_record_into(batch, record);
        }
        let normalized = if batch.permitted == self.permitted {
            std::borrow::Cow::Borrowed(batch)
        } else {
            let mut value = batch.clone();
            value.permitted = self.permitted.clone();
            std::borrow::Cow::Owned(value)
        };
        let batch = normalized.as_ref();
        let size = batch.encoded_len();
        if size > LIMIT {
            return Err(storage_error("peer WAL record exceeds size bound"));
        }
        if self.length.saturating_add(self.frame(size)) > self.file.limit() {
            return Err(storage_error(
                "peer WAL capacity reached; checkpoint support is required",
            ));
        }
        self.reserve(self.frame(size))?;
        record.clear();
        record.reserve_exact(24 + size + 1);
        record.extend_from_slice(self.magic());
        record.extend_from_slice(&(size as u32).to_be_bytes());
        record.extend_from_slice(&digest(record).to_be_bytes());
        // Encode directly after the frame header to avoid a second payload buffer.
        record.extend_from_slice(&[0; 8]);
        batch.encode(&mut *record).map_err(storage_error)?;
        let checksum = digest(&record[24..]).to_be_bytes();
        record[16..24].copy_from_slice(&checksum);
        if self.chain {
            record.push(FRAME_END);
        }
        self.file.write_all(record).map_err(storage_error)?;
        self.length += record.len() as u64;
        self.records = self.records.saturating_add(1);
        Ok(())
    }
    fn write_entry_record_into(
        &mut self,
        batch: &WalBatch,
        metadata: &mut Vec<u8>,
    ) -> Result<(), RaftError> {
        if batch.entries.is_empty()
            || !batch.snapshot.is_empty()
            || batch.snapshot_offset != 0
            || batch.snapshot_total != 0
            || batch.snapshot_digest != 0
            || !batch.payload_manifest.is_empty()
        {
            return Err(storage_error("entry WAL record shape is invalid"));
        }
        metadata.clear();
        if batch.version != 0 {
            prost::encoding::uint32::encode(1, &batch.version, &mut *metadata);
        }
        if batch.group != 0 {
            prost::encoding::uint64::encode(2, &batch.group, &mut *metadata);
        }
        if batch.node != 0 {
            prost::encoding::uint64::encode(3, &batch.node, &mut *metadata);
        }
        prost::encoding::uint64::encode_packed(4, &batch.voters, &mut *metadata);
        if !batch.hard_state.is_empty() {
            prost::encoding::bytes::encode(5, &batch.hard_state, &mut *metadata);
        }
        let prefix_len = metadata.len();
        let mut fields = Vec::with_capacity(batch.entries.len());
        for entry in &batch.entries {
            let start = metadata.len();
            prost::encoding::encode_key(
                6,
                prost::encoding::WireType::LengthDelimited,
                &mut *metadata,
            );
            prost::encoding::encode_varint(entry.len() as u64, &mut *metadata);
            fields.push((start, metadata.len()));
        }
        let suffix_start = metadata.len();
        prost::encoding::uint64::encode_packed(12, &self.permitted, &mut *metadata);
        if batch.durable_commands {
            prost::encoding::bool::encode(16, &true, &mut *metadata);
        }
        if !batch.witness_identity.is_empty() {
            prost::encoding::bytes::encode(17, &batch.witness_identity, &mut *metadata);
        }
        let size = batch
            .entries
            .iter()
            .try_fold(metadata.len(), |size, entry| size.checked_add(entry.len()));
        let Some(size) = size else {
            return Err(storage_error("peer WAL record exceeds size bound"));
        };
        if size > LIMIT {
            return Err(storage_error("peer WAL record exceeds size bound"));
        }
        if self.length.saturating_add(self.frame(size)) > self.file.limit() {
            return Err(storage_error(
                "peer WAL capacity reached; checkpoint support is required",
            ));
        }
        self.reserve(self.frame(size))?;

        let mut checksum = digest(&metadata[..prefix_len]);
        for ((start, end), entry) in fields.iter().zip(&batch.entries) {
            checksum = digest_extend(checksum, &metadata[*start..*end]);
            checksum = digest_extend(checksum, entry);
        }
        checksum = digest_extend(checksum, &metadata[suffix_start..]);
        let mut header = [0u8; 24];
        header[..4].copy_from_slice(self.magic());
        header[4..8].copy_from_slice(&(size as u32).to_be_bytes());
        let header_checksum = digest(&header[..8]).to_be_bytes();
        header[8..16].copy_from_slice(&header_checksum);
        header[16..24].copy_from_slice(&checksum.to_be_bytes());
        let entry_parts = fields
            .iter()
            .zip(&batch.entries)
            .flat_map(|((start, end), entry)| [&metadata[*start..*end], entry.as_ref()]);
        let tail: &[u8] = if self.chain { &[FRAME_END] } else { &[] };
        write_parts_vectored(
            &mut self.file,
            [header.as_slice(), &metadata[..prefix_len]]
                .into_iter()
                .chain(entry_parts)
                .chain([&metadata[suffix_start..], tail]),
        )
        .map_err(storage_error)?;
        self.length += self.frame(size);
        self.records = self.records.saturating_add(1);
        Ok(())
    }
    fn write_decoded_entry_record_into(
        &mut self,
        batch: &WalBatch,
        entries: &[Entry],
        metadata: &mut Vec<u8>,
    ) -> Result<(), RaftError> {
        #[derive(Clone, Copy, Default)]
        struct Fields<'a> {
            before_data: (usize, usize),
            before_context: (usize, usize),
            context: &'a [u8],
        }

        if entries.is_empty()
            || !batch.entries.is_empty()
            || !batch.snapshot.is_empty()
            || batch.snapshot_offset != 0
            || batch.snapshot_total != 0
            || batch.snapshot_digest != 0
            || !batch.payload_manifest.is_empty()
        {
            return Err(storage_error("decoded entry WAL record shape is invalid"));
        }
        let compact = self.compact_configuration_digest.filter(|_| {
            self.length != 0
                && batch.version == 1
                && batch.durable_commands
                && batch.witness_identity.is_empty()
                && entries.iter().all(commands::is_command)
        });
        let version = compact.map_or(batch.version, |_| COMPACT_COMMAND_RECORD_VERSION);
        metadata.clear();
        if version != 0 {
            prost::encoding::uint32::encode(1, &version, &mut *metadata);
        }
        if batch.group != 0 {
            prost::encoding::uint64::encode(2, &batch.group, &mut *metadata);
        }
        if batch.node != 0 {
            prost::encoding::uint64::encode(3, &batch.node, &mut *metadata);
        }
        if compact.is_none() {
            prost::encoding::uint64::encode_packed(4, &batch.voters, &mut *metadata);
        }
        if !batch.hard_state.is_empty() {
            prost::encoding::bytes::encode(5, &batch.hard_state, &mut *metadata);
        }
        let prefix_len = metadata.len();
        let mut inline = [Fields::default(); 4];
        let mut overflow;
        let fields = if entries.len() <= inline.len() {
            &mut inline[..entries.len()]
        } else {
            overflow = vec![Fields::default(); entries.len()];
            &mut overflow
        };
        for (field, entry) in fields.iter_mut().zip(entries) {
            let before_data = metadata.len();
            prost::encoding::encode_key(
                6,
                prost::encoding::WireType::LengthDelimited,
                &mut *metadata,
            );
            let (context, entry_size) = if compact.is_some() {
                let omitted = 1
                    + prost::encoding::encoded_len_varint(entry.context.len() as u64)
                    + entry.context.len();
                (&[][..], entry.encoded_len() - omitted)
            } else {
                (entry.context.as_slice(), entry.encoded_len())
            };
            prost::encoding::encode_varint(entry_size as u64, &mut *metadata);
            if entry.entry_type != 0 {
                prost::encoding::int32::encode(1, &entry.entry_type, &mut *metadata);
            }
            if entry.term != 0 {
                prost::encoding::uint64::encode(2, &entry.term, &mut *metadata);
            }
            if entry.index != 0 {
                prost::encoding::uint64::encode(3, &entry.index, &mut *metadata);
            }
            if !entry.data.is_empty() {
                prost::encoding::encode_key(
                    4,
                    prost::encoding::WireType::LengthDelimited,
                    &mut *metadata,
                );
                prost::encoding::encode_varint(entry.data.len() as u64, &mut *metadata);
            }
            let before_data_end = metadata.len();
            let before_context = metadata.len();
            if entry.sync_log {
                prost::encoding::bool::encode(5, &entry.sync_log, &mut *metadata);
            }
            if !context.is_empty() {
                prost::encoding::encode_key(
                    6,
                    prost::encoding::WireType::LengthDelimited,
                    &mut *metadata,
                );
                prost::encoding::encode_varint(context.len() as u64, &mut *metadata);
            }
            *field = Fields {
                before_data: (before_data, before_data_end),
                before_context: (before_context, metadata.len()),
                context,
            };
        }
        let suffix_start = metadata.len();
        if compact.is_none() {
            prost::encoding::uint64::encode_packed(12, &self.permitted, &mut *metadata);
        }
        if batch.durable_commands {
            prost::encoding::bool::encode(16, &true, &mut *metadata);
        }
        if !batch.witness_identity.is_empty() {
            prost::encoding::bytes::encode(17, &batch.witness_identity, &mut *metadata);
        }
        let size =
            entries
                .iter()
                .zip(fields.iter())
                .try_fold(metadata.len(), |size, (entry, field)| {
                    size.checked_add(entry.data.len())
                        .and_then(|size| size.checked_add(field.context.len()))
                });
        let Some(size) = size else {
            return Err(storage_error("peer WAL record exceeds size bound"));
        };
        if size > LIMIT {
            return Err(storage_error("peer WAL record exceeds size bound"));
        }
        if self.length.saturating_add(self.frame(size)) > self.file.limit() {
            return Err(storage_error(
                "peer WAL capacity reached; checkpoint support is required",
            ));
        }
        self.reserve(self.frame(size))?;

        let mut checksum = digest(&metadata[..prefix_len]);
        for (field, entry) in fields.iter().zip(entries) {
            checksum = digest_extend(
                checksum,
                &metadata[field.before_data.0..field.before_data.1],
            );
            checksum = digest_extend(checksum, &entry.data);
            checksum = digest_extend(
                checksum,
                &metadata[field.before_context.0..field.before_context.1],
            );
            checksum = digest_extend(checksum, field.context);
        }
        checksum = digest_extend(checksum, &metadata[suffix_start..]);
        if let Some(configuration) = compact {
            checksum = digest_extend(checksum, &configuration.to_be_bytes());
        }
        let mut header = [0u8; 24];
        header[..4].copy_from_slice(self.magic());
        header[4..8].copy_from_slice(&(size as u32).to_be_bytes());
        let header_checksum = digest(&header[..8]).to_be_bytes();
        header[8..16].copy_from_slice(&header_checksum);
        header[16..24].copy_from_slice(&checksum.to_be_bytes());
        let entry_parts = fields.iter().zip(entries).flat_map(|(field, entry)| {
            [
                &metadata[field.before_data.0..field.before_data.1],
                entry.data.as_slice(),
                &metadata[field.before_context.0..field.before_context.1],
                field.context,
            ]
        });
        let tail: &[u8] = if self.chain { &[FRAME_END] } else { &[] };
        write_parts_vectored(
            &mut self.file,
            [header.as_slice(), &metadata[..prefix_len]]
                .into_iter()
                .chain(entry_parts)
                .chain([&metadata[suffix_start..], tail]),
        )
        .map_err(storage_error)?;
        self.length += self.frame(size);
        self.records = self.records.saturating_add(1);
        Ok(())
    }
}
#[cfg(test)]
fn checkpoint_crash_point(point: &str) {
    if std::env::var("MATRIXRAFT_CHECKPOINT_TEST_PHASE")
        .ok()
        .as_deref()
        == Some(point)
    {
        println!("CHECKPOINT_CRASH_REACHED");
        let _ = std::io::stdout().flush();
        std::process::exit(0);
    }
}
struct PendingRead {
    token: u64,
    term: u64,
    index: Option<u64>,
    deadline: Option<std::time::Instant>,
}
impl PendingRead {
    fn context(&self) -> [u8; 16] {
        let mut context = [0; 16];
        context[..8].copy_from_slice(&self.term.to_be_bytes());
        context[8..].copy_from_slice(&self.token.to_be_bytes());
        context
    }
}
/// A capture position bound to this open peer. Move this ticket to a worker with
/// an immutable application snapshot taken at `position()`. Holding it prevents
/// another runtime from opening and cleaning up the same storage directory.
pub struct CheckpointCapture {
    configuration: ConfState,
    promotion_policy: Vec<u8>,
    position: LogId,
    directory: PathBuf,
    lock: Arc<File>,
    applied_bytes: u128,
    _request: Option<Arc<checkpoint_policy::Request>>,
}
impl CheckpointCapture {
    pub fn position(&self) -> LogId {
        self.position.clone()
    }
    /// Serialize and sync the payload without borrowing or blocking the peer.
    pub fn capture(
        self,
        reader: &mut dyn Read,
        length: u64,
    ) -> Result<PreparedCheckpoint, RaftError> {
        let payload = checkpoint_file::Blob::capture(&self.directory, reader, length)?;
        Ok(PreparedCheckpoint {
            ticket: self,
            payload,
        })
    }
}
/// A synced checkpoint awaiting publication. Dropping an unpublished result
/// deletes its payload. The originating runtime must install it.
pub struct PreparedCheckpoint {
    ticket: CheckpointCapture,
    payload: Arc<checkpoint_file::Blob>,
}
impl PreparedCheckpoint {
    pub fn position(&self) -> LogId {
        self.ticket.position.clone()
    }
}
struct TransferClock {
    term: u64,
    target: u64,
    elapsed: usize,
}

/// Receives a leader's outbound packets before the Ready that produced them is durable.
pub type EarlyPacketSink = Box<dyn FnMut(Vec<PeerPacket>) -> Result<(), RaftError> + Send>;

/// One actual Raft peer. Remote votes and append acknowledgments enter only via `step`.
pub struct DurablePeer {
    wal_recycle_after_bytes: Option<u64>,
    compact_commit_watermarks: bool,
    short_commit_watermarks: bool,
    early_sink: Option<EarlyPacketSink>,
    early_voters: Option<BTreeSet<u64>>,
    receive_metadata: Vec<u8>,
    pending_apply: u64,
    application_fetch_bytes: Option<u64>,
    bounded_apply: bool,
    automatic_elections: bool,
    transfer_timeout_tick: Option<usize>,
    transfer_clock: Option<TransferClock>,
    recovering_membership: bool,
    options: PeerOptions,
    raw: RawNode<PeerStorage>,
    store: PeerStorage,
    journal: Journal,
    failed: bool,
    /// The first error that fenced this peer, kept for whoever looks afterwards.
    failure: Option<String>,
    /// A request to take over that arrived ahead of a committed membership change.
    held_handoff: Option<Message>,
    stopped: bool,
    drain_through: Option<u64>,
    read_sequence: u64,
    read_limit: usize,
    pending_reads: BTreeMap<u64, PendingRead>,
    read_heartbeat_routes: HashSet<(u64, u64, u64)>,
    deferred_reads: VecDeque<u64>,
    pending_restore: Option<Arc<Snapshot>>,
    restore_floor: u64,
    snapshot_flights: BTreeMap<u64, (u64, u64, usize)>,
    checkpoint_inactivity_tick: Option<usize>,
    stream: snapshot_stream::Stream,
    incoming_payload: Option<(LogId, Arc<checkpoint_file::Blob>)>,
    checkpoint_policy: checkpoint_policy::Policy,
    append_reorder: append_reorder::Queue,
    automatic_learners: BTreeSet<u64>,
    roles: Option<Box<membership_roles::History>>,
    append_batch_limit: usize,
    uncommitted_limit: u64,
    incoming_promotions: Option<(LogId, Vec<u8>)>,
    apply_pipeline: Option<apply_pipeline::Pipeline>,
    startup_hold: startup_hold::Hold,
    read_lease_fence: read_lease_fence::Fence,
    proposal_receipts: Option<Box<proposal_receipts::Tracker>>,
    campaign_receipts: Option<Box<campaign_receipts::Tracker>>,
    replica_contacts: Option<Box<replica_retention::Window>>,
    command_commit_synced: u64,
    follower_command_sync_window: Duration,
    deferred_follower_commit: Option<(u64, Instant)>,
    witness_commit: Option<Box<witness::CommitPolicy>>,
}
impl Drop for DurablePeer {
    fn drop(&mut self) {
        self.finish_campaign_receipts(PeerCampaignStatus::Stopped);
        self.finish_proposal_receipts(PeerProposalStatus::Stopped);
        // Retain the journal's exclusive storage lock until all receive I/O ends.
        self.stream.finish_shutdown();
    }
}
impl DurablePeer {
    /// Join a shared WAL durability coordinator on the journal's filesystem.
    ///
    /// Drive peers concurrently to share a barrier. Ready processing waits for
    /// the batch result before advancing persistence-dependent consensus state.
    /// Checkpoint publication still synchronizes its replacement and directory.
    #[cfg(target_os = "linux")]
    pub fn set_shared_wal_durability(
        &mut self,
        coordinator: Arc<SharedWalDurability>,
    ) -> Result<(), RaftError> {
        coordinator.check_device(self.journal.file_device)?;
        self.journal.shared_durability = Some(coordinator);
        Ok(())
    }

    /// Drive multiple peers on this thread, syncing their staged WAL appends together.
    ///
    /// Results follow input order. The outer result reports batch configuration
    /// errors before processing any peer. The inner results report each peer's
    /// processing outcome. Checkpoint publication retains its own barriers.
    #[cfg(target_os = "linux")]
    pub fn process_ready_group(
        peers: &mut [Self],
        coordinator: &SharedWalDurability,
        apply: impl FnMut(u64, u64, ApplicationBatch<'_>) -> Result<usize, RaftError>,
        restore: impl FnMut(u64, u64, LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
    ) -> Result<Vec<Result<Vec<PeerPacket>, RaftError>>, RaftError> {
        let mut results = Vec::new();
        Self::process_ready_group_into(peers, coordinator, apply, restore, &mut results)?;
        Ok(results)
    }

    /// Like `process_ready_group`, with storage the caller can reuse across rounds.
    /// A configuration error leaves the previous results in place.
    #[cfg(target_os = "linux")]
    pub fn process_ready_group_into(
        peers: &mut [Self],
        coordinator: &SharedWalDurability,
        apply: impl FnMut(u64, u64, ApplicationBatch<'_>) -> Result<usize, RaftError>,
        restore: impl FnMut(u64, u64, LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
        results: &mut Vec<Result<Vec<PeerPacket>, RaftError>>,
    ) -> Result<(), RaftError> {
        if peers.len() > coordinator.capacity() {
            return Err(invalid("peer group exceeds the shared WAL batch capacity"));
        }
        for peer in peers.iter() {
            coordinator.check_device(peer.journal.file_device)?;
            if peer.apply_pipeline.is_some() {
                return Err(invalid("group processing requires synchronous application"));
            }
        }
        results.clear();
        results.resize_with(peers.len(), || Ok(Vec::new()));
        let single = peers.len() == 1;
        let apply = std::cell::RefCell::new(apply);
        let restore = std::cell::RefCell::new(restore);
        const INLINE_PEERS: usize = 4;
        let count = peers.len();
        let inline_barriers: [_; INLINE_PEERS] = std::array::from_fn(|_| Cell::new(None));
        let overflow_barriers;
        let barriers = if count <= INLINE_PEERS {
            &inline_barriers[..count]
        } else {
            overflow_barriers = (0..count).map(|_| Cell::new(None)).collect::<Vec<_>>();
            &overflow_barriers[..]
        };
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut tasks = peers.iter_mut().zip(barriers).map(|(peer, barrier)| {
                let group = peer.options.group_id;
                let node = peer.options.node_id;
                let apply = &apply;
                let restore = &restore;
                peer.process_application_with_barrier(
                    move |entries| match apply.borrow_mut()(
                        group,
                        node,
                        ApplicationBatch { entries },
                    ) {
                        Ok(consumed) => ApplyProgress {
                            consumed,
                            error: None,
                        },
                        Err(error) => ApplyProgress {
                            consumed: 0,
                            error: Some(error),
                        },
                    },
                    move |id, reader, length| restore.borrow_mut()(group, node, id, reader, length),
                    Some(if single {
                        ReadyBarrier::Single(coordinator)
                    } else {
                        ReadyBarrier::Deferred {
                            coordinator,
                            signal: barrier,
                        }
                    }),
                )
            });
            if count <= INLINE_PEERS {
                let [first, second, third, fourth] = std::array::from_fn(|_| tasks.next());
                let mut first = std::pin::pin!(first);
                let mut second = std::pin::pin!(second);
                let mut third = std::pin::pin!(third);
                let mut fourth = std::pin::pin!(fourth);
                let mut runs = [
                    first.as_mut().as_pin_mut(),
                    second.as_mut().as_pin_mut(),
                    third.as_mut().as_pin_mut(),
                    fourth.as_mut().as_pin_mut(),
                ];
                Self::drive_ready_group(&mut runs[..count], barriers, coordinator, results)
            } else {
                let mut runs: Vec<_> = tasks.map(|future| Some(Box::pin(future))).collect();
                Self::drive_ready_group(&mut runs, barriers, coordinator, results)
            }
        }));
        match outcome {
            Ok(()) => Ok(()),
            Err(panic) => {
                // Dropping a paused Ready abandons its in-memory continuation.
                // Fence the group so it must recover from the journal.
                for peer in peers {
                    peer.fence("a Ready callback panicked");
                }
                results.clear();
                std::panic::resume_unwind(panic)
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn drive_ready_group<P>(
        runs: &mut [Option<std::pin::Pin<P>>],
        barriers: &[Cell<Option<ReadyBarrierResume>>],
        coordinator: &SharedWalDurability,
        results: &mut [Result<Vec<PeerPacket>, RaftError>],
    ) where
        P: std::ops::DerefMut,
        P::Target: Future<Output = Result<Vec<PeerPacket>, RaftError>>,
    {
        let mut remaining = runs.len();
        let mut context = Context::from_waker(Waker::noop());
        loop {
            for (run, result) in runs.iter_mut().zip(results.iter_mut()) {
                let Some(future) = run else {
                    continue;
                };
                if let Poll::Ready(value) = future.as_mut().poll(&mut context) {
                    *result = value;
                    *run = None;
                    remaining -= 1;
                }
            }
            if remaining == 0 {
                return;
            }
            let result = (remaining > 1).then(|| coordinator.sync_staged(None));
            for (run, barrier) in runs.iter().zip(barriers) {
                if run.is_some() {
                    barrier.set(Some(match &result {
                        Some(result) => ReadyBarrierResume::GroupSynced(result.clone()),
                        None => ReadyBarrierResume::SyncFile,
                    }));
                }
            }
        }
    }

    pub fn open(options: PeerOptions) -> Result<Self, RaftError> {
        Self::open_inner(options, Vec::new())
    }
    pub fn open_with_tuning(options: PeerOptions, tuning: PeerTuning) -> Result<Self, RaftError> {
        Self::open_inner_with_tuning(options, Vec::new(), tuning)
    }
    fn open_inner(options: PeerOptions, permitted: Vec<u64>) -> Result<Self, RaftError> {
        Self::open_inner_with_tuning(options, permitted, PeerTuning::default())
    }
    fn open_inner_with_tuning(
        options: PeerOptions,
        permitted: Vec<u64>,
        tuning: PeerTuning,
    ) -> Result<Self, RaftError> {
        Self::open_inner_with_role(options, permitted, tuning, None)
    }
    fn open_inner_with_role(
        mut options: PeerOptions,
        permitted: Vec<u64>,
        tuning: PeerTuning,
        role: Option<witness_identity::OpenRole>,
    ) -> Result<Self, RaftError> {
        let unique: BTreeSet<_> = options.voters.iter().copied().collect();
        if options.group_id == 0
            || options.node_id == 0
            || unique.contains(&0)
            || unique.len() != options.voters.len()
            || unique.is_empty()
            || (!permitted.is_empty() && unique.len() > membership::MAX_MEMBERS)
            || (permitted.is_empty() && !unique.contains(&options.node_id))
        {
            return Err(invalid("invalid peer identity or voter set"));
        }
        options.voters = unique.into_iter().collect();
        let witness_identity = if tuning.bootstrap_witness_voting_disabled {
            witness_identity::Identity::from_role_with_voting(role, &options, &permitted, true)?
        } else {
            witness_identity::Identity::from_role(role, &options, &permitted)?
        };
        let bootstrap = witness_identity::bootstrap_conf(&options.voters, &witness_identity);
        let mut config = tuning.config(options.node_id)?;
        let store = PeerStorage {
            journal_reader: Default::default(),
            witness_identity,
            cache: log_cache::Cache::new(tuning.max_log_cache_bytes),
            max_disk_replicate_entries: tuning.max_disk_replicate_entries,
            permitted,
            memory: MemStorage::new_with_conf_state(bootstrap),
            async_reads: Arc::new(Mutex::new(None)),
            checkpoint: Arc::new(Mutex::new(None)),
            checkpoint_promotions: Default::default(),
            payload_directory: checkpoint_file::directory(&options.wal_path),
            payload: Arc::new(Mutex::new(None)),
            log_index: Default::default(),
            snapshot_wanted: Default::default(),
        };
        let mut journal = Journal::open_with_mode(
            &options,
            &store,
            tuning.wal_zero_fill_bytes.unwrap_or(0),
            tuning.open_mode,
            tuning.wal_segment_bytes,
        )?;
        if tuning.compact_command_records && store.witness_identity.is_none() {
            journal.compact_configuration_digest =
                Some(wal_configuration_digest(&options.voters, &store.permitted));
        }
        let read_lease_fence = read_lease_fence::Fence::recover(&options.wal_path)?;
        journal.reserve_chunk = tuning.wal_preallocate_bytes.unwrap_or(0);
        if tuning.open_mode == PeerOpenMode::RecoverFromCheckpoint {
            journal.reset_application_floor(&options, &store)?;
        }
        let checkpoint = store.checkpoint.lock().unwrap().clone();
        let mut policy = membership_roles::decode(
            &store.checkpoint_promotions.lock().unwrap(),
            &store.initial_state().map_err(storage_error)?.conf_state,
            &store.permitted,
            &store.witness_identity,
        )?;
        let snapshot_index = checkpoint.as_ref().map_or(0, |s| s.get_metadata().index);
        // A deferred snapshot stands for state the application already holds durably, so there is
        // nothing to restore: the peer opens with it applied and never calls the restore callback.
        let pending_restore = checkpoint.filter(|s| {
            !is_deferred_snapshot(&s.data) && s.get_metadata().index > journal.flushed_index
        });
        // Entries a durable application reported flushed are not delivered again. The floor is
        // clamped to the recovered commit index: raft requires applied <= committed, and a commit
        // watermark that did not survive only means a few entries are delivered once more.
        let commit = store
            .initial_state()
            .map_err(storage_error)?
            .hard_state
            .commit;
        config.applied = snapshot_index.max(journal.flushed_index.min(commit));
        if !store.permitted.is_empty()
            && journal.flushed_index != 0
            && flushed_membership::covering_checkpoint(&journal.flushed_membership)?
                > snapshot_index
        {
            return Err(storage_error(
                "flushed membership requires its covering checkpoint",
            ));
        }
        if !store.permitted.is_empty() && journal.flushed_index > snapshot_index {
            if journal.flushed_index > commit {
                return Err(storage_error(
                    "flushed configuration exceeds durable commitment",
                ));
            }
            let (conf, recovered_policy) = flushed_membership::decode_with_roles(
                &journal.flushed_membership,
                journal.flushed_index,
                &store.permitted,
                &store.witness_identity,
            )?;
            store.wl().set_conf_state(conf);
            policy = recovered_policy;
        }
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        let raw = RawNode::new(&config, store.clone(), &logger).map_err(invalid)?;
        let mut stream = snapshot_stream::Stream::new(
            options
                .wal_path
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or(Path::new("."))
                .to_path_buf(),
        );
        stream.payload_directory = store.payload_directory.clone();
        stream.permitted = store.permitted.clone();
        stream.witness_identity = store.witness_identity.clone();
        stream.send_capacity = tuning.max_checkpoint_sends.unwrap_or(1);
        stream.inactivity_tick = tuning.checkpoint_inactivity_tick.unwrap_or(100);
        stream.frame_all_sends = tuning.max_checkpoint_sends.is_some();
        stream.packet_reserve = store
            .witness_identity
            .as_ref()
            .map_or(0, |identity| witness_wire::trailer_len(identity));
        let witnesses = policy
            .roles
            .as_ref()
            .map_or_else(BTreeSet::new, |roles| roles.witnesses.clone());
        let mut peer = Self {
            wal_recycle_after_bytes: tuning.wal_recycle_after_bytes,
            compact_commit_watermarks: tuning.compact_commit_watermarks,
            short_commit_watermarks: tuning.short_commit_watermarks,
            pending_apply: config.applied,
            command_commit_synced: commit,
            follower_command_sync_window: tuning.follower_command_sync_window,
            deferred_follower_commit: None,
            application_fetch_bytes: tuning.application_read_budget(),
            early_sink: None,
            early_voters: None,
            receive_metadata: Vec::new(),
            bounded_apply: tuning.max_apply_bytes.is_some(),
            automatic_elections: true,
            transfer_timeout_tick: tuning.transfer_timeout_tick,
            transfer_clock: None,
            recovering_membership: !store.permitted.is_empty()
                && (config.applied < commit || pending_restore.is_some()),
            options,
            raw,
            store,
            journal,
            failed: false,
            failure: None,
            held_handoff: None,
            stopped: false,
            drain_through: None,
            read_sequence: 0,
            read_limit: tuning.max_pending_reads,
            replica_contacts: tuning
                .replica_inactivity_tick
                .map(|ticks| Box::new(replica_retention::Window::new(ticks))),
            proposal_receipts: tuning
                .max_pending_proposal_receipts
                .map(|limit| Box::new(proposal_receipts::Tracker::new(limit))),
            campaign_receipts: tuning
                .max_pending_campaign_receipts
                .map(|limit| Box::new(campaign_receipts::Tracker::new(limit))),
            pending_reads: BTreeMap::new(),
            read_heartbeat_routes: HashSet::new(),
            deferred_reads: VecDeque::new(),
            pending_restore,
            restore_floor: 0,
            snapshot_flights: BTreeMap::new(),
            checkpoint_inactivity_tick: tuning.checkpoint_inactivity_tick,
            stream,
            incoming_payload: None,
            checkpoint_policy: checkpoint_policy::Policy::new(tuning.checkpoint_after_bytes),
            append_reorder: append_reorder::Queue::new(tuning.append_reorder),
            automatic_learners: policy.promotions,
            roles: policy.roles,
            append_batch_limit: tuning.max_size_per_msg as usize,
            uncommitted_limit: tuning.max_uncommitted_size,
            incoming_promotions: None,
            apply_pipeline: tuning
                .max_inflight_apply_tasks
                .map(|capacity| apply_pipeline::Pipeline::new(capacity, config.applied)),
            startup_hold: startup_hold::Hold::new(tuning.startup_election_delay)?,
            read_lease_fence,
            witness_commit: witness::CommitPolicy::from_witnesses(witnesses),
        };
        peer.settle_witness_commit();
        Ok(peer)
    }
    fn membership_recovered(&self) -> Result<(), RaftError> {
        if self.recovering_membership {
            return Err(invalid(
                "process ready must recover membership before peer input",
            ));
        }
        Ok(())
    }
    fn healthy(&self) -> Result<(), RaftError> {
        self.storage_healthy()?;
        if self.stopped || self.drain_through.is_some() {
            return Err(invalid("peer admission is closed for shutdown"));
        }
        Ok(())
    }
    fn processing_allowed(&self) -> Result<(), RaftError> {
        self.storage_healthy()?;
        if self.stopped {
            return Err(invalid("peer is stopped"));
        }
        Ok(())
    }
    fn fence(&mut self, cause: impl std::fmt::Display) {
        self.failed = true;
        self.failure.get_or_insert_with(|| cause.to_string());
    }
    /// Why this peer stopped accepting work, or `None` while it is healthy. The first
    /// cause is kept: later errors are consequences of it.
    pub fn failure(&self) -> Option<String> {
        self.failure.clone().or_else(|| {
            self.store
                .cache
                .check()
                .err()
                .map(|error| error.to_string())
        })
    }
    fn storage_healthy(&self) -> Result<(), RaftError> {
        if self.failed {
            Err(storage_error(format!(
                "peer failed; restart with a fresh application (cause: {})",
                self.failure.as_deref().unwrap_or("not recorded")
            )))
        } else {
            self.store.cache.check()
        }
    }
    pub fn node_id(&self) -> u64 {
        self.options.node_id
    }
    /// Capture the durable journal generation for read work on another thread.
    pub fn capture_log_reader(&self) -> Result<PeerLogReader, RaftError> {
        self.healthy()?;
        Ok(PeerLogReader {
            file: self
                .journal
                .file
                .capture(&self.options.wal_path)
                .map_err(storage_error)?,
            length: self.journal.length,
            first: self.store.first_index().map_err(storage_error)?,
            last: self.store.last_index().map_err(storage_error)?,
            group: self.options.group_id,
            node: self.options.node_id,
            voters: self.options.voters.clone(),
            permitted: self.store.permitted.clone(),
            witness_identity: self.store.witness_identity.clone(),
            index: self.store.current_log_index(),
        })
    }
    pub fn leader_id(&self) -> Option<u64> {
        (self.raw.raft.leader_id != 0).then_some(self.raw.raft.leader_id)
    }
    pub fn term(&self) -> u64 {
        self.raw.raft.term
    }
    /// Defer standalone commit notifications to a later append or heartbeat.
    /// Followers may wait until the next heartbeat to apply committed entries.
    pub fn set_deferred_commit_broadcast(&mut self, defer: bool) {
        self.raw.skip_bcast_commit(defer);
    }

    /// Install a sink that receives a leader's append and heartbeat packets as soon as the Ready
    /// that produced them is taken, before its journal write and fsync.
    ///
    /// A leader may send these early because its own copy only counts toward a quorum once it is
    /// durable, and the core counts it only after `process_ready` reports it persisted (Raft thesis
    /// 10.2.1). Sending them first lets replication to the followers overlap the leader's fsync
    /// instead of waiting behind it. Packets that depend on this Ready being durable -- every
    /// non-leader packet, and every acknowledgment -- are still returned by `process_ready` after
    /// the sync. With no sink installed every packet is returned after the sync, as before.
    ///
    /// The sink runs on the thread driving `process_ready` and must not block on it. If it fails,
    /// this peer stops like any other persistence failure.
    pub fn set_early_packet_sink(&mut self, sink: Option<EarlyPacketSink>) {
        self.early_sink = sink;
        self.early_voters = None;
    }

    /// Restrict early dispatch to the supplied destinations. Other packets are
    /// returned after Ready processing. The existing sink setter clears this filter.
    pub fn set_early_packet_sink_for_voters(
        &mut self,
        sink: EarlyPacketSink,
        voters: impl IntoIterator<Item = u64>,
    ) {
        self.early_sink = Some(sink);
        self.early_voters = Some(voters.into_iter().collect());
    }

    pub fn commit_index(&self) -> u64 {
        self.raw.raft.raft_log.committed
    }
    /// Last application position. A fresh application reports zero until its
    /// persisted checkpoint has been successfully restored.
    pub fn applied_index(&self) -> u64 {
        if self.pending_restore.is_some() {
            self.restore_floor
        } else {
            self.apply_pipeline
                .as_ref()
                .map_or(self.raw.raft.raft_log.applied, |pipeline| pipeline.safe())
        }
    }
    /// Current persisted WAL record-stream length, excluding checkpoint payload
    /// files, manifests, spare capacity, and pinned older generations.
    /// Updated by successful Ready persistence and checkpoint replacement;
    /// admitted proposals alone do not change it. No filesystem query is made.
    /// A failed peer refuses the value because its final write may be partial.
    pub fn persisted_wal_bytes(&self) -> Result<u64, RaftError> {
        self.healthy()?;
        Ok(self.journal.length)
    }
    /// Drop the log at and below `index`, leaving a marker snapshot in its place, so the WAL stops
    /// growing with entries the application no longer needs.
    ///
    /// `index` cannot exceed the flushed index (`set_flushed_index`): the application must already
    /// hold the state of every entry it drops. The WAL is rewritten with a deferred snapshot at
    /// `index`, the entries after it, the hard state and the floor, so the cost follows the
    /// entries kept, not the log dropped. Asking for an index below the log's current start is a
    /// no-op. Durable membership is captured at the trim position; later changes remain in
    /// the retained suffix.
    ///
    /// What replaces the dropped log is not an application image, so this is for applications
    /// whose own state is durable. A follower that needs entries below `index` cannot be served
    /// from the log, and the peer has no image to send it: `snapshot_wanted()` turns true, and the
    /// host answers it by calling `checkpoint` with real application state, which replaces the
    /// marker and lets the follower catch up. Until it does the follower waits. A reopen does not
    /// call the restore callback for the marker, because the application already holds that state.
    pub fn trim_log_to(&mut self, index: u64) -> Result<(), RaftError> {
        self.trim_log_to_inner(index, false)
    }
    fn trim_log_to_inner(&mut self, index: u64, defer_if_busy: bool) -> Result<(), RaftError> {
        self.healthy()?;
        self.membership_recovered()?;
        if index > self.journal.flushed_index {
            return Err(invalid(
                "trim index is beyond what the application reported flushed",
            ));
        }
        let first = self.store.first_index().map_err(storage_error)?;
        if index < first {
            return Ok(());
        }
        let configuration = if self.store.permitted.is_empty() {
            None
        } else {
            let (conf, policy) = self.membership_at(index)?;
            Some((
                conf,
                membership_roles::encode(&policy.promotions, policy.roles.as_deref()),
            ))
        };
        self.checkpoint_payload_at_inner(
            DEFERRED_SNAPSHOT.to_vec(),
            None,
            index,
            configuration,
            self.checkpoint_policy.total(),
            defer_if_busy,
        )
    }
    /// Whether a follower needs a newer application image, including after a log trim or a
    /// rejected application task. Capture settled application state to answer its request.
    pub fn snapshot_wanted(&self) -> bool {
        self.store
            .snapshot_wanted
            .load(std::sync::atomic::Ordering::Relaxed)
    }
    /// Tell the peer that the application has durably flushed everything up to `index`, so a
    /// restart delivers only the entries after it instead of replaying the whole log.
    ///
    /// Call this only once the application's own state is durable through `index`: after a
    /// reopen the entries at or below it are NOT delivered again, so an application that has not
    /// flushed them would lose them. `index` cannot exceed `applied_index()`, and a value at or
    /// below the one already recorded is a no-op. Recording one writes a record and costs one
    /// durability barrier, so report it occasionally rather than per entry. The value survives
    /// checkpoints. A restart delivers entries above the greater of the floor and the latest
    /// checkpoint, never beyond the recovered commit index.
    ///
    /// Durable membership and pending learner promotions at the floor are persisted with it,
    /// so recovery can skip application entries without skipping configuration state.
    pub fn set_flushed_index(&mut self, index: u64) -> Result<(), RaftError> {
        self.healthy()?;
        self.membership_recovered()?;
        if index > self.applied_index() {
            return Err(invalid("flushed index is beyond what has been applied"));
        }
        if index <= self.journal.flushed_index {
            return Ok(());
        }
        let mut hs = self
            .store
            .initial_state()
            .map_err(storage_error)?
            .hard_state;
        let configuration = if self.store.permitted.is_empty() {
            Vec::new()
        } else {
            let checkpoint_index = self
                .store
                .checkpoint
                .lock()
                .unwrap()
                .as_ref()
                .map_or(0, |snapshot| snapshot.get_metadata().index);
            let (conf, policy) = self.membership_at(index.max(checkpoint_index))?;
            hs.commit = hs.commit.max(index);
            flushed_membership::encode_policy(
                index,
                if checkpoint_index > index {
                    checkpoint_index
                } else {
                    0
                },
                conf,
                membership_roles::encode(&policy.promotions, policy.roles.as_deref()),
            )
        };
        let mut record = batch(
            &self.options,
            (!configuration.is_empty()).then_some(&hs),
            &[],
        );
        record.flushed_index = index;
        record.flushed_membership = configuration;
        if let Err(error) = self.journal.append(&record) {
            self.fence(&error);
            return Err(error);
        }
        self.journal.flushed_index = index;
        self.journal.flushed_membership = record.flushed_membership;
        if !record.hard_state.is_empty() {
            self.store.wl().set_hardstate(hs);
        }
        self.store
            .refresh_cache(&self.options, self.journal.length, false)?;
        Ok(())
    }
    /// The flushed index recorded by `set_flushed_index`, or zero.
    pub fn flushed_index(&self) -> Result<u64, RaftError> {
        self.healthy()?;
        Ok(self.journal.flushed_index)
    }
    /// WAL durability requests this peer has issued since it was opened.
    /// Segment rotation may separately sync a sealed file; those physical syncs
    /// are not Ready durability requests and are not counted here.
    ///
    /// A write costs one barrier however many records it needs, so this is the number to watch
    /// for per-peer durability cost: it grows by one per Ready that carries entries or changes the term
    /// or vote, and not at all for a Ready that only advances the commit index. A checkpoint
    /// replaces the WAL file and counts the replacement's sync as one more, so the value never
    /// goes backwards. Not persisted: a reopened peer starts again from zero. A failed peer
    /// refuses the value, as `persisted_wal_bytes` does. With shared durability, several
    /// peers' requests can correspond to one filesystem sync.
    pub fn persisted_wal_barriers(&self) -> Result<u64, RaftError> {
        self.healthy()?;
        Ok(self.journal.barriers)
    }
    /// Records written to the current WAL file since it was opened or last replaced by a
    /// checkpoint, which rewrites the file and starts the count again.
    pub fn persisted_wal_records(&self) -> Result<u64, RaftError> {
        self.healthy()?;
        Ok(self.journal.records)
    }
    pub fn is_leader(&self) -> bool {
        !self.failed
            && !self.stopped
            && self.drain_through.is_none()
            && self.required_application_checkpoint().is_none()
            && self.raw.raft.state == StateRole::Leader
    }
    /// True while an incoming file checkpoint is being finalized or awaits polling.
    /// Continue processing Ready on a bounded timer even if no packets arrive.
    pub fn checkpoint_receive_pending(&self) -> bool {
        !self.stopped && self.drain_through.is_none() && self.stream.finalizing()
    }
    /// Allow two file checkpoint fragments to be sent before a reply.
    /// Enable this only for hosts that send each peer's packets in order and
    /// can write a second packet while the first reply is being read.
    pub fn set_checkpoint_fragment_pipelining(&mut self, enabled: bool) -> Result<(), RaftError> {
        self.healthy()?;
        self.stream.pipeline_file_fragments = enabled;
        Ok(())
    }
    /// Share host-refilled byte quotas across checkpoint transfers and groups.
    /// Each capacity must admit a full 1 MiB fragment. None removes a limiter.
    /// Ticks do not refill these quotas; control packets are never charged.
    pub fn set_checkpoint_transfer_limiters(
        &mut self,
        send: Option<Arc<Mutex<crate::ByteQuotaLimiter>>>,
        receive: Option<Arc<Mutex<crate::ByteQuotaLimiter>>>,
    ) -> Result<(), RaftError> {
        self.healthy()?;
        self.stream.set_limiters(send, receive)
    }
    pub fn tick(&mut self) -> Result<(), RaftError> {
        if let Err(error) = self.healthy() {
            self.service_campaign_receipts(false);
            return Err(error);
        }
        self.membership_recovered()?;
        self.tick_witness_commit();
        self.recycle_flushed_if_due()?;
        self.tick_replica_contacts();
        self.expire_read_deadlines()?;
        let startup_held = self.raw.raft.state == StateRole::Follower
            && self.automatic_elections
            && self.required_application_checkpoint().is_none()
            && self.startup_hold.active();
        if startup_held || (!self.is_leader() && self.read_lease_fence.active()?) {
            self.raw.raft.election_elapsed = self
                .raw
                .raft
                .election_elapsed
                .saturating_add(1)
                .min(usize::MAX - 1);
        } else if (!self.automatic_elections
            || self.local_witness()
            || self.required_application_checkpoint().is_some())
            && !self.is_leader()
        {
            // Advance the follower lease clock without triggering a campaign.
            // At expiry forget the old leader, but preserve the durable vote.
            self.raw.raft.election_elapsed = self.raw.raft.election_elapsed.saturating_add(1);
            if self.raw.raft.pass_election_timeout() {
                self.raw.raft.become_follower(self.term(), 0);
            }
        } else {
            self.tick_consensus();
        }
        if !self.is_leader() {
            self.transfer_clock = None;
            self.snapshot_flights.clear();
        }
        let term = self.term();
        let mut expired = self
            .stream
            .tick(term, self.raw.raft.state == StateRole::Leader);
        if self.checkpoint_inactivity_tick.is_some() {
            for id in &expired {
                self.snapshot_flights.remove(id);
            }
        } else {
            expired.clear();
        }
        let completion_timeout = self.checkpoint_inactivity_tick.unwrap_or(10);
        self.snapshot_flights.retain(|id, (sent_term, _, ticks)| {
            if *sent_term != term {
                return false;
            }
            if self.stream.sending_to(*id) {
                *ticks = 0;
                return true;
            }
            *ticks += 1;
            if *ticks >= completion_timeout {
                expired.push(*id);
                false
            } else {
                true
            }
        });
        for id in expired {
            self.raw
                .report_snapshot(id, raft_core::SnapshotStatus::Failure);
        }
        self.service_append_window()?;
        self.settle_witness_commit();
        self.service_apply_pipeline()?;
        self.service_proposal_receipts();
        self.align_replica_contacts();
        self.service_campaign_receipts(false);
        Ok(())
    }
    fn tick_consensus(&mut self) {
        let Some(timeout) = self.transfer_timeout_tick else {
            self.raw.tick();
            return;
        };
        let clock = self.transfer_clock.take().filter(|clock| {
            self.is_leader()
                && clock.term == self.term()
                && self.raw.raft.lead_transferee == Some(clock.target)
        });
        if clock.is_some() {
            // The core shares its handoff deadline with its quorum clock. Hide
            // only the handoff target during this synchronous, input-free tick.
            self.raw.raft.abort_leader_transfer();
        }
        self.raw.tick();
        if let Some(mut clock) = clock {
            clock.elapsed += 1;
            if self.is_leader() && clock.term == self.term() && clock.elapsed < timeout {
                self.raw.raft.lead_transferee = Some(clock.target);
                self.transfer_clock = Some(clock);
            }
        }
    }
    /// Control automatic campaigns locally. Explicit campaigns and transfer
    /// elections remain available. This policy is not persisted on restart.
    pub fn set_automatic_elections(&mut self, enabled: bool) -> Result<(), RaftError> {
        self.healthy()?;
        self.automatic_elections = enabled;
        Ok(())
    }

    pub fn campaign(&mut self) -> Result<(), RaftError> {
        self.healthy()?;
        if self.local_witness() {
            return Err(invalid("a witness cannot campaign"));
        }
        if self.required_application_checkpoint().is_some() {
            return Err(invalid(
                "application checkpoint required before campaigning",
            ));
        }
        self.membership_recovered()?;
        if !self.is_leader() && self.read_lease_fence.active()? {
            return Err(invalid("campaign is inhibited by the read lease fence"));
        }
        if !self.is_leader() && self.startup_hold.active() {
            return Err(invalid("ordinary campaign is inhibited during startup"));
        }
        if !self.raw.raft.promotable() {
            return Err(invalid("local peer is not a committed voter"));
        }
        self.raw.campaign().map_err(invalid)
    }
    /// Request a local forced election, bypassing pre-vote and leader lease
    /// inhibition but not log freshness, voter eligibility, or quorum voting.
    /// Already leading is a no-op; an election already in progress is refused.
    pub fn force_campaign(&mut self) -> Result<(), RaftError> {
        self.healthy()?;
        if self.local_witness() {
            return Err(invalid("a witness cannot campaign"));
        }
        if self.required_application_checkpoint().is_some() {
            return Err(invalid(
                "application checkpoint required before campaigning",
            ));
        }
        self.membership_recovered()?;
        if self.is_leader() {
            return Ok(());
        }
        if self.read_lease_fence.active()? {
            return Err(invalid(
                "forced campaign is inhibited by the read lease fence",
            ));
        }
        if !self.raw.raft.promotable() {
            return Err(invalid("local peer is not a committed voter"));
        }
        if matches!(
            self.raw.raft.state,
            StateRole::Candidate | StateRole::PreCandidate
        ) {
            return Err(invalid("an election is already in progress"));
        }
        // Use the core's guarded handoff-election path, including its check
        // for committed configuration changes awaiting application.
        self.raw
            .raft
            .step(Message {
                from: self.options.node_id,
                to: self.options.node_id,
                msg_type: MessageType::MsgTimeoutNow as i32,
                ..Default::default()
            })
            .map_err(invalid)
    }

    /// Report a failed outbound delivery locally. This can reset optimistic
    /// replication to probing; it never acknowledges a log entry or a vote.
    /// Continue normal inputs and Ready processing to produce retry packets.
    pub fn report_unreachable(&mut self, target: u64) -> Result<(), RaftError> {
        self.healthy()?;
        self.membership_recovered()?;
        let membership = self.membership();
        if target == self.options.node_id
            || target == 0
            || (!membership.voters.contains(&target)
                && !membership.outgoing_voters.contains(&target)
                && !membership.learners.contains(&target)
                && !membership.next_learners.contains(&target))
        {
            return Err(invalid(
                "delivery failure requires another committed member",
            ));
        }
        self.raw.report_unreachable(target);
        self.stream.retry_failed_delivery(target);
        Ok(())
    }

    /// Request transfer to another committed voter. Acceptance is not completion:
    /// process Ready and deliver packets until the target wins its election.
    /// The core catches up the target. Incomplete transfers expire after the
    /// configured handoff timeout, or the core's election timeout by default.
    /// Proposals may be refused while transfer is pending.
    pub fn transfer_leadership(&mut self, target: u64) -> Result<(), RaftError> {
        self.healthy()?;
        self.membership_recovered()?;
        if !self.is_leader() {
            return Err(RaftError::NotLeader(self.options.node_id));
        }
        let membership = self.membership();
        if target == self.options.node_id
            || target == 0
            || (!membership.voters.contains(&target)
                && !membership.outgoing_voters.contains(&target))
            || self.witness_node(target)
            || membership.learners.contains(&target)
            || membership.next_learners.contains(&target)
        {
            return Err(invalid(
                "leadership transfer requires another committed voter",
            ));
        }
        let previous = self.raw.raft.lead_transferee;
        let election_elapsed = self.raw.raft.election_elapsed;
        self.raw.transfer_leader(target);
        if self.transfer_timeout_tick.is_some() {
            // A new handoff must not restart the independent quorum-check clock.
            self.raw.raft.election_elapsed = election_elapsed;
            if previous != Some(target)
                || self
                    .transfer_clock
                    .as_ref()
                    .is_none_or(|clock| clock.term != self.term() || clock.target != target)
            {
                self.transfer_clock = Some(TransferClock {
                    term: self.term(),
                    target,
                    elapsed: 0,
                });
            }
        }
        Ok(())
    }

    /// The committed voter a leadership transfer would hand over to with the least catch-up:
    /// the one whose log the leader knows to match furthest, among voters it has heard from
    /// recently. Ties go to the lowest node id, so the choice is deterministic. `None` when this
    /// peer is not the leader or no other voter has been heard from. Learners and the leader
    /// itself are never candidates.
    pub fn closest_follower(&self) -> Option<u64> {
        if self.healthy().is_err() || !self.is_leader() {
            return None;
        }
        let membership = self.membership();
        let progress = self.raw.raft.prs();
        membership
            .voters
            .iter()
            .copied()
            .filter(|id| {
                *id != self.options.node_id
                    && !self.witness_node(*id)
                    && !membership.learners.contains(id)
                    && !membership.next_learners.contains(id)
            })
            .filter_map(|id| progress.get(id).map(|p| (id, p)))
            .filter(|(id, p)| self.replica_recent(*id, true, p.recent_active))
            .max_by_key(|(id, p)| (p.matched, std::cmp::Reverse(*id)))
            .map(|(id, _)| id)
    }

    /// Request transfer to the voter `closest_follower` names, and return it. Everything
    /// `transfer_leadership` says about acceptance, completion and timeouts applies. Refused when
    /// there is no such voter, rather than falling back to a voter that has not been heard from.
    pub fn transfer_leadership_to_closest(&mut self) -> Result<u64, RaftError> {
        self.healthy()?;
        self.membership_recovered()?;
        if !self.is_leader() {
            return Err(RaftError::NotLeader(self.options.node_id));
        }
        let target = self
            .closest_follower()
            .ok_or_else(|| invalid("no recently active voter to transfer leadership to"))?;
        self.transfer_leadership(target)?;
        Ok(target)
    }

    fn require_proposal_term(&self, expected_term: u64) -> Result<(), RaftError> {
        self.healthy()?;
        if !self.is_leader() {
            return Err(RaftError::NotLeader(self.options.node_id));
        }
        if expected_term != self.term() {
            return Err(invalid(format!(
                "expected term {} does not match current term {}",
                expected_term,
                self.term()
            )));
        }
        Ok(())
    }

    /// Admit a value only while leading in exactly the caller's expected term.
    /// A rejected fence allocates no position. Acceptance is not commitment.
    pub fn propose_in_term(
        &mut self,
        expected_term: u64,
        payload: Vec<u8>,
    ) -> Result<LogId, RaftError> {
        self.require_proposal_term(expected_term)?;
        self.propose(payload)
    }

    /// Admit an entire batch only while leading in the expected term.
    /// The term check and admission run on the same exclusive peer worker.
    /// All ordinary batch limits and uncommitted-byte limits still apply.
    pub fn propose_batch_in_term(
        &mut self,
        expected_term: u64,
        payloads: Vec<Vec<u8>>,
    ) -> Result<Vec<LogId>, RaftError> {
        self.require_proposal_term(expected_term)?;
        self.propose_batch(payloads)
    }

    /// Acceptance allocates a log position; it does not mean the proposal committed.
    pub fn propose(&mut self, payload: Vec<u8>) -> Result<LogId, RaftError> {
        self.propose_with_options(PeerProposalOptions::default(), payload)
    }
    /// Admit a value with an optional term fence and durable command semantics.
    /// Acceptance still allocates a position; it is not a commit acknowledgment.
    pub fn propose_with_options(
        &mut self,
        options: PeerProposalOptions,
        payload: Vec<u8>,
    ) -> Result<LogId, RaftError> {
        if let Some(term) = options.expected_term {
            self.require_proposal_term(term)?;
        }
        self.healthy()?;
        if !self.is_leader() {
            return Err(RaftError::NotLeader(self.options.node_id));
        }
        if self.store.cache.enabled()
            && self
                .store
                .cache
                .busy(self.store.memory.rl().hard_state().commit)
        {
            return Err(busy("durable log cache is waiting for commitment"));
        }
        if payload.is_empty() || payload.len() > 4 * 1024 * 1024 {
            return Err(invalid("peer proposal must contain 1..4 MiB"));
        }
        if self.raw.raft.lead_transferee.is_some() {
            return Err(busy("leadership transfer is in progress"));
        }
        let before = self.raw.raft.raft_log.last_index();
        let context = options.context();
        let raft = &mut self.raw.raft;
        // The core merges into the first queued append for each destination.
        // Only enable this for a proposal that extends every queued append by
        // one entry. Reserve room for its entry metadata and a larger commit
        // index in addition to the payload and context.
        let added_bytes = payload.len() + context.len() + 64;
        let fits_queued_appends = !raft.msgs.is_empty()
            && raft.msgs.iter().all(|message| {
                message.get_msg_type() == MessageType::MsgAppend
                    && message.term == raft.term
                    && message
                        .entries
                        .last()
                        .is_some_and(|entry| entry.index == before)
                    && message.encoded_len() + added_bytes <= self.append_batch_limit
            });
        // The initial append pauses each follower in Probe. Its packets are
        // still local, so extend the unsent election append without opening a
        // second probe or changing follower progress.
        let extend_election_append = fits_queued_appends
            && raft.msgs.iter().all(|message| {
                message.entries.last().is_some_and(|entry| {
                    entry.term == raft.term
                        && entry.get_entry_type() == EntryType::EntryNormal
                        && entry.data.is_empty()
                }) && raft.prs().get(message.to).is_some_and(|progress| {
                    progress.state == ProgressState::Probe
                        && progress.is_paused()
                        && progress.next_idx.checked_sub(1) == Some(message.index)
                })
            });
        let batch = fits_queued_appends
            && !extend_election_append
            && raft.msgs.iter().all(|message| {
                raft.prs()
                    .get(message.to)
                    .is_some_and(|progress| progress.next_idx.checked_sub(1) == Some(before))
            });
        let queued_appends = raft.msgs.len();
        if batch {
            raft.set_batch_append(true);
        }
        let result = self.raw.propose(context, payload);
        if batch {
            self.raw.raft.set_batch_append(false);
        }
        result.map_err(|error| self.refused_proposal(error, added_bytes))?;
        let index = self.raw.raft.raft_log.last_index();
        if index == before {
            return Err(invalid("peer proposal was not admitted"));
        }
        let raft = &mut self.raw.raft;
        let unstable = raft.raft_log.unstable_entries();
        let admitted = &unstable[unstable.len() - 1..];
        self.store.cache.admit(admitted);
        if extend_election_append {
            let entry = admitted[0].clone();
            for message in &mut raft.msgs[..queued_appends] {
                message.entries.push(entry.clone());
            }
        }
        Ok(LogId {
            term: self.raw.raft.term,
            index,
        })
    }
    /// Submit up to 1024 nonempty values, totaling at most 4 MiB, in one core proposal.
    /// Returned positions are contiguous admissions, not commit acknowledgments.
    pub fn propose_batch(&mut self, payloads: Vec<Vec<u8>>) -> Result<Vec<LogId>, RaftError> {
        self.propose_batch_with_options(PeerProposalOptions::default(), payloads)
    }
    /// Admit one bounded batch under the same term and command settings.
    pub fn propose_batch_with_options(
        &mut self,
        options: PeerProposalOptions,
        payloads: Vec<Vec<u8>>,
    ) -> Result<Vec<LogId>, RaftError> {
        if let Some(term) = options.expected_term {
            self.require_proposal_term(term)?;
        }
        self.healthy()?;
        if !self.is_leader() {
            return Err(RaftError::NotLeader(self.options.node_id));
        }
        if self.store.cache.enabled()
            && self
                .store
                .cache
                .busy(self.store.memory.rl().hard_state().commit)
        {
            return Err(busy("durable log cache is waiting for commitment"));
        }
        if payloads.is_empty() || payloads.len() > 1024 {
            return Err(invalid("peer proposal batch must contain 1..1024 entries"));
        }
        let total = payloads.iter().try_fold(0usize, |size, payload| {
            if payload.is_empty() {
                None
            } else {
                size.checked_add(payload.len())
            }
        });
        if !matches!(total, Some(size) if size <= 4 * 1024 * 1024) {
            return Err(invalid(
                "peer proposal batch must contain nonempty values totaling at most 4 MiB",
            ));
        }
        if self.raw.raft.lead_transferee.is_some() {
            return Err(busy("leadership transfer is in progress"));
        }
        let before = self.raw.raft.raft_log.last_index();
        let last = before
            .checked_add(payloads.len() as u64)
            .ok_or_else(|| invalid("peer proposal index exceeds limit"))?;
        let batch_bytes = payloads.iter().map(Vec::len).sum::<usize>();
        let entries = payloads
            .into_iter()
            .map(|data| Entry {
                data,
                context: options.context(),
                ..Default::default()
            })
            .collect();
        self.raw
            .raft
            .step(Message {
                from: self.options.node_id,
                msg_type: MessageType::MsgPropose as i32,
                entries,
                ..Default::default()
            })
            .map_err(|error| self.refused_proposal(error, batch_bytes))?;
        if self.raw.raft.raft_log.last_index() != last {
            return Err(invalid("peer proposal batch was not admitted"));
        }
        let unstable = self.raw.raft.raft_log.unstable_entries();
        self.store
            .cache
            .admit(&unstable[unstable.len() - (last - before) as usize..]);
        Ok((before + 1..=last)
            .map(|index| LogId {
                term: self.raw.raft.term,
                index,
            })
            .collect())
    }

    /// Atomically replace durable history through the applied index with an
    /// application checkpoint. The caller must capture these exact applied bytes
    /// on its exclusive application worker. Uncommitted suffix entries survive.
    /// Use process_ready_with_snapshot after checkpointing, including on reopen.
    pub fn checkpoint(&mut self, data: Vec<u8>) -> Result<(), RaftError> {
        if data.len() > MAX_CHECKPOINT_BYTES {
            return Err(invalid("inline checkpoint exceeds size bound"));
        }
        self.checkpoint_payload(data, None)
    }
    /// Reserve the current settled application position for background capture.
    /// Snapshot application state before allowing further application mutations.
    pub fn prepare_checkpoint(&self) -> Result<CheckpointCapture, RaftError> {
        self.healthy()?;
        if self.has_ready()
            || !self.application_settled()
            || !self.pending_reads.is_empty()
            || self.pending_restore.is_some()
            || self.applied_index() == 0
        {
            return Err(invalid("checkpoint capture requires settled applied state"));
        }
        let index = self.applied_index();
        Ok(CheckpointCapture {
            promotion_policy: self.membership_policy(),
            configuration: self
                .store
                .initial_state()
                .map_err(storage_error)?
                .conf_state,
            position: LogId {
                index,
                term: self.store.term(index).map_err(storage_error)?,
            },
            directory: self.store.payload_directory.clone(),
            lock: Arc::clone(&self.journal._lock),
            applied_bytes: self.checkpoint_policy.total(),
            _request: None,
        })
    }
    /// Admit one threshold-triggered capture when application state is settled.
    /// Poll after Ready or on a bounded host timer. Freeze the application image
    /// at the ticket's position before moving capture I/O to a worker.
    /// Dropping failed or abandoned work permits another request. Manual capture
    /// requests remain independent; no capture worker is started by this call.
    pub fn prepare_checkpoint_if_due(&mut self) -> Result<Option<CheckpointCapture>, RaftError> {
        self.healthy()?;
        if !self.checkpoint_policy.due()
            || !self.application_settled()
            || self.has_ready()
            || !self.pending_reads.is_empty()
            || self.pending_restore.is_some()
            || self.recovering_membership
            || self.applied_index() == 0
        {
            return Ok(None);
        }
        let mut capture = self.prepare_checkpoint()?;
        capture._request = Some(self.checkpoint_policy.requested(capture.position.index));
        Ok(Some(capture))
    }
    /// Publish a worker result while preserving every entry after its position.
    /// Returns false if a newer checkpoint already superseded it. A busy peer
    /// returns an error; retain the result and retry after draining ready work.
    /// WAL replacement and sync still run on the caller; payload I/O does not.
    pub fn install_checkpoint(&mut self, prepared: &PreparedCheckpoint) -> Result<bool, RaftError> {
        self.healthy()?;
        if !Arc::ptr_eq(&prepared.ticket.lock, &self.journal._lock) {
            return Err(invalid("checkpoint belongs to another open peer"));
        }
        let id = prepared.position();
        if id.index < self.store.first_index().map_err(storage_error)? {
            return Ok(false);
        }
        if id.index > self.applied_index()
            || self.store.term(id.index).map_err(storage_error)? != id.term
        {
            return Err(invalid(
                "checkpoint position no longer matches applied history",
            ));
        }
        self.checkpoint_payload_at(
            Vec::new(),
            Some(Arc::clone(&prepared.payload)),
            id.index,
            Some((
                prepared.ticket.configuration.clone(),
                prepared.ticket.promotion_policy.clone(),
            )),
            prepared.ticket.applied_bytes,
        )?;
        Ok(true)
    }
    /// Capture a complete payload through a bounded buffer. The reader must end at length.
    /// Upgrade all peers and use the streaming restore callback before enabling this format.
    pub fn checkpoint_from_reader(
        &mut self,
        reader: &mut dyn Read,
        length: u64,
    ) -> Result<(), RaftError> {
        self.healthy()?;
        let payload =
            checkpoint_file::Blob::capture(&self.store.payload_directory, reader, length)?;
        self.checkpoint_payload(Vec::new(), Some(payload))
    }
    fn checkpoint_payload(
        &mut self,
        data: Vec<u8>,
        payload: Option<Arc<checkpoint_file::Blob>>,
    ) -> Result<(), RaftError> {
        self.checkpoint_payload_at(
            data,
            payload,
            self.applied_index(),
            None,
            self.checkpoint_policy.total(),
        )
    }
    fn checkpoint_payload_at(
        &mut self,
        data: Vec<u8>,
        payload: Option<Arc<checkpoint_file::Blob>>,
        index: u64,
        configuration: Option<(ConfState, Vec<u8>)>,
        applied_bytes: u128,
    ) -> Result<(), RaftError> {
        self.checkpoint_payload_at_inner(data, payload, index, configuration, applied_bytes, false)
    }
    fn checkpoint_payload_at_inner(
        &mut self,
        data: Vec<u8>,
        payload: Option<Arc<checkpoint_file::Blob>>,
        index: u64,
        configuration: Option<(ConfState, Vec<u8>)>,
        applied_bytes: u128,
        defer_if_busy: bool,
    ) -> Result<(), RaftError> {
        self.healthy()?;
        if data.len() > MAX_CHECKPOINT_BYTES
            || !self.application_settled()
            || self.has_ready()
            || !self.pending_reads.is_empty()
            || self.pending_restore.is_some()
            || self.applied_index() == 0
        {
            // A deadline can become Ready after an automatic eligibility check.
            // No publication has started: keep the growth budget due and retry.
            if defer_if_busy && data.len() <= MAX_CHECKPOINT_BYTES {
                return Ok(());
            }
            return Err(invalid(
                "checkpoint requires a settled applied state within the snapshot bound",
            ));
        }
        let (configuration, promotion_policy) = configuration.unwrap_or_else(|| {
            (
                self.store
                    .initial_state()
                    .expect("memory configuration")
                    .conf_state,
                self.membership_policy(),
            )
        });
        let snapshot = Arc::new(Snapshot {
            data,
            metadata: Some(SnapshotMetadata {
                index,
                term: self.store.term(index).map_err(storage_error)?,
                conf_state: Some(configuration),
            }),
        });
        validate_snapshot_for(&snapshot, &self.options.voters, &self.store.permitted)?;
        let deferred = is_deferred_snapshot(&snapshot.data);
        let first = self.store.first_index().map_err(storage_error)?;
        // A real checkpoint may take the place of a deferred one at the same index: both stand for
        // the log up to it, and this is how the host answers `snapshot_wanted()`.
        let replaces_marker = !deferred
            && first.checked_sub(1) == Some(index)
            && self
                .store
                .checkpoint
                .lock()
                .unwrap()
                .as_ref()
                .is_some_and(|snapshot| is_deferred_snapshot(&snapshot.data));
        if index < first && !replaces_marker {
            return Err(invalid("applied state is already checkpointed"));
        }
        let last = self.store.last_index().map_err(storage_error)?;
        // Nothing follows the checkpoint when it is at the last index. Asking the core storage for
        // that empty range is not safe once it holds no entries at all: it reads the first entry
        // before looking at the range.
        let suffix = if index >= last {
            Vec::new()
        } else {
            self.store
                .entries(
                    index + 1,
                    last + 1,
                    None,
                    raft_core::GetEntriesContext::empty(false),
                )
                .map_err(storage_error)?
        };
        let hs = self
            .store
            .initial_state()
            .map_err(storage_error)?
            .hard_state;
        let current_configuration = self
            .store
            .initial_state()
            .map_err(storage_error)?
            .conf_state;
        let snapshot_wire: prost::bytes::Bytes = snapshot.encode_to_vec().into();
        let result = self
            .journal
            .rewrite(
                &self.options,
                &snapshot,
                snapshot_wire.clone(),
                &hs,
                &suffix,
                payload.as_deref(),
                &promotion_policy,
            )
            .and_then(|()| {
                *self.store.journal_reader.lock().unwrap() = self.journal.file.reader_source();
                let mut record = batch(&self.options, None, &[]);
                record.durable_commands = suffix.iter().any(commands::is_command);
                record.version = 2;
                record.snapshot = snapshot_wire;
                record.promotion_policy = promotion_policy.clone();
                if let Some(payload) = &payload {
                    record.version = 4;
                    record.payload_manifest = payload.manifest.encode_to_vec();
                }
                install_local(&self.store, &record, snapshot, payload.clone(), &suffix, hs)?;
                self.store.wl().set_conf_state(current_configuration);
                self.store
                    .refresh_cache(&self.options, self.journal.length, true)?;
                Ok(())
            });
        if let Err(error) = &result {
            self.fence(error);
        } else if !deferred {
            // A trim is not an application image, so it neither resets the byte policy that
            // schedules real checkpoints nor answers a follower that is waiting for one.
            self.checkpoint_policy.published(index, applied_bytes);
            self.store
                .snapshot_wanted
                .store(false, std::sync::atomic::Ordering::Relaxed);
        }
        result
    }
    /// Start a quorum-confirmed read without appending an application entry.
    /// Admission is bounded by max_pending_reads, including confirmed tokens.
    /// After a caller timeout, keep polling or explicitly cancel its token.
    /// The token is local to this open peer and is not a durable identifier.
    pub fn begin_read(&mut self) -> Result<u64, RaftError> {
        self.healthy()?;
        self.expire_read_deadlines()?;
        if !self.is_leader() {
            return Err(RaftError::NotLeader(self.options.node_id));
        }
        let term = self.term();
        if self
            .pending_reads
            .first_key_value()
            .is_some_and(|(_, read)| read.term != term)
        {
            self.pending_reads.clear();
            self.deferred_reads.clear();
        }
        if self.pending_reads.len() >= self.read_limit {
            return Err(busy("peer read admission limit reached"));
        }
        self.read_sequence = self
            .read_sequence
            .checked_add(1)
            .ok_or_else(|| invalid("peer read sequence exhausted"))?;
        let read = PendingRead {
            token: self.read_sequence,
            term: self.term(),
            index: None,
            deadline: None,
        };
        self.pending_reads.insert(read.token, read);
        self.deferred_reads.push_back(self.read_sequence);
        if !self.batch_read_dispatch() {
            self.dispatch_deferred_reads()?;
        }
        Ok(self.read_sequence)
    }

    fn batch_read_dispatch(&self) -> bool {
        self.read_limit > 1
            && !self.raw.raft.prs().is_singleton()
            && self.raw.raft.read_only.option == ReadOnlyOption::Safe
    }

    fn dispatch_deferred_reads(&mut self) -> Result<(), RaftError> {
        if self.deferred_reads.is_empty() || !self.is_leader() {
            return Ok(());
        }
        let term = self.term();
        if self
            .raw
            .raft
            .raft_log
            .term(self.raw.raft.raft_log.committed)
            .map_err(storage_error)?
            != term
        {
            return Ok(());
        }
        // The core drops read requests until this term has committed. Keep
        // their admission order locally until the core can retain them.
        let batch = self.batch_read_dispatch();
        let mut broadcast = false;
        while let Some(token) = self.deferred_reads.pop_front() {
            if let Some(read) = self
                .pending_reads
                .get(&token)
                .filter(|read| read.term == term)
            {
                let context = read.context().to_vec();
                if batch {
                    // Register each independent token in quorum order before
                    // sending the heartbeat for the newest token.
                    let mut message = Message::default();
                    message.set_msg_type(MessageType::MsgReadIndex);
                    message.set_entries(vec![Entry {
                        data: context,
                        ..Entry::default()
                    }]);
                    let raft = &mut self.raw.raft;
                    let committed = raft.raft_log.committed;
                    let local = raft.id;
                    raft.read_only.add_request(committed, message, local);
                    broadcast = true;
                } else {
                    self.raw.read_index(context);
                }
            }
        }
        if broadcast {
            self.raw.raft.bcast_heartbeat();
        }
        Ok(())
    }
    /// Cancel only the matching local read. False leaves all other reads intact.
    /// Already delivered packets cannot be recalled; their old contexts cannot
    /// confirm a later token. No application entry or WAL record is appended.
    pub fn cancel_read(&mut self, token: u64) -> Result<bool, RaftError> {
        self.healthy()?;
        let Some(read) = self.pending_reads.remove(&token) else {
            return Ok(false);
        };
        self.deferred_reads.retain(|queued| *queued != token);
        let context = read.context();
        let core = &mut self.raw.raft;
        core.read_only.pending_read_index.remove(context.as_slice());
        core.read_only
            .read_index_queue
            .retain(|queued| queued != &context);
        core.read_states
            .retain(|ready| ready.request_ctx != context);
        for message in &mut core.msgs {
            if message.get_msg_type() == MessageType::MsgHeartbeat && message.context == context {
                message.context.clear();
            }
        }
        self.coalesce_read_heartbeats(false);
        Ok(true)
    }

    fn coalesce_read_heartbeats(&mut self, include_reads: bool) {
        // Preserve liveness and the latest commit position without retaining
        // redundant heartbeats. The core can confirm earlier reads from the
        // newest context; cancellation alone preserves other live contexts.
        let seen = &mut self.read_heartbeat_routes;
        seen.clear();
        let core = &mut self.raw.raft;
        core.msgs.reverse();
        core.msgs.retain(|message| {
            message.get_msg_type() != MessageType::MsgHeartbeat
                || (!include_reads && !message.context.is_empty())
                || seen.insert((message.from, message.to, message.term))
        });
        core.msgs.reverse();
        if include_reads && core.state == StateRole::Leader {
            if let Some(context) = core.read_only.last_pending_request_ctx() {
                let term = core.term;
                for message in &mut core.msgs {
                    if message.get_msg_type() == MessageType::MsgHeartbeat && message.term == term {
                        message.context.clone_from(&context);
                    }
                }
            }
        }
    }

    /// True consumes a quorum confirmation whose index has applied locally.
    /// Process and deliver Ready packets between polls. A lost leadership term
    /// invalidates the token; a local clock or an old confirmation cannot serve it.
    pub fn poll_read(&mut self, token: u64) -> Result<bool, RaftError> {
        self.healthy()?;
        let read = self
            .pending_reads
            .get(&token)
            .ok_or_else(|| invalid("unknown peer read token"))?;
        if !self.is_leader() || read.term != self.term() {
            self.pending_reads.clear();
            self.deferred_reads.clear();
            return Err(RaftError::NotLeader(self.options.node_id));
        }
        if read
            .index
            .is_some_and(|index| index <= self.applied_index())
        {
            self.pending_reads.remove(&token);
            Ok(true)
        } else {
            Ok(false)
        }
    }
    pub fn step(&mut self, bytes: &[u8]) -> Result<(), RaftError> {
        self.step_packet(bytes, None)
    }

    /// Process an owned transport frame. Checkpoint fragments can reuse the
    /// frame's payload allocation while writing the received bytes to storage.
    pub fn step_owned(&mut self, bytes: Vec<u8>) -> Result<(), RaftError> {
        let bytes = prost::bytes::Bytes::from(bytes);
        self.step_packet(bytes.as_ref(), Some(&bytes))
    }

    /// Process a transport frame and return its storage to the caller, including
    /// when validation fails. The frame contents remain available until the
    /// caller overwrites them for another receive.
    pub fn step_reusing_buffer(&mut self, frame: &mut Vec<u8>) -> Result<(), RaftError> {
        let bytes = prost::bytes::Bytes::from(std::mem::take(frame));
        let result = self.step_packet(bytes.as_ref(), Some(&bytes));
        *frame = Vec::from(bytes);
        result
    }

    fn step_packet(
        &mut self,
        bytes: &[u8],
        owned: Option<&prost::bytes::Bytes>,
    ) -> Result<(), RaftError> {
        self.healthy()?;
        self.membership_recovered()?;
        if bytes.len() > LIMIT {
            return Err(invalid("peer packet exceeds size limit"));
        }
        let (version, group, original_message) = self.decode_witness_input(bytes)?;
        if version == read_lease_fence::PACKET_VERSION && group == self.options.group_id {
            return self.step_read_lease(original_message);
        }
        if !matches!(version, 1..=7) || group != self.options.group_id {
            return Err(invalid("peer packet identity or encoding mismatch"));
        }
        if matches!(version, 2 | 3 | 5 | 6) {
            let part = if let Some(owned) = owned {
                snapshot_stream::Fragment::decode(owned.slice_ref(original_message))
            } else {
                snapshot_stream::Fragment::decode(original_message)
            }
            .map_err(invalid)?;
            if part.file_backed != matches!(version, 3 | 6)
                || part.promotion_policy != (version >= 5)
            {
                return Err(invalid("checkpoint transfer format mismatch"));
            }
            let mut routing = self.options.clone();
            if !self.store.permitted.is_empty() {
                routing.voters = self.store.permitted.clone();
            }
            part.validate(&routing, self.term())?;
            if !part.ack && self.witness_node(part.from) {
                return Err(invalid("a witness cannot send checkpoint data"));
            }
            if !part.matches_canonical_encoding(original_message) {
                return Err(invalid("noncanonical checkpoint fragment"));
            }
            if part.ack {
                let responsive = self.replica_contacts.is_some()
                    && self.stream.acknowledges_active_transfer(&part);
                if self.stream.acknowledge(&part) {
                    // Transport completion only unpauses probing. It never
                    // advances the follower match index or commits an entry.
                    self.raw
                        .report_snapshot(part.from, raft_core::SnapshotStatus::Finish);
                } else if self.leader_id() == Some(part.from) && self.term() == part.term {
                    self.stream.receive_probe(&part);
                }
                if responsive {
                    self.note_replica_response(part.from, part.term);
                }
                return Ok(());
            }
            let from = part.from;
            let term = part.term;
            if let Some(message) = self.stream.receive(part, &self.options.voters)? {
                self.accept_received_checkpoint(message)?;
            } else {
                // Keep the recognized sender's term and election timer current
                // while its checkpoint travels through bounded transport frames.
                self.raw
                    .step(Message {
                        from,
                        to: self.options.node_id,
                        term,
                        msg_type: MessageType::MsgHeartbeat as i32,
                        ..Default::default()
                    })
                    .map_err(invalid)?;
            }
            self.align_replica_contacts();
            return Ok(());
        }
        let entry_count = canonical_message_entry_count(original_message).unwrap_or(0);
        let mut message = Message {
            entries: Vec::with_capacity(entry_count),
            ..Default::default()
        };
        if let Some(owned) = owned {
            // Let the protobuf decoder slice the input before copying data
            // into the entry buffers owned by the consensus core.
            message.merge(owned.slice_ref(original_message))
        } else {
            message.merge(original_message)
        }
        .map_err(invalid)?;
        let canonical = if message.snapshot.is_none() {
            exact_message_without_snapshot(&message, original_message, &mut self.receive_metadata)
        } else {
            // A complete snapshot can be large. Keep its encoding scratch local.
            exact_encoding(&message, original_message, &mut Vec::new())
        };
        if !canonical {
            return Err(invalid("noncanonical peer message"));
        }
        if (version == 7) != message.entries.iter().any(commands::is_command) {
            return Err(invalid("command entries require an extended append packet"));
        }
        if version == 4
            && (message.get_msg_type() != MessageType::MsgSnapshot || message.context.is_empty())
        {
            return Err(invalid("automatic learner checkpoint format mismatch"));
        }
        if version == 1
            && message.get_msg_type() == MessageType::MsgSnapshot
            && !message.context.is_empty()
        {
            return Err(invalid("checkpoint policy requires an extended packet"));
        }
        self.step_message(message, true)
    }
    fn accept_received_checkpoint(&mut self, message: Message) -> Result<(), RaftError> {
        let payload = self.stream.received_payload.take();
        let meta = message.get_snapshot().get_metadata();
        let position = LogId {
            index: meta.index,
            term: meta.term,
        };
        let may_install = self.may_install_checkpoint(&message);
        self.step_message(message, false)?;
        if let Some(payload) = payload {
            if may_install && self.accepted_checkpoint(&position) {
                self.incoming_payload = Some((position, payload));
            }
        }
        Ok(())
    }
    fn accepted_checkpoint(&self, position: &LogId) -> bool {
        self.raw
            .raft
            .raft_log
            .unstable_snapshot()
            .as_ref()
            .is_some_and(|snapshot| {
                let meta = snapshot.get_metadata();
                meta.index == position.index && meta.term == position.term
            })
    }
    fn may_install_checkpoint(&self, message: &Message) -> bool {
        let index = message.get_snapshot().get_metadata().index;
        message.term >= self.term()
            && (index > self.commit_index()
                || (self.raw.raft.pending_request_snapshot != 0 && index == self.commit_index()))
    }
    fn step_message(&mut self, message: Message, charge_snapshot: bool) -> Result<(), RaftError> {
        let kind = message.get_msg_type();
        let allowed = matches!(
            kind,
            MessageType::MsgAppend
                | MessageType::MsgAppendResponse
                | MessageType::MsgRequestVote
                | MessageType::MsgRequestVoteResponse
                | MessageType::MsgHeartbeat
                | MessageType::MsgHeartbeatResponse
                | MessageType::MsgRequestPreVote
                | MessageType::MsgRequestPreVoteResponse
                | MessageType::MsgSnapshot
                | MessageType::MsgTimeoutNow
        );
        if !allowed || message.term == 0 || message.term == u64::MAX || message.index == u64::MAX {
            return Err(invalid("unsupported or malformed peer message"));
        }
        if message.to != self.options.node_id
            || message.from == self.options.node_id
            || !if self.store.permitted.is_empty() {
                &self.options.voters
            } else {
                &self.store.permitted
            }
            .contains(&message.from)
            || raft_core::raw_node::is_local_msg(kind)
            || matches!(
                kind,
                MessageType::MsgPropose | MessageType::MsgTransferLeader
            )
        {
            return Err(invalid("peer packet is not valid for this runtime"));
        }
        if (message.snapshot.is_some() && kind != MessageType::MsgSnapshot)
            || (kind != MessageType::MsgAppend && !message.entries.is_empty())
        {
            return Err(invalid("unexpected peer message payload"));
        }
        if self.witness_node(message.from)
            && matches!(
                kind,
                MessageType::MsgAppend
                    | MessageType::MsgHeartbeat
                    | MessageType::MsgSnapshot
                    | MessageType::MsgRequestVote
                    | MessageType::MsgRequestPreVote
            )
        {
            return Err(invalid("a witness cannot act as a leader or candidate"));
        }
        if self.store.witness_identity.is_some()
            && message.entries.iter().any(|entry| {
                !witness_wire::valid_entry_role(
                    &self.store.witness_identity,
                    entry.entry_type,
                    &entry.data,
                    &entry.context,
                )
            })
        {
            return Err(invalid(
                "ordinary witness entries must contain metadata only",
            ));
        }
        if kind == MessageType::MsgTimeoutNow
            && (self.leader_id() != Some(message.from) || message.term != self.term())
        {
            return Err(invalid(
                "transfer timeout must come from the current leader and term",
            ));
        }
        if kind == MessageType::MsgTimeoutNow && self.required_application_checkpoint().is_some() {
            return Err(invalid(
                "application checkpoint required before leadership transfer",
            ));
        }
        if kind == MessageType::MsgTimeoutNow && self.local_witness() {
            return Ok(());
        }
        if kind == MessageType::MsgSnapshot {
            let snapshot = message
                .snapshot
                .as_ref()
                .ok_or_else(|| invalid("missing peer snapshot"))?;
            validate_snapshot_for(snapshot, &self.options.voters, &self.store.permitted)?;
            let policy = membership_roles::decode(
                &message.context,
                snapshot.get_metadata().get_conf_state(),
                &self.store.permitted,
                &self.store.witness_identity,
            )?;
            if self.may_install_checkpoint(&message) {
                if let (Some(previous), Some(next)) = (&self.roles, &policy.roles) {
                    if !next.extends(previous) {
                        return Err(invalid(
                            "checkpoint discards committed replica role history",
                        ));
                    }
                }
            }
            if snapshot.get_metadata().term > message.term {
                return Err(invalid("snapshot term exceeds sender term"));
            }
            if charge_snapshot
                && self.may_install_checkpoint(&message)
                && !self.stream.admit_inline(&message)?
            {
                self.raw
                    .step(Message {
                        from: message.from,
                        to: message.to,
                        term: message.term,
                        msg_type: MessageType::MsgHeartbeat as i32,
                        ..Default::default()
                    })
                    .map_err(invalid)?;
                self.align_replica_contacts();
                return self.store.cache.check();
            }
        }
        // Heartbeats carry no entries. A valid leader caps their commit at this
        // voter's acknowledged log position. The core assumes that invariant.
        // Include unstable entries received before process_ready persists them.
        if kind == MessageType::MsgHeartbeat && message.commit > self.raw.raft.raft_log.last_index()
        {
            return Err(invalid("heartbeat commit exceeds local log"));
        }
        for entry in message
            .entries
            .iter()
            .filter(|e| e.entry_type != EntryType::EntryNormal as i32)
        {
            membership::decode_change_for(
                entry,
                &self.store.permitted,
                &self.store.witness_identity,
            )?;
        }
        if !self.store.permitted.is_empty()
            && matches!(
                kind,
                MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
            )
        {
            let state = self.membership();
            if !state.voters.contains(&message.from)
                && !state.outgoing_voters.contains(&message.from)
            {
                return Err(invalid("vote request sender is not a committed voter"));
            }
        }
        let mut index = message.index;
        let mut term = message.log_term;
        for entry in &message.entries {
            index = index
                .checked_add(1)
                .ok_or_else(|| invalid("entry index overflow"))?;
            if entry.index != index
                || entry.index == u64::MAX
                || entry.term == 0
                || entry.term < term
                || entry.term > message.term
            {
                return Err(invalid("invalid peer entry sequence"));
            }
            term = entry.term;
        }
        if kind == MessageType::MsgAppendResponse
            && !message.reject
            && self
                .snapshot_flights
                .get(&message.from)
                .is_some_and(|(term, index, _)| message.term == *term && message.index >= *index)
        {
            let unchanged = self.raw.raft.state == StateRole::Leader
                && self
                    .raw
                    .raft
                    .prs()
                    .get(message.from)
                    .is_some_and(|progress| progress.matched >= message.index);
            self.snapshot_flights.remove(&message.from);
            self.stream.completed_send(message.from);
            if unchanged {
                self.raw
                    .report_snapshot(message.from, raft_core::SnapshotStatus::Finish);
                self.raw.ping();
            }
        }
        let incoming = (kind == MessageType::MsgSnapshot && self.may_install_checkpoint(&message))
            .then(|| {
                (
                    LogId {
                        index: message.get_snapshot().get_metadata().index,
                        term: message.get_snapshot().get_metadata().term,
                    },
                    message.context.clone(),
                )
            });
        if (matches!(
            kind,
            MessageType::MsgRequestVote
                | MessageType::MsgRequestPreVote
                | MessageType::MsgTimeoutNow
        ) && self.read_lease_fence.active()?)
            || self.suppress_startup_vote(&message)
        {
            return self.store.cache.check();
        }
        // The core refuses to campaign over a committed membership change it has not
        // applied, and the sender asks once. The request usually travels with the commit
        // that it depends on, so hold it until this peer has applied that far.
        if kind == MessageType::MsgTimeoutNow && self.membership_change_unapplied()? {
            self.held_handoff = Some(message);
            return self.store.cache.check();
        }
        self.retire_application_snapshot_request(&message);
        let response = matches!(
            kind,
            MessageType::MsgAppendResponse | MessageType::MsgHeartbeatResponse
        )
        .then_some((message.from, message.term));
        self.step_with_append_window(message)?;
        self.align_replica_contacts();
        if let Some((from, term)) = response {
            self.note_replica_response(from, term);
        }
        self.service_proposal_receipts();
        if let Some((position, policy)) = incoming {
            if self.accepted_checkpoint(&position) {
                self.incoming_promotions = Some((position, policy));
            }
        }
        self.service_campaign_receipts(false);
        self.settle_witness_commit();
        self.store.cache.check()
    }
    fn append_packets(
        &mut self,
        messages: Vec<Message>,
        output: &mut Vec<PeerPacket>,
    ) -> Result<(), RaftError> {
        if self.drain_through.is_some() {
            return Ok(());
        }
        for mut message in messages {
            let to = message.to;
            self.thin_witness_message(&mut message);
            if message.get_msg_type() == MessageType::MsgSnapshot {
                message.context = self.store.checkpoint_promotions.lock().unwrap().clone();
                self.snapshot_flights.insert(
                    to,
                    (message.term, message.get_snapshot().get_metadata().index, 0),
                );
                let payload = self.store.payload.lock().unwrap().clone();
                if let Some(payload) = payload {
                    let current = self
                        .store
                        .checkpoint
                        .lock()
                        .unwrap()
                        .clone()
                        .ok_or_else(|| storage_error("missing file checkpoint metadata"))?;
                    if current.get_metadata() != message.get_snapshot().get_metadata() {
                        return Err(storage_error(
                            "file checkpoint metadata changed during send",
                        ));
                    }
                    if !self.stream.start_file(message, payload)? {
                        self.raw
                            .report_snapshot(to, raft_core::SnapshotStatus::Failure);
                        self.snapshot_flights.remove(&to);
                    }
                    continue;
                }
                if message.get_snapshot().data.len() > INLINE_CHECKPOINT_BYTES
                    || self.stream.send_limited()
                    || self.stream.frame_all_sends
                {
                    if !self.stream.start(message)? {
                        self.raw
                            .report_snapshot(to, raft_core::SnapshotStatus::Failure);
                        self.snapshot_flights.remove(&to);
                    }
                    continue;
                }
            }
            output.push(PeerPacket {
                to,
                bytes: self.encode_witness_message(&message)?,
            });
        }
        Ok(())
    }
    /// Whether local Ready or application work can be attempted. Deferred entries
    /// keep this true; back off application retries when their resource is unavailable.
    /// This excludes
    /// in-flight host reads and checkpoint transfers, which still need completion polling.
    /// Expired append windows are Ready; fresh ones wait for a prefix or timer polling.
    pub fn has_ready(&self) -> bool {
        self.consensus_work_ready()
            || self.automatic_promotion_candidate().is_some()
            || (!self.failed
                && !self.stopped
                && self.drain_through.is_none()
                && self.stream.has_send_ready())
    }
    fn consensus_work_ready(&self) -> bool {
        !self.failed
            && !self.stopped
            && self.store.cache.check().is_ok()
            && ((self.pending_restore.is_some()
                && self
                    .apply_pipeline
                    .as_ref()
                    .is_none_or(|pipeline| !pipeline.active()))
                || self.raw.has_ready()
                || self.read_lease_fence.has_reply()
                || (!self.deferred_reads.is_empty()
                    && self.is_leader()
                    && self.raw.raft.commit_to_current_term())
                || (self.apply_pipeline.is_none()
                    && self.pending_apply > self.applied_index()
                    && !self.waiting_for_follower_commit_sync())
                || self.apply_pipeline.as_ref().is_some_and(|pipeline| {
                    pipeline.dirty()
                        || (self.pending_restore.is_none()
                            && pipeline.next(self.raw.raft.raft_log.applied).is_some())
                })
                || self.append_reorder.due()
                || self.read_deadline_due()
                || self.proposal_receipts_due()
                || self.campaign_receipts_due())
    }

    /// Persist before returning packets or applying committed entries. Empty payloads
    /// are election no-ops or witness metadata and still carry an application position. On restart the
    /// callback must rebuild a fresh application (or provide idempotent application).
    /// Any persistence or application failure permanently stops this peer instance.
    pub fn process_ready(
        &mut self,
        mut apply: impl FnMut(LogId, &[u8]) -> Result<(), RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        if let Err(error) = self.processing_allowed() {
            self.service_campaign_receipts(false);
            return Err(error);
        }
        self.process_ready_with_snapshot(&mut apply, |_, _| {
            Err(storage_error(
                "application snapshot restore callback required",
            ))
        })
    }
    /// Restore a durable or incoming checkpoint before applying its suffix. Both
    /// callbacks must rebuild the same application; failure stops the peer.
    pub fn process_ready_with_snapshot(
        &mut self,
        apply: impl FnMut(LogId, &[u8]) -> Result<(), RaftError>,
        mut restore: impl FnMut(LogId, &[u8]) -> Result<(), RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_ready_with_snapshot_reader(apply, |id, reader, length| {
            if length > MAX_CHECKPOINT_BYTES as u64 {
                return Err(storage_error(
                    "file checkpoint requires streaming restore callback",
                ));
            }
            let mut bytes = vec![0; length as usize];
            reader.read_exact(&mut bytes).map_err(|error| {
                if error.kind() == std::io::ErrorKind::UnexpectedEof {
                    storage_error("checkpoint payload truncated during restore")
                } else {
                    storage_error(error)
                }
            })?;
            restore(id, &bytes)
        })
    }
    /// Restore file or legacy checkpoints through a reader before applying the suffix.
    /// The callback must consume exactly length bytes; a failure stops this peer.
    pub fn process_ready_with_snapshot_reader(
        &mut self,
        mut apply: impl FnMut(LogId, &[u8]) -> Result<(), RaftError>,
        restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<(), RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_ready_retryable_with_snapshot_reader(
            |id, data| apply(id, data).map(|()| ApplyDecision::Applied),
            restore,
        )
    }

    /// Retry leaves the current entry and its suffix unapplied while durable
    /// consensus continues. Back off application retries but keep driving ticks,
    /// packets, and Ready. Successfully applied entries are not retried within this
    /// instance; reopening still requires a fresh or idempotent application.
    pub fn process_ready_retryable(
        &mut self,
        apply: impl FnMut(LogId, &[u8]) -> Result<ApplyDecision, RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_ready_retryable_with_snapshot_reader(apply, |_, _, _| {
            Err(storage_error(
                "application snapshot restore callback required",
            ))
        })
    }

    /// Retryable entry application with streaming checkpoint restoration.
    /// A successful restore supersedes deferred entries through its position;
    /// restore errors remain fatal and cannot request Retry.
    pub fn process_ready_retryable_with_snapshot_reader(
        &mut self,
        apply: impl FnMut(LogId, &[u8]) -> Result<ApplyDecision, RaftError>,
        mut restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<(), RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_ready_retryable_with_restore(apply, |id, reader, length| {
            restore(id, reader, length).map(|()| RestoreDecision::Restored)
        })
    }

    /// Retryable entries and checkpoint restoration. A restore Retry blocks all
    /// suffix application, but not durable consensus. Back off restore attempts
    /// while continuing ticks, packet delivery, and Ready processing.
    pub fn process_ready_retryable_with_restore(
        &mut self,
        mut apply: impl FnMut(LogId, &[u8]) -> Result<ApplyDecision, RaftError>,
        restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_application(
            |entries| {
                let mut progress = ApplyProgress {
                    consumed: 0,
                    error: None,
                };
                for entry in entries {
                    match apply(
                        LogId {
                            term: entry.term,
                            index: entry.index,
                        },
                        &entry.data,
                    ) {
                        Ok(ApplyDecision::Applied) => progress.consumed += 1,
                        Ok(ApplyDecision::Retry) => break,
                        Err(error) => {
                            progress.error = Some(error);
                            break;
                        }
                    }
                }
                progress
            },
            restore,
        )
    }

    /// Apply borrowed batches, returning the consumed prefix length in 0..=len.
    /// A shorter prefix defers its suffix. An error or an invalid length stops
    /// this peer; restart still requires a fresh or idempotent application.
    pub fn process_ready_batch(
        &mut self,
        apply: impl FnMut(ApplicationBatch<'_>) -> Result<usize, RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_ready_batch_with_snapshot_reader(apply, |_, _, _| {
            Err(storage_error(
                "application snapshot restore callback required",
            ))
        })
    }

    /// Batch application with streaming checkpoint restoration. Membership
    /// entries are applied internally between batches, in log order.
    pub fn process_ready_batch_with_snapshot_reader(
        &mut self,
        apply: impl FnMut(ApplicationBatch<'_>) -> Result<usize, RaftError>,
        mut restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<(), RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_ready_batch_with_restore(apply, |id, reader, length| {
            restore(id, reader, length).map(|()| RestoreDecision::Restored)
        })
    }

    /// Borrowed application batches with retryable checkpoint restoration.
    /// Restore errors remain fatal; only an explicit Retry defers the image.
    pub fn process_ready_batch_with_restore(
        &mut self,
        mut apply: impl FnMut(ApplicationBatch<'_>) -> Result<usize, RaftError>,
        restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.process_application(
            |entries| match apply(ApplicationBatch { entries }) {
                Ok(consumed) => ApplyProgress {
                    consumed,
                    error: None,
                },
                Err(error) => ApplyProgress {
                    consumed: 0,
                    error: Some(error),
                },
            },
            restore,
        )
    }

    fn process_application(
        &mut self,
        apply: impl FnMut(&[Entry]) -> ApplyProgress,
        restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        if self.apply_pipeline.is_some() {
            return Err(invalid("use asynchronous application Ready processing"));
        }
        self.process_application_inner(apply, restore)
    }
    fn process_application_inner(
        &mut self,
        apply: impl FnMut(&[Entry]) -> ApplyProgress,
        restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        let mut run = std::pin::pin!(self.process_application_with_barrier(apply, restore, None));
        match run.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
            Poll::Ready(result) => result,
            Poll::Pending => unreachable!("an independent WAL barrier is synchronous"),
        }
    }

    async fn process_application_with_barrier(
        &mut self,
        mut apply: impl FnMut(&[Entry]) -> ApplyProgress,
        mut restore: impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
        barrier: Option<ReadyBarrier<'_>>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        if let Err(error) = self.processing_allowed() {
            self.service_campaign_receipts(false);
            return Err(error);
        }
        self.service_campaign_receipts(false);
        let result = async {
            self.service_apply_pipeline()?;
            self.service_append_window()?;
            // Invalid incoming transfer bytes are rejected just like step errors.
            // They must not poison an otherwise healthy voter. A failed worker
            // drops its payload and sends no completion acknowledgment.
            if self.drain_through.is_none() {
                if let Ok(Some(message)) =
                    self.stream.poll_finished(self.term(), &self.options.voters)
                {
                    self.accept_received_checkpoint(message)?;
                }
            }
            let mut output = self
                .process_inner(&mut apply, &mut restore, barrier)
                .await?;
            // Raft may advance through matching entries without installing the received image.
            if self
                .incoming_payload
                .as_ref()
                .is_some_and(|(id, _)| id.index <= self.applied_index())
            {
                self.incoming_payload = None;
            }
            if self
                .incoming_promotions
                .as_ref()
                .is_some_and(|(id, _)| id.index <= self.applied_index())
            {
                self.incoming_promotions = None;
            }
            let term = self.term();
            let leader = self.is_leader();
            self.stream.discard_obsolete_send(term, leader);
            if self.drain_through.is_none() {
                let mut streamed = self.stream.packets(self.options.group_id)?;
                self.wrap_witness_packets(&mut streamed)?;
                output.extend(streamed);
            } else {
                output.clear();
            }
            self.recycle_flushed_if_due()?;
            Ok(output)
        }
        .await;
        let result = self.store.cache.check().and(result);
        if let Err(error) = &result {
            self.fence(error);
        } else if self.pending_restore.is_none()
            && self
                .apply_pipeline
                .as_ref()
                .map_or(self.applied_index(), |_| self.raw.raft.raft_log.applied)
                >= self.commit_index()
        {
            self.recovering_membership = false;
        }
        self.service_proposal_receipts();
        self.service_campaign_receipts(result.is_ok());
        self.align_replica_contacts();
        if result.is_ok() {
            self.finish_drain();
        }
        result
    }
    fn restore_payload(
        &self,
        snapshot: &Snapshot,
        restore: &mut impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
    ) -> Result<RestoreDecision, RaftError> {
        let id = LogId {
            index: snapshot.get_metadata().index,
            term: snapshot.get_metadata().term,
        };
        let payload = self.store.payload.lock().unwrap().clone();
        let mut reader: Box<dyn Read> = match &payload {
            Some(payload) => Box::new(payload.reader()?),
            None => Box::new(std::io::Cursor::new(snapshot.data.as_slice())),
        };
        let length = payload
            .as_ref()
            .map_or(snapshot.data.len() as u64, |p| p.manifest.length);
        let mut limited = reader.by_ref().take(length);
        let decision = restore(id, &mut limited, length)?;
        if decision == RestoreDecision::Restored && limited.limit() != 0 {
            return Err(storage_error(
                "checkpoint restore did not consume the payload",
            ));
        }
        Ok(decision)
    }
    fn attempt_restore(
        &mut self,
        restore: &mut impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
    ) -> Result<(), RaftError> {
        let Some(snapshot) = self.pending_restore.clone() else {
            return Ok(());
        };
        if self
            .apply_pipeline
            .as_ref()
            .is_some_and(|pipeline| pipeline.active())
        {
            return Ok(());
        }
        if self.restore_payload(&snapshot, restore)? == RestoreDecision::Restored {
            if self.apply_pipeline.is_none() {
                self.raw.advance_apply_to(snapshot.get_metadata().index);
            }
            self.reset_application_pipeline(snapshot.get_metadata().index);
            self.pending_restore = None;
            self.checkpoint_policy.restored();
            self.finish_membership_receipts();
        }
        Ok(())
    }
    fn can_defer_follower_commit_sync(&self) -> bool {
        !self.follower_command_sync_window.is_zero()
            && self.raw.raft.state == StateRole::Follower
            && self.drain_through.is_none()
    }

    fn waiting_for_follower_commit_sync(&self) -> bool {
        self.can_defer_follower_commit_sync()
            && self
                .deferred_follower_commit
                .is_some_and(|(commit, start)| {
                    self.command_commit_synced < commit
                        && start.elapsed() < self.follower_command_sync_window
                })
    }

    async fn apply_waiting(
        &mut self,
        entries: Vec<Entry>,
        apply: &mut impl FnMut(&[Entry]) -> ApplyProgress,
        barrier: Option<ReadyBarrier<'_>>,
    ) -> Result<bool, RaftError> {
        if self.apply_pipeline.is_some() {
            return self.issue_application_tasks(entries);
        }
        if self.pending_apply <= self.applied_index() {
            return Ok(false);
        }
        if self.waiting_for_follower_commit_sync() {
            return Ok(true);
        }
        if self
            .deferred_follower_commit
            .is_some_and(|(commit, _)| self.command_commit_synced >= commit)
        {
            self.deferred_follower_commit = None;
        }
        let low = self.applied_index() + 1;
        // Deferred work retains only its upper index, not a second payload queue.
        // The synced storage keeps committed entries until an applied checkpoint.
        let entries = if entries.first().is_some_and(|entry| entry.index == low) {
            entries
        } else {
            self.store
                .entries_sync(
                    low,
                    self.pending_apply
                        .checked_add(1)
                        .ok_or_else(|| storage_error("application index exceeds limit"))?,
                    self.application_fetch_bytes,
                )
                .map_err(storage_error)?
        };
        let mut offset = 0;
        while offset < entries.len() {
            if entries[offset].entry_type != EntryType::EntryNormal as i32 {
                self.apply_committed_membership(&entries[offset])?;
                self.raw.advance_apply_to(entries[offset].index);
                self.checkpoint_policy.charge(&entries[offset..offset + 1]);
                self.apply_proposal_receipts(&entries[offset..offset + 1]);
                offset += 1;
                continue;
            }
            let end = entries[offset..]
                .iter()
                .position(|entry| entry.entry_type != EntryType::EntryNormal as i32)
                .map_or(entries.len(), |length| offset + length);
            if let Some(commit) = self.application_command_commit(&entries[offset..end])? {
                if self.deferred_follower_commit.take().is_none()
                    && self.can_defer_follower_commit_sync()
                {
                    self.deferred_follower_commit = Some((commit, Instant::now()));
                    return Ok(true);
                }
                self.sync_ready_wal(barrier).await?;
                self.command_commit_synced = commit;
            }
            let progress = apply(&entries[offset..end]);
            if progress.consumed > end - offset {
                return Err(invalid("application consumed beyond the supplied batch"));
            }
            if progress.consumed > 0 {
                self.raw
                    .advance_apply_to(entries[offset + progress.consumed - 1].index);
                self.checkpoint_policy
                    .charge(&entries[offset..offset + progress.consumed]);
                self.apply_proposal_receipts(&entries[offset..offset + progress.consumed]);
            }
            if let Some(error) = progress.error {
                return Err(error);
            }
            if progress.consumed < end - offset {
                return Ok(true);
            }
            offset = end;
        }
        Ok(false)
    }

    fn stage_ready_append(
        &mut self,
        entries: &[Entry],
        hard_state: Option<&HardState>,
    ) -> Result<StagedReadyAppend, RaftError> {
        let previous = self
            .store
            .initial_state()
            .map_err(storage_error)?
            .hard_state;
        let mut record = std::mem::take(&mut self.journal.ready_batch);
        record.version = 1;
        record.group = self.options.group_id;
        record.node = self.options.node_id;
        record.voters.clone_from(&self.options.voters);
        record.permitted.clear();
        record.durable_commands = false;
        record.hard_state.clear();
        if let Some(state) = hard_state {
            state
                .encode(&mut record.hard_state)
                .map_err(storage_error)?;
        }
        // Commit-only changes describe entries already made durable by a quorum.
        // Entries, term changes and votes still require a barrier.
        let commit_only = entries.is_empty()
            && hard_state.is_some_and(|hs| hs.term == previous.term && hs.vote == previous.vote);
        let durable_commit = if let Some(state) = hard_state.filter(|state| {
            commit_only
                && self.compact_commit_watermarks
                && !self.journal.chain
                && state.commit > previous.commit
        }) {
            self.journal.append_compact_watermark(
                state.commit,
                record.group,
                record.node,
                self.short_commit_watermarks,
            )?;
            None
        } else if commit_only {
            self.journal.append_unsynced(&record)?;
            None
        } else {
            self.journal
                .stage_decoded_ready(&mut record, entries, &previous)?;
            Some(hard_state.unwrap_or(&previous).commit)
        };
        Ok(StagedReadyAppend {
            record,
            durable_commit,
        })
    }

    fn install_ready_append(
        &mut self,
        staged: StagedReadyAppend,
        entries: &[Entry],
        hard_state: Option<HardState>,
    ) -> Result<(), RaftError> {
        install_decoded(
            &self.store,
            &staged.record,
            SnapshotSource::Journal,
            entries,
            hard_state,
        )?;
        self.journal.ready_batch = staged.record;
        if let Some(commit) = staged.durable_commit {
            self.command_commit_synced = self.command_commit_synced.max(commit);
        }
        self.store
            .refresh_ready_cache(&self.options, self.journal.length)
    }

    async fn sync_ready_wal(&mut self, barrier: Option<ReadyBarrier<'_>>) -> Result<(), RaftError> {
        let result = match barrier {
            Some(ReadyBarrier::Deferred {
                #[cfg(target_os = "linux")]
                coordinator,
                signal,
            }) => {
                #[cfg(target_os = "linux")]
                coordinator.check_device(self.journal.file_device)?;
                self.journal.barriers = self.journal.barriers.saturating_add(1);
                match poll_fn(|_| signal.take().map_or(Poll::Pending, Poll::Ready)).await {
                    ReadyBarrierResume::GroupSynced(result) => result,
                    ReadyBarrierResume::SyncFile => {
                        #[cfg(target_os = "linux")]
                        {
                            coordinator.sync_staged(self.journal.file.single_file())
                        }
                        #[cfg(not(target_os = "linux"))]
                        unreachable!()
                    }
                }
            }
            #[cfg(target_os = "linux")]
            Some(ReadyBarrier::Single(coordinator)) => {
                self.journal.barriers = self.journal.barriers.saturating_add(1);
                coordinator.sync_staged(self.journal.file.single_file())
            }
            None => self.journal.sync_append(),
        };
        if result.is_ok() {
            self.journal.file.mark_synced();
        }
        result
    }

    async fn process_inner(
        &mut self,
        apply: &mut impl FnMut(&[Entry]) -> ApplyProgress,
        restore: &mut impl FnMut(LogId, &mut dyn Read, u64) -> Result<RestoreDecision, RaftError>,
        barrier: Option<ReadyBarrier<'_>>,
    ) -> Result<Vec<PeerPacket>, RaftError> {
        self.expire_read_deadlines()?;
        let mut output = Vec::new();
        if self.drain_through.is_none() {
            output.extend(self.read_lease_fence.take_reply());
        }
        let mut deferred = false;
        let mut applied_batch = false;
        let mut restore_attempted = false;
        loop {
            if self.drain_complete() {
                break;
            }
            self.settle_witness_commit();
            self.schedule_automatic_promotion()?;
            self.dispatch_deferred_reads()?;
            self.release_held_handoff()?;
            if !self.raw.has_ready() {
                if !restore_attempted {
                    self.attempt_restore(restore)?;
                }
                if self.pending_restore.is_none() && !deferred && !applied_batch {
                    self.apply_waiting(Vec::new(), apply, barrier).await?;
                }
                break;
            }
            if self.read_limit > 1 && !self.pending_reads.is_empty() {
                self.coalesce_read_heartbeats(true);
            }
            let mut ready = self.raw.ready();
            // The Storage adapter retains fatal cold-read errors out of band.
            // Stop before exposing any of this Ready or advancing the core.
            self.store.cache.check()?;
            for confirmation in ready.take_read_states() {
                let token = confirmation
                    .request_ctx
                    .get(8..)
                    .and_then(|bytes| bytes.try_into().ok())
                    .map(u64::from_be_bytes);
                if let Some(read) = token.and_then(|token| self.pending_reads.get_mut(&token)) {
                    if confirmation.request_ctx.get(..8) == Some(read.term.to_be_bytes().as_slice())
                    {
                        read.index = Some(confirmation.index);
                    }
                }
            }
            let mut early = Vec::new();
            let packets = if self.early_sink.is_some() && ready.snapshot().is_empty() {
                &mut early
            } else {
                &mut output
            };
            self.append_packets(ready.take_messages(), packets)?;
            if !early.is_empty() {
                if let Some(sink) = self.early_sink.as_mut() {
                    if let Some(voters) = &self.early_voters {
                        let previously_queued = output.len();
                        early.retain_mut(|packet| {
                            let dispatch_now = voters.contains(&packet.to)
                                && !output[..previously_queued]
                                    .iter()
                                    .any(|queued: &PeerPacket| queued.to == packet.to);
                            if !dispatch_now {
                                // The caller receives this batch only after persistence succeeds.
                                output.push(PeerPacket {
                                    to: packet.to,
                                    bytes: std::mem::take(&mut packet.bytes),
                                });
                            }
                            dispatch_now
                        });
                        if !early.is_empty() {
                            sink(std::mem::take(&mut early))?;
                        }
                    } else {
                        sink(std::mem::take(&mut early))?;
                    }
                }
            }
            if !ready.snapshot().is_empty() {
                let restore_floor = self.applied_index();
                let snapshot = Arc::new(ready.snapshot().clone());
                validate_snapshot_for(&snapshot, &self.options.voters, &self.store.permitted)?;
                let hs = match ready.hs() {
                    Some(state) => state.clone(),
                    None => {
                        self.store
                            .initial_state()
                            .map_err(storage_error)?
                            .hard_state
                    }
                };
                let position = LogId {
                    index: snapshot.get_metadata().index,
                    term: snapshot.get_metadata().term,
                };
                let payload = self
                    .incoming_payload
                    .as_ref()
                    .filter(|(id, _)| *id == position)
                    .map(|(_, p)| Arc::clone(p));
                let snapshot_wire: prost::bytes::Bytes = snapshot.encode_to_vec().into();
                let promotion_policy = self
                    .incoming_promotions
                    .as_ref()
                    .filter(|(id, _)| *id == position)
                    .map_or_else(Vec::new, |(_, policy)| policy.clone());
                let policy = membership_roles::decode(
                    &promotion_policy,
                    snapshot.get_metadata().get_conf_state(),
                    &self.store.permitted,
                    &self.store.witness_identity,
                )?;
                self.journal.rewrite(
                    &self.options,
                    &snapshot,
                    snapshot_wire.clone(),
                    &hs,
                    ready.entries(),
                    payload.as_deref(),
                    &promotion_policy,
                )?;
                let mut record = batch(&self.options, Some(&hs), ready.entries());
                record.version = 2;
                record.snapshot = snapshot_wire;
                record.promotion_policy = promotion_policy;
                if let Some(payload) = &payload {
                    record.version = 4;
                    record.payload_manifest = payload.manifest.encode_to_vec();
                }
                // Receive finalization already validated and synced this owned
                // payload. Reuse it without scanning it again on the Raft loop.
                install_received(&self.store, &record, Arc::clone(&snapshot), payload)?;
                self.command_commit_synced = self.command_commit_synced.max(hs.commit);
                self.install_membership_policy(policy);
                self.store
                    .refresh_cache(&self.options, self.journal.length, true)?;
                self.restore_floor = restore_floor;
                self.pending_apply = self.pending_apply.max(position.index);
                self.pending_restore = Some(snapshot);
                if self.apply_pipeline.is_some() {
                    self.raw.advance_apply_to(position.index);
                }
                self.incoming_payload = None;
            } else if ready.hs().is_some() || !ready.entries().is_empty() {
                let staged = self.stage_ready_append(ready.entries(), ready.hs())?;
                if staged.durable_commit.is_some() {
                    self.sync_ready_wal(barrier).await?;
                }
                self.install_ready_append(staged, ready.entries(), ready.hs().cloned())?;
            }
            self.append_packets(ready.take_persisted_messages(), &mut output)?;
            let entries = ready.take_committed_entries();
            if let Some(entry) = entries.last() {
                self.pending_apply = self.pending_apply.max(entry.index);
            }
            // The journal is synced above. Do not use automatic apply advancement:
            // a deferred application may trail arbitrarily far behind commitment.
            let number = ready.number();
            self.raw.advance_append_async(ready);
            self.raw.on_persist_ready(number);
            self.settle_witness_commit();
            self.store.cache.check()?;
            self.service_campaign_receipts(true);
            self.apply_async_consensus(&entries)?;
            if !restore_attempted && self.pending_restore.is_some() {
                self.attempt_restore(restore)?;
                restore_attempted = true;
            }
            if self.pending_restore.is_none() && !deferred {
                deferred = self.apply_waiting(entries, apply, barrier).await?;
                applied_batch = true;
            }
            if self.bounded_apply {
                break;
            }
        }
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    #[test]
    fn failed_shared_wal_barrier_prevents_application() {
        use super::*;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let mut peer = DurablePeer::open(PeerOptions {
            group_id: 1,
            node_id: 1,
            voters: vec![1],
            wal_path: directory.path().join("peer.wal"),
        })
        .unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let shared =
            Arc::new(SharedWalDurability::new(directory.path(), Duration::ZERO, 1).unwrap());
        peer.set_shared_wal_durability(Arc::clone(&shared)).unwrap();
        shared.fail_sync_for_test();
        peer.propose(vec![42]).unwrap();
        assert!(peer
            .process_ready(|_, _| panic!("applied a proposal after a failed sync"))
            .is_err());
        assert!(peer.propose(vec![43]).is_err());
        assert_eq!(shared.barriers(), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_single_driver_barrier_fences_every_staged_peer() {
        use super::*;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let mut peers = [1, 2].map(|group_id| {
            let mut peer = DurablePeer::open(PeerOptions {
                group_id,
                node_id: 1,
                voters: vec![1],
                wal_path: directory.path().join(format!("{group_id}.wal")),
            })
            .unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            peer.propose(vec![42]).unwrap();
            peer
        });
        let shared = SharedWalDurability::new(directory.path(), Duration::ZERO, 2).unwrap();
        shared.fail_sync_for_test();
        let outcomes = DurablePeer::process_ready_group(
            &mut peers,
            &shared,
            |_, _, _| panic!("applied after a failed group sync"),
            |_, _, _, _, _| panic!("unexpected checkpoint restore"),
        )
        .unwrap();
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.iter().all(Result::is_err));
        assert!(peers.iter_mut().all(|peer| peer.propose(vec![43]).is_err()));
        assert_eq!(shared.barriers(), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn single_driver_replicates_two_groups_through_independent_quorums() {
        use super::*;
        use std::time::Duration;

        let directory = tempfile::tempdir().unwrap();
        let options = |node: usize, group: usize| PeerOptions {
            group_id: group as u64 + 1,
            node_id: node as u64 + 1,
            voters: vec![1, 2, 3],
            wal_path: directory.path().join(format!("{node}-{group}.wal")),
        };
        let open = || -> [[DurablePeer; 2]; 3] {
            std::array::from_fn(|node| {
                std::array::from_fn(|group| DurablePeer::open(options(node, group)).unwrap())
            })
        };
        let coordinators: [_; 3] = std::array::from_fn(|_| {
            SharedWalDurability::new(directory.path(), Duration::ZERO, 2).unwrap()
        });
        let mut applied: [[Vec<Vec<u8>>; 2]; 3] = Default::default();
        let pump = |hosts: &mut [[DurablePeer; 2]; 3], applied: &mut [[Vec<Vec<u8>>; 2]; 3]| {
            for _ in 0..32 {
                let mut packets = Vec::new();
                for ((host, coordinator), state) in
                    hosts.iter_mut().zip(&coordinators).zip(applied.iter_mut())
                {
                    let results = DurablePeer::process_ready_group(
                        host,
                        coordinator,
                        |group, _, batch| {
                            state[group as usize - 1].extend(
                                batch
                                    .iter()
                                    .filter(|entry| !entry.payload.is_empty())
                                    .map(|entry| entry.payload.to_vec()),
                            );
                            Ok(batch.len())
                        },
                        |_, _, _, _, _| panic!("unexpected checkpoint restore"),
                    )
                    .unwrap();
                    for (group, result) in results.into_iter().enumerate() {
                        packets.extend(result.unwrap().into_iter().map(|packet| (group, packet)));
                    }
                }
                if packets.is_empty() {
                    return;
                }
                for (group, packet) in packets {
                    hosts[packet.to as usize - 1][group]
                        .step(&packet.bytes)
                        .unwrap();
                }
            }
            panic!("quorum packet exchange did not settle");
        };
        let mut hosts = open();
        for peer in &mut hosts[0] {
            peer.campaign().unwrap();
        }
        pump(&mut hosts, &mut applied);
        assert!(hosts[0].iter().all(DurablePeer::is_leader));
        for (group, peer) in hosts[0].iter_mut().enumerate() {
            peer.propose_with_options(
                PeerProposalOptions {
                    durable_command: true,
                    ..Default::default()
                },
                vec![group as u8 + 1],
            )
            .unwrap();
        }
        let before = coordinators[0].barriers();
        let pending = DurablePeer::process_ready_group(
            &mut hosts[0],
            &coordinators[0],
            |_, _, batch| {
                assert!(batch.iter().all(|entry| entry.payload.is_empty()));
                Ok(batch.len())
            },
            |_, _, _, _, _| panic!("unexpected checkpoint restore"),
        )
        .unwrap();
        assert_eq!(coordinators[0].barriers() - before, 1);
        for (group, result) in pending.into_iter().enumerate() {
            let packets = result.unwrap();
            assert!(!packets.is_empty());
            for packet in packets {
                hosts[packet.to as usize - 1][group]
                    .step(&packet.bytes)
                    .unwrap();
            }
        }
        pump(&mut hosts, &mut applied);
        assert_eq!(coordinators[0].barriers() - before, 2);
        for state in &applied {
            assert_eq!(*state, [vec![vec![1]], vec![vec![2]]]);
        }
        drop(hosts);
        let mut replayed = Default::default();
        pump(&mut open(), &mut replayed);
        assert_eq!(replayed, applied);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn separate_groups_share_a_wal_barrier_and_replay() {
        check_shared_wal_rounds::<4>(false);
        check_shared_wal_rounds::<5>(false);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn segmented_groups_share_filesystem_barriers_and_replay() {
        check_shared_wal_rounds::<1>(true);
        check_shared_wal_rounds::<4>(true);
    }

    #[cfg(target_os = "linux")]
    fn check_shared_wal_rounds<const GROUPS: usize>(segmented: bool) {
        use super::*;
        use std::time::Duration;

        const ROUNDS: u8 = 6;
        let directory = tempfile::tempdir().unwrap();
        let shared = Arc::new(
            SharedWalDurability::new(directory.path(), Duration::from_secs(5), GROUPS).unwrap(),
        );
        let options: [_; GROUPS] = std::array::from_fn(|index| PeerOptions {
            group_id: index as u64 + 1,
            node_id: 1,
            voters: vec![1],
            wal_path: directory.path().join(format!("{}.wal", index + 1)),
        });
        let payload = |index: usize, round: u8| {
            let mut bytes = vec![index as u8 + 1, round];
            if segmented {
                bytes.resize(2048, round);
            }
            bytes
        };
        let mut peers = options.clone().map(|option| {
            let mut peer = DurablePeer::open_with_tuning(
                option,
                PeerTuning {
                    wal_segment_bytes: segmented.then_some(4096),
                    wal_zero_fill_bytes: (segmented && GROUPS > 1).then_some(4096),
                    max_log_cache_bytes: segmented.then_some(4096),
                    ..Default::default()
                },
            )
            .unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            peer.set_shared_wal_durability(Arc::clone(&shared)).unwrap();
            peer
        });
        let mut expected_barriers = 0;
        for round in 0..ROUNDS {
            let durable = round % 2 == 0;
            for (index, peer) in peers.iter_mut().enumerate() {
                peer.propose_with_options(
                    PeerProposalOptions {
                        durable_command: durable,
                        ..Default::default()
                    },
                    payload(index, round),
                )
                .unwrap();
            }
            if durable {
                for outcome in DurablePeer::process_ready_group(
                    &mut peers,
                    &shared,
                    |_, _, batch| Ok(batch.len()),
                    |_, _, _, _, _| panic!("unexpected checkpoint restore"),
                )
                .unwrap()
                {
                    outcome.unwrap();
                }
            } else {
                std::thread::scope(|scope| {
                    for peer in &mut peers {
                        scope.spawn(|| peer.process_ready(|_, _| Ok(())).unwrap());
                    }
                });
            }
            expected_barriers += if durable { 2 } else { 1 };
            assert_eq!(shared.barriers(), expected_barriers);
        }
        drop(peers);
        for (index, option) in options.into_iter().enumerate() {
            let mut peer = DurablePeer::open(option).unwrap();
            let mut commands = Vec::new();
            peer.process_ready(|_, data| {
                if !data.is_empty() {
                    commands.push(data.to_vec());
                }
                Ok(())
            })
            .unwrap();
            let expected: Vec<_> = (0..ROUNDS).map(|round| payload(index, round)).collect();
            assert_eq!(commands, expected);
        }
    }

    /// One durable append costs about one block whatever the record holds, so what an append costs
    /// is decided by how many entries share a barrier -- not by the size of the record. Batching is
    /// the first lever and the envelope only the second; shrinking a record buys nothing unbatched.
    ///
    /// `append_ready` is built for that. A Ready too big for one record is split into spans, each
    /// span written as its own record, and then ONE barrier is issued for all of them. Nothing
    /// asserted it, so a change to a barrier per record would have cost a barrier per 8 MiB of
    /// Ready and stayed green.
    ///
    /// The arm deliberately crosses `LIMIT` so it sits on the decoded span path. A Ready that
    /// fits one record cannot tell a per-record barrier from a per-Ready one.
    #[test]
    fn a_ready_split_into_several_records_still_costs_one_barrier() {
        use super::*;
        const ENTRY_BYTES: usize = 1024 * 1024;
        const ENTRIES: u64 = 12;

        let dir = tempfile::tempdir().unwrap();
        let options = PeerOptions {
            group_id: 17,
            node_id: 1,
            voters: vec![1, 2, 3],
            wal_path: dir.path().join("peer.wal"),
        };
        let store = PeerStorage {
            journal_reader: Default::default(),
            cache: Default::default(),
            witness_identity: None,
            max_disk_replicate_entries: None,
            permitted: Vec::new(),
            memory: MemStorage::new_with_conf_state((options.voters.clone(), Vec::<u64>::new())),
            async_reads: Arc::new(Mutex::new(None)),
            checkpoint: Arc::new(Mutex::new(None)),
            checkpoint_promotions: Default::default(),
            payload_directory: checkpoint_file::directory(&options.wal_path),
            payload: Arc::new(Mutex::new(None)),
            log_index: Default::default(),
            snapshot_wanted: Default::default(),
        };
        let mut journal = Journal::open(&options, &store, 0).unwrap();
        // `open` writes a bootstrap record under its own barrier, so measure deltas from here.
        let barriers_before = journal.barriers;
        let records_before = journal.records;
        assert!(
            barriers_before > 0,
            "positive control: opening the journal must itself have issued a barrier, or the \
             counter is not wired to the barrier at all and a delta of 1 below proves nothing"
        );

        let entries: Vec<Entry> = (1..=ENTRIES)
            .map(|index| Entry {
                term: 3,
                index,
                // Varied bytes: a run of one byte is not representative of a real payload.
                data: (0..ENTRY_BYTES)
                    .map(|i| (i as u8).wrapping_add(index as u8))
                    .collect(),
                context: vec![9; 8],
                ..Default::default()
            })
            .collect();
        let mut record = batch(
            &options,
            Some(&HardState {
                term: 3,
                ..Default::default()
            }),
            &[],
        );
        let encoded = entries.iter().fold(record.encoded_len(), |size, entry| {
            let length = entry.encoded_len();
            size + 1 + prost::encoding::encoded_len_varint(length as u64) + length
        });
        assert!(
            encoded > LIMIT,
            "positive control: the Ready must exceed LIMIT ({LIMIT}) so this runs on the \
             span-splitting path; it encoded to {}",
            encoded
        );

        journal
            .stage_decoded_ready(&mut record, &entries, &HardState::default())
            .unwrap();
        assert_eq!(journal.barriers, barriers_before);
        journal.sync_append().unwrap();

        let barriers = journal.barriers - barriers_before;
        let records = journal.records - records_before;
        assert!(
            records >= 2,
            "the Ready must have been split into several records for this arm to say anything \
             about sharing a barrier; wrote {records}"
        );
        assert_eq!(
            barriers, 1,
            "{records} records from one Ready must cost exactly ONE barrier, not one apiece"
        );
        drop(journal);
        let recovered = PeerStorage {
            journal_reader: Default::default(),
            witness_identity: None,
            cache: Default::default(),
            max_disk_replicate_entries: None,
            permitted: Vec::new(),
            memory: MemStorage::new_with_conf_state((options.voters.clone(), Vec::<u64>::new())),
            async_reads: Arc::new(Mutex::new(None)),
            checkpoint: Arc::new(Mutex::new(None)),
            checkpoint_promotions: Default::default(),
            payload_directory: checkpoint_file::directory(&options.wal_path),
            payload: Arc::new(Mutex::new(None)),
            log_index: Default::default(),
            snapshot_wanted: Default::default(),
        };
        let _reopened = Journal::open(&options, &recovered, 0).unwrap();
        assert_eq!(
            recovered
                .entries(
                    1,
                    ENTRIES + 1,
                    None,
                    raft_core::GetEntriesContext::empty(false),
                )
                .unwrap(),
            entries
        );
    }
    #[test]
    fn a_ready_carrying_many_entries_costs_one_barrier() {
        use super::*;
        const ENTRIES: u64 = 8;
        // Checked at compile time, not at run time: the value is a constant, so a runtime
        // assertion can only ever report what the compiler already knows. As a `const` item it
        // FAILS THE BUILD if anyone lowers ENTRIES below 2, which is strictly stronger than the
        // runtime form and is why the floor is kept rather than removed to satisfy the lint.
        const _: () = assert!(
            ENTRIES >= 2,
            "vacuity floor: a single entry cannot tell a per-entry barrier from a per-batch one"
        );

        let dir = tempfile::tempdir().unwrap();
        let options = PeerOptions {
            group_id: 17,
            node_id: 1,
            voters: vec![1, 2, 3],
            wal_path: dir.path().join("peer.wal"),
        };
        let store = PeerStorage {
            journal_reader: Default::default(),
            cache: Default::default(),
            witness_identity: None,
            max_disk_replicate_entries: None,
            permitted: Vec::new(),
            memory: MemStorage::new_with_conf_state((options.voters.clone(), Vec::<u64>::new())),
            async_reads: Arc::new(Mutex::new(None)),
            checkpoint: Arc::new(Mutex::new(None)),
            checkpoint_promotions: Default::default(),
            payload_directory: checkpoint_file::directory(&options.wal_path),
            payload: Arc::new(Mutex::new(None)),
            log_index: Default::default(),
            snapshot_wanted: Default::default(),
        };
        let mut journal = Journal::open(&options, &store, 0).unwrap();
        // `open` writes a bootstrap record under its own barrier, so measure the delta from here
        // rather than the totals.
        let barriers_before = journal.barriers;
        let records_before = journal.records;
        assert!(
            barriers_before > 0,
            "positive control: opening the journal must itself have issued a barrier, otherwise \
             the counter is not wired to the barrier at all and a delta of 1 below would prove \
             nothing"
        );

        let entries: Vec<Entry> = (1..=ENTRIES)
            .map(|index| Entry {
                term: 3,
                index,
                data: vec![7u8; 128],
                context: vec![9; 8],
                ..Default::default()
            })
            .collect();
        let mut record = batch(&options, None, &entries);
        journal
            .append_ready(&mut record, &HardState::default())
            .unwrap();

        assert_eq!(
            journal.barriers - barriers_before,
            1,
            "{ENTRIES} entries in one Ready must cost exactly ONE barrier, not one each"
        );
        let records = journal.records - records_before;
        assert!(
            records >= 1,
            "the Ready must have written at least one record, or the arm measured an empty append"
        );
        assert!(
            records < ENTRIES,
            "{ENTRIES} contiguous entries must share records rather than taking one apiece; wrote \
             {records}"
        );
    }
    #[test]
    fn encoded_entry_buffers_share_storage_and_preserve_decoding() {
        use super::*;
        let options = PeerOptions {
            group_id: 17,
            node_id: 1,
            voters: vec![1, 2, 3],
            wal_path: PathBuf::new(),
        };
        let entries: Vec<_> = [0, 4096, 65536]
            .into_iter()
            .enumerate()
            .map(|(index, width)| Entry {
                term: 3,
                index: index as u64 + 1,
                data: vec![index as u8; width],
                context: vec![9; 8],
                ..Default::default()
            })
            .collect();
        let original = batch(&options, None, &entries);
        let shared = original.clone();
        for (left, right) in original.entries.iter().zip(&shared.entries) {
            assert_eq!(left.as_ptr(), right.as_ptr());
        }
        let wire = original.encode_to_vec();
        let recovered = WalBatch::decode(wire.as_slice()).unwrap();
        assert_eq!(recovered.encode_to_vec(), wire);
        for (encoded, expected) in recovered.entries.iter().zip(&entries) {
            assert_eq!(Entry::decode(encoded.clone()).unwrap(), *expected);
        }
        drop(original);
        for (encoded, expected) in shared.entries.iter().zip(&entries) {
            assert_eq!(Entry::decode(encoded.clone()).unwrap(), *expected);
        }
    }

    #[test]
    fn recovered_entries_reuse_one_payload_decode_buffer() {
        use super::*;
        let first = Entry {
            term: 3,
            index: 1,
            data: vec![11; 65536],
            context: vec![13; 64],
            ..Default::default()
        };
        let second = Entry {
            term: 3,
            index: 2,
            data: vec![17; 65536],
            context: vec![19; 64],
            ..Default::default()
        };
        let mut decoded = Entry::default();
        merge_entry_reusing_payload_storage(first.encode_to_vec().into(), &mut decoded).unwrap();
        assert_eq!(decoded, first);
        let data = decoded.data.as_ptr();
        let data_capacity = decoded.data.capacity();
        let context = decoded.context.as_ptr();
        let context_capacity = decoded.context.capacity();

        merge_entry_reusing_payload_storage(second.encode_to_vec().into(), &mut decoded).unwrap();
        assert_eq!(decoded, second);
        assert_eq!(decoded.data.as_ptr(), data);
        assert_eq!(decoded.data.capacity(), data_capacity);
        assert_eq!(decoded.context.as_ptr(), context);
        assert_eq!(decoded.context.capacity(), context_capacity);
    }

    #[test]
    fn recovered_entry_batch_validates_completely_before_append() {
        use super::*;
        let directory = tempfile::tempdir().unwrap();
        let peer = DurablePeer::open(options(directory.path().join("peer.wal"))).unwrap();
        let entries = [
            Entry {
                term: 3,
                index: 1,
                data: vec![11; 4096],
                ..Default::default()
            },
            Entry {
                term: 3,
                index: 3,
                data: vec![17; 4096],
                ..Default::default()
            },
        ];
        let record = batch(
            &peer.options,
            Some(&HardState {
                term: 3,
                ..Default::default()
            }),
            &entries,
        );
        assert!(install_recovered_entries(&peer.store, record).is_err());
        assert_eq!(peer.store.last_index().unwrap(), 0);
        assert_eq!(
            peer.store.initial_state().unwrap().hard_state,
            HardState::default()
        );
    }

    #[test]
    fn batch_validation_compares_payloads_directly_and_rejects_extra_fields() {
        use super::*;
        let record = WalBatch {
            version: 3,
            group: 17,
            node: 1,
            voters: vec![1, 2, 3],
            hard_state: vec![11; 64],
            entries: vec![vec![19; 4096].into(), vec![23; 65536].into()],
            snapshot: vec![37; SNAPSHOT_FRAGMENT_BYTES].into(),
            snapshot_offset: 4096,
            snapshot_total: 2 * SNAPSHOT_FRAGMENT_BYTES as u64,
            snapshot_digest: 47,
            payload_manifest: vec![53; 96],
            promotion_policy: vec![1, 2, 3],
            flushed_membership: vec![4, 5, 6],
            permitted: vec![1, 2, 3, 4],
            flushed_index: 0,
            durable_commands: true,
            witness_identity: vec![8, 1, 16, 1],
        };
        let bytes = record.encode_to_vec();
        let mut validation = Vec::new();
        assert!(exact_batch_encoding(&record, &bytes, &mut validation));
        let mut older_shape = record.clone();
        older_shape.promotion_policy.clear();
        assert!(!exact_batch_encoding(&older_shape, &bytes, &mut validation));
        assert!(exact_batch_encoding(&record, &bytes, &mut validation));
        let pointer = validation.as_ptr();
        let capacity = validation.capacity();
        assert!(capacity < 256);
        assert!(exact_batch_encoding(&record, &bytes, &mut validation));
        assert_eq!(validation.as_ptr(), pointer);
        assert_eq!(validation.capacity(), capacity);

        let empty_entry = WalBatch {
            entries: vec![Default::default()],
            ..Default::default()
        };
        assert!(exact_batch_encoding(
            &empty_entry,
            &empty_entry.encode_to_vec(),
            &mut validation,
        ));

        // Field 16 is not defined.
        let mut extra_field = bytes;
        extra_field.extend_from_slice(&[0x80, 0x01, 0x01]);
        let decoded = WalBatch::decode(extra_field.as_slice()).unwrap();
        assert!(!exact_batch_encoding(
            &decoded,
            &extra_field,
            &mut validation
        ));
    }

    #[test]
    fn owned_snapshot_decode_reuses_assembly_and_rejects_noncanonical_fields() {
        use super::*;
        let snapshot = Snapshot {
            data: vec![42; SNAPSHOT_FRAGMENT_BYTES + 17],
            metadata: Some(SnapshotMetadata {
                index: 17,
                term: 3,
                conf_state: Some(ConfState {
                    voters: vec![1, 2, 3],
                    ..Default::default()
                }),
            }),
        };
        let wire = snapshot.encode_to_vec();
        let assembled = prost::bytes::BytesMut::from(wire.as_slice());
        let allocation = assembled.as_ptr();
        let mut validation = Vec::new();
        let decoded = decode_owned_snapshot(assembled, &mut validation).unwrap();
        assert_eq!(decoded.as_ref(), &snapshot);
        assert_eq!(decoded.data.as_ptr(), allocation);

        let mut extra = prost::bytes::BytesMut::from(wire.as_slice());
        extra.extend_from_slice(&[0x18, 0x01]);
        assert!(decode_owned_snapshot(extra, &mut validation).is_err());

        let small = Snapshot {
            data: vec![42],
            metadata: snapshot.metadata,
        }
        .encode_to_vec();
        assert_eq!(&small[..2], &[0x0a, 0x01]);
        let mut overlong = Vec::with_capacity(small.len() + 1);
        overlong.extend_from_slice(&[0x0a, 0x81, 0x00]);
        overlong.extend_from_slice(&small[2..]);
        assert!(decode_owned_snapshot(
            prost::bytes::BytesMut::from(overlong.as_slice()),
            &mut validation,
        )
        .is_err());

        let mut explicit_empty = vec![0x0a, 0x00];
        explicit_empty.extend_from_slice(&small[3..]);
        assert!(decode_owned_snapshot(
            prost::bytes::BytesMut::from(explicit_empty.as_slice()),
            &mut validation,
        )
        .is_err());
    }

    #[test]
    fn bounded_snapshot_check_matches_full_protobuf_encoding() {
        use super::*;
        let check = |bytes: &[u8]| {
            if let Ok(snapshot) = Snapshot::decode(bytes) {
                let mut validation = Vec::new();
                assert_eq!(
                    exact_snapshot_encoding(&snapshot, bytes, &mut validation),
                    snapshot.encode_to_vec() == bytes,
                );
            }
        };
        for length in [0, 1, 127, 128, 16384, SNAPSHOT_FRAGMENT_BYTES] {
            for metadata in [
                None,
                Some(SnapshotMetadata {
                    index: 17,
                    term: 3,
                    conf_state: Some(ConfState {
                        voters: vec![1, 2, 3],
                        learners: vec![4],
                        ..Default::default()
                    }),
                }),
            ] {
                let snapshot = Snapshot {
                    data: vec![42; length],
                    metadata,
                };
                let bytes = snapshot.encode_to_vec();
                check(&bytes);
                for suffix in [&[0x18, 1][..], &[0x0a, 0], &[0x12, 0]] {
                    let mut malformed = bytes.clone();
                    malformed.extend_from_slice(suffix);
                    check(&malformed);
                }
            }
        }
    }

    #[test]
    fn owned_wal_decode_shares_byte_fields_and_reclaims_input() {
        use super::*;
        let record = WalBatch {
            version: 2,
            group: 17,
            node: 1,
            voters: vec![1, 2, 3],
            entries: vec![vec![19; 4096].into()],
            snapshot: vec![37; 65536].into(),
            ..Default::default()
        };
        let wire: prost::bytes::Bytes = record.encode_to_vec().into();
        let start = wire.as_ptr() as usize;
        let end = start + wire.len();
        let decoded = WalBatch::decode(wire.clone()).unwrap();
        for bytes in decoded.entries.iter().chain([&decoded.snapshot]) {
            let pointer = bytes.as_ptr() as usize;
            assert!(pointer >= start && pointer + bytes.len() <= end);
        }
        drop(decoded);
        let mutable = wire.try_into_mut().unwrap();
        assert_eq!(mutable.as_ptr() as usize, start);
    }

    #[test]
    fn decoded_packet_buffer_moves_into_validation_without_copying() {
        use super::*;
        for length in [1, 127, 128, 16384, SNAPSHOT_FRAGMENT_BYTES] {
            let bytes = Packet {
                version: 3,
                group: 17,
                message: vec![37; length].into(),
            }
            .encode_to_vec();
            let packet = Packet::decode(bytes.as_slice()).unwrap();
            assert!(canonical_packet(&packet, &bytes));
            let pointer = packet.message.as_ptr();
            let mut validation: Vec<u8> = packet.message.into();
            assert_eq!(validation.as_ptr(), pointer);
            assert_eq!(validation, vec![37; length]);
            validation.clear();
            validation.extend_from_slice(&vec![19; length]);
            assert_eq!(validation.as_ptr(), pointer);
        }
    }

    #[test]
    fn bounded_packet_check_matches_full_protobuf_encoding() {
        use super::*;
        let check = |bytes: &[u8]| {
            if let Ok(packet) = Packet::decode(bytes) {
                assert_eq!(
                    canonical_packet(&packet, bytes),
                    packet.encode_to_vec() == bytes,
                );
            }
        };
        for version in [0, 1, 2, 3, u32::MAX] {
            for group in [0, 17, 127, 128, u64::MAX] {
                for length in [0, 1, 127, 128, 16383, 16384] {
                    let packet = Packet {
                        version,
                        group,
                        message: vec![42; length].into(),
                    };
                    let bytes = packet.encode_to_vec();
                    assert!(canonical_packet(&packet, &bytes));
                    check(&bytes);
                    for suffix in [&[0x08, 1][..], &[0x20, 1], &[0x1a, 0], &[0x10, 0]] {
                        let mut malformed = bytes.clone();
                        malformed.extend_from_slice(suffix);
                        check(&malformed);
                    }
                    // Mutations cover keys, scalar values, lengths, and payload.
                    for index in 0..bytes.len().min(32) {
                        for value in [0, 0x80, 0xff] {
                            let mut altered = bytes.clone();
                            altered[index] = value;
                            check(&altered);
                        }
                        check(&bytes[..index]);
                    }
                }
            }
        }
        // Same decoded values, but field reordering or non-minimal varints.
        for bytes in [
            &[0x10, 17, 0x08, 1][..],
            &[0x08, 0x81, 0, 0x10, 17],
            &[0x08, 1, 0x10, 17, 0x1a, 0x81, 0, 42],
        ] {
            let packet = Packet::decode(bytes).unwrap();
            assert!(!canonical_packet(&packet, bytes));
            check(bytes);
        }
    }

    #[test]
    fn zero_copy_packet_and_message_checks_match_canonical_encoding() {
        use super::*;
        let entries = vec![
            Entry {
                term: 7,
                index: 11,
                data: vec![19; 65536],
                ..Default::default()
            },
            Entry {
                entry_type: EntryType::EntryConfChange as i32,
                term: 7,
                index: 12,
                data: vec![23; 4096],
                context: vec![29; 64],
                sync_log: true,
            },
        ];
        let message = Message {
            msg_type: MessageType::MsgAppend as i32,
            to: 2,
            from: 1,
            term: 7,
            log_term: 6,
            index: 10,
            entries,
            commit: 9,
            commit_term: 6,
            request_snapshot: 4,
            reject: true,
            reject_hint: 3,
            context: vec![31; 128],
            deprecated_priority: 2,
            priority: -1,
            ..Default::default()
        };
        let encoded = message.encode_to_vec();
        assert_eq!(canonical_message_entry_count(&encoded), Some(2));
        let packet = Packet {
            version: 1,
            group: 17,
            message: encoded.clone().into(),
        }
        .encode_to_vec();
        let (version, group, payload) = decode_canonical_packet(&packet).unwrap();
        assert_eq!((version, group), (1, 17));
        assert_eq!(payload, encoded);
        let mut metadata = Vec::new();
        assert!(exact_message_without_snapshot(
            &message,
            payload,
            &mut metadata
        ));
        assert!(metadata.capacity() < 128);

        let many_entries = Message {
            entries: (0..1024)
                .map(|index| Entry {
                    term: 7,
                    index: index + 1,
                    data: vec![index as u8],
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let many_encoded = many_entries.encode_to_vec();
        assert_eq!(canonical_message_entry_count(&many_encoded), Some(1024));
        assert!(exact_message_without_snapshot(
            &many_entries,
            &many_encoded,
            &mut metadata
        ));
        assert!(metadata.capacity() < 128);
        assert_eq!(canonical_message_entry_count(&[0x3a, 2, 0x08]), None);

        let mut extra_inner = encoded;
        extra_inner.extend_from_slice(&[0xf8, 0x07, 1]);
        assert!(!exact_message_without_snapshot(
            &message,
            &extra_inner,
            &mut metadata
        ));
        for malformed in [
            &[0x10, 17, 0x08, 1][..],
            &[0x08, 0x81, 0, 0x10, 17],
            &[0x08, 1, 0x10, 17, 0x1a, 0],
        ] {
            assert!(decode_canonical_packet(malformed).is_none());
        }
        let with_snapshot = Message {
            snapshot: Some(Snapshot::default()),
            ..Default::default()
        };
        assert!(!exact_message_without_snapshot(
            &with_snapshot,
            &with_snapshot.encode_to_vec(),
            &mut metadata
        ));
    }

    #[test]
    fn receive_buffer_reuse_still_rejects_noncanonical_packets() {
        use super::*;
        let dir = tempfile::tempdir().unwrap();
        let mut peer = DurablePeer::open(PeerOptions {
            group_id: 17,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: dir.path().join("peer.wal"),
        })
        .unwrap();
        let message = Message {
            from: 1,
            to: 2,
            term: 1,
            msg_type: MessageType::MsgAppend as i32,
            entries: vec![Entry {
                index: 1,
                term: 1,
                data: vec![7; 512],
                ..Default::default()
            }],
            commit: 1,
            ..Default::default()
        };
        let valid = encode_packet(17, &message).unwrap();
        let mut inner = message.encode_to_vec();
        inner.extend_from_slice(&[0xf8, 0x07, 1]); // Unknown field 127.
        let malformed = Packet {
            version: 1,
            group: 17,
            message: inner.into(),
        }
        .encode_to_vec();
        let mut frame = Vec::with_capacity(1024);
        let pointer = frame.as_ptr();
        frame.extend_from_slice(&malformed);
        assert!(peer.step_reusing_buffer(&mut frame).is_err());
        assert_eq!(frame, malformed);
        assert_eq!(frame.as_ptr(), pointer);
        assert_eq!(peer.term(), 0);
        let mut duplicate = valid.clone();
        duplicate.extend_from_slice(&[0x08, 1]); // Repeated envelope version.
        assert!(peer.step(&duplicate).is_err());
        assert_eq!(peer.term(), 0);
        frame.clear();
        frame.extend_from_slice(&valid);
        peer.step_reusing_buffer(&mut frame).unwrap();
        assert_eq!(frame, valid);
        assert_eq!(frame.as_ptr(), pointer);
        assert_eq!(peer.term(), 1);
        let mut applied = Vec::new();
        peer.process_ready(|_, payload| {
            applied.extend_from_slice(payload);
            Ok(())
        })
        .unwrap();
        assert_eq!(applied, vec![7; 512]);
    }

    #[test]
    #[ignore = "encoding microbenchmark; run explicitly in release mode"]
    fn packet_encoding_cost() {
        use super::*;
        use std::{hint::black_box, time::Instant};
        println!("payload_bytes,iterations,two_buffer_ns,direct_ns");
        for length in [64, 4096, 1024 * 1024] {
            let message = Message {
                from: 1,
                to: 2,
                term: 1,
                entries: vec![Entry {
                    index: 1,
                    term: 1,
                    data: vec![42; length],
                    ..Default::default()
                }],
                ..Default::default()
            };
            let two_buffer = || {
                Packet {
                    version: 1,
                    group: 17,
                    message: black_box(&message).encode_to_vec().into(),
                }
                .encode_to_vec()
            };
            let direct = || encode_packet(17, black_box(&message)).unwrap();
            assert_eq!(two_buffer(), direct());
            let iterations = if length < 8192 { 20_000 } else { 256 };
            let mut samples = [Vec::new(), Vec::new()];
            for pass in 0..7 {
                for offset in 0..2 {
                    let mode = (pass + offset) % 2;
                    let start = Instant::now();
                    for _ in 0..iterations {
                        black_box(if mode == 0 { two_buffer() } else { direct() });
                    }
                    samples[mode].push(start.elapsed().as_nanos() as f64 / iterations as f64);
                }
            }
            for sample in &mut samples {
                sample.sort_by(f64::total_cmp);
            }
            println!(
                "{length},{iterations},{:.1},{:.1}",
                samples[0][3], samples[1][3]
            );
        }
    }

    #[test]
    fn packet_encoding_preserves_wire_bytes_and_bounds() {
        use super::*;
        for group in [0, 17, u64::MAX] {
            for length in [0, 1, 127, 128, 16384] {
                let message = Message {
                    context: vec![42; length],
                    ..Default::default()
                };
                let expected = Packet {
                    version: 1,
                    group,
                    message: message.encode_to_vec().into(),
                }
                .encode_to_vec();
                assert_eq!(encode_packet(group, &message).unwrap(), expected);
            }
        }
        let oversized = Message {
            context: vec![0; LIMIT],
            ..Default::default()
        };
        assert!(encode_packet(17, &oversized).is_err());
    }

    use super::*;
    // A spawned child can briefly retain another thread's file locks before
    // exec closes inherited descriptors. Keep process creation exclusive with
    // these WAL fixtures; ordinary file tests can still run together.
    pub(super) static PROCESS_FIXTURE: std::sync::RwLock<()> = std::sync::RwLock::new(());

    #[derive(Default)]
    struct VectoredProbe {
        bytes: Vec<u8>,
        calls: usize,
        max_buffers: usize,
        short: bool,
    }
    impl Write for VectoredProbe {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            panic!("the entry writer must use vectored I/O");
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
        fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> std::io::Result<usize> {
            self.calls += 1;
            self.max_buffers = self.max_buffers.max(buffers.len());
            assert!(buffers.iter().all(|buffer| !buffer.is_empty()));
            if self.short && self.calls.is_multiple_of(5) {
                return Err(std::io::ErrorKind::Interrupted.into());
            }
            let mut remaining = if self.short { 17 } else { usize::MAX };
            let before = self.bytes.len();
            for buffer in buffers {
                let count = remaining.min(buffer.len());
                self.bytes.extend_from_slice(&buffer[..count]);
                remaining -= count;
                if remaining == 0 {
                    break;
                }
            }
            Ok(self.bytes.len() - before)
        }
    }

    #[test]
    fn vectored_parts_bound_descriptors_and_skip_empty_segments() {
        for count in [0usize, 1, 63, 64, 65, 129, 4097] {
            let parts: Vec<_> = (0..count)
                .map(|index| vec![index as u8; index % 13 + 1])
                .collect();
            let expected = parts.concat();
            let mut probe = VectoredProbe::default();
            write_parts_vectored(
                &mut probe,
                parts.iter().flat_map(|part| [&[][..], part.as_slice()]),
            )
            .unwrap();
            assert_eq!(probe.bytes, expected);
            assert_eq!(probe.calls, count.div_ceil(64));
            assert!(probe.max_buffers <= 64);
        }
    }

    #[test]
    fn vectored_parts_resume_short_and_interrupted_writes_across_chunks() {
        let parts: Vec<_> = (0..257).map(|index| vec![index as u8; 31]).collect();
        let mut probe = VectoredProbe {
            short: true,
            ..Default::default()
        };
        write_parts_vectored(&mut probe, parts.iter().map(Vec::as_slice)).unwrap();
        assert_eq!(probe.bytes, parts.concat());
        assert!(probe.calls > parts.len());
        assert_eq!(probe.max_buffers, 64);
    }

    #[test]
    fn vectored_parts_stop_on_zero_or_failed_writes() {
        struct Failed(std::io::ErrorKind);
        impl Write for Failed {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                if self.0 == std::io::ErrorKind::WriteZero {
                    Ok(0)
                } else {
                    Err(self.0.into())
                }
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        for kind in [std::io::ErrorKind::WriteZero, std::io::ErrorKind::Other] {
            assert_eq!(
                write_parts_vectored(&mut Failed(kind), [&[1, 2][..], &[3][..]])
                    .unwrap_err()
                    .kind(),
                kind
            );
        }
    }

    fn path(label: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "peer-wal-{label}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ))
    }
    fn options(path: PathBuf) -> PeerOptions {
        PeerOptions {
            group_id: 1,
            node_id: 1,
            voters: vec![1],
            wal_path: path,
        }
    }
    #[test]
    fn entry_record_writer_matches_canonical_protobuf_without_payload_staging() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let entries: Vec<_> = (1..=32)
            .map(|index| Entry {
                term: 3,
                index,
                data: vec![index as u8; 65536],
                ..Default::default()
            })
            .collect();
        let record = batch(
            &config,
            Some(&HardState {
                term: 3,
                vote: 1,
                commit: 32,
            }),
            &entries,
        );
        let mut expected = record.clone();
        expected.permitted.clone_from(&peer.journal.permitted);
        let expected = expected.encode_to_vec();
        let start = peer.journal.length as usize;
        let mut metadata = Vec::new();
        peer.journal
            .write_record_into(&record, &mut metadata)
            .unwrap();
        assert!(metadata.capacity() < 4096);

        let bytes = std::fs::read(config.wal_path).unwrap();
        let frame = &bytes[start..];
        assert_eq!(&frame[..4], MAGIC);
        assert_eq!(
            u32::from_be_bytes(frame[4..8].try_into().unwrap()) as usize,
            expected.len()
        );
        assert_eq!(
            u64::from_be_bytes(frame[8..16].try_into().unwrap()),
            digest(&frame[..8])
        );
        assert_eq!(
            u64::from_be_bytes(frame[16..24].try_into().unwrap()),
            digest(&expected)
        );
        assert_eq!(&frame[24..], expected);
    }
    #[test]
    fn decoded_entry_writer_matches_every_canonical_entry_field() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let entries: Vec<_> = (1..=32)
            .map(|index| {
                if index % 2 == 0 {
                    Entry {
                        entry_type: EntryType::EntryConfChange as i32,
                        term: 3,
                        index,
                        data: vec![index as u8; 65536],
                        context: vec![index as u8 + 1; 64],
                        sync_log: true,
                    }
                } else {
                    Entry {
                        term: 3,
                        index,
                        data: vec![index as u8; 65536],
                        ..Default::default()
                    }
                }
            })
            .collect();
        let state = HardState {
            term: 3,
            vote: 1,
            commit: 32,
        };
        let mut envelope = batch(&config, Some(&state), &[]);
        envelope.permitted.clone_from(&peer.journal.permitted);
        let mut expected = batch(&config, Some(&state), &entries);
        expected.permitted.clone_from(&peer.journal.permitted);
        let expected = expected.encode_to_vec();
        let start = peer.journal.length as usize;
        let mut metadata = Vec::new();
        peer.journal
            .write_decoded_entry_record_into(&envelope, &entries, &mut metadata)
            .unwrap();
        assert!(metadata.capacity() < 4096);

        let bytes = std::fs::read(config.wal_path).unwrap();
        let frame = &bytes[start..];
        assert_eq!(&frame[..4], MAGIC);
        assert_eq!(
            u32::from_be_bytes(frame[4..8].try_into().unwrap()) as usize,
            expected.len()
        );
        assert_eq!(
            u64::from_be_bytes(frame[8..16].try_into().unwrap()),
            digest(&frame[..8])
        );
        assert_eq!(
            u64::from_be_bytes(frame[16..24].try_into().unwrap()),
            digest(&expected)
        );
        assert_eq!(&frame[24..], expected);
    }
    #[cfg(unix)]
    #[test]
    fn entry_writers_preserve_canonical_bytes_across_vector_boundaries() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for chained in [false, true] {
            for count in [1, 15, 16, 31, 32, 63, 64, 65, 129] {
                let directory = tempfile::tempdir().unwrap();
                let config = options(directory.path().join("peer.wal"));
                let tuning = PeerTuning {
                    wal_zero_fill_bytes: chained.then_some(4096),
                    ..Default::default()
                };
                let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning).unwrap();
                let entries: Vec<_> = (0..count)
                    .map(|index| Entry {
                        entry_type: index % 3,
                        term: u64::MAX,
                        index: index as u64 + 127,
                        data: vec![index as u8; (index as usize % 4) * 128],
                        context: vec![index as u8; (index as usize % 3) * 64],
                        sync_log: index % 2 == 0,
                    })
                    .collect();
                let mut encoded = batch(&config, None, &entries);
                encoded.permitted.clone_from(&peer.journal.permitted);
                encoded.durable_commands = true;
                encoded.witness_identity = vec![1, 2, 3];
                let expected = encoded.encode_to_vec();
                let mut decoded = encoded.clone();
                decoded.entries.clear();
                let mut metadata = Vec::new();
                for use_decoded in [false, true] {
                    let start = peer.journal.length as usize;
                    if use_decoded {
                        peer.journal
                            .write_decoded_entry_record_into(&decoded, &entries, &mut metadata)
                            .unwrap();
                    } else {
                        peer.journal
                            .write_entry_record_into(&encoded, &mut metadata)
                            .unwrap();
                    }
                    let bytes = std::fs::read(&config.wal_path).unwrap();
                    let frame = &bytes[start..peer.journal.length as usize];
                    assert_eq!(&frame[..4], peer.journal.magic());
                    assert_eq!(
                        u32::from_be_bytes(frame[4..8].try_into().unwrap()) as usize,
                        expected.len()
                    );
                    assert_eq!(
                        u64::from_be_bytes(frame[8..16].try_into().unwrap()),
                        digest(&frame[..8])
                    );
                    assert_eq!(
                        u64::from_be_bytes(frame[16..24].try_into().unwrap()),
                        digest(&expected)
                    );
                    assert_eq!(&frame[24..24 + expected.len()], expected);
                    let tail: &[u8] = if chained { &[FRAME_END] } else { &[] };
                    assert_eq!(&frame[24 + expected.len()..], tail);
                }
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn large_ready_recovers_after_bounded_vector_writes() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for chained in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let tuning = PeerTuning {
                wal_zero_fill_bytes: chained.then_some(4096),
                ..Default::default()
            };
            let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning).unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            let payloads: Vec<_> = (0..4097u64)
                .map(|index| index.to_be_bytes().to_vec())
                .collect();
            for payload in &payloads {
                peer.propose(payload.clone()).unwrap();
            }
            let barriers = peer.journal.barriers;
            let mut applied = Vec::new();
            peer.process_ready(|_, data| {
                if !data.is_empty() {
                    applied.push(data.to_vec());
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(applied, payloads);
            assert_eq!(peer.journal.barriers, barriers + 1);
            drop(peer);
            let mut peer = DurablePeer::open_with_tuning(config, tuning).unwrap();
            peer.campaign().unwrap();
            let mut restored = Vec::new();
            peer.process_ready(|_, data| {
                if !data.is_empty() {
                    restored.push(data.to_vec());
                }
                Ok(())
            })
            .unwrap();
            assert_eq!(restored, payloads);
        }
    }
    #[test]
    fn snapshot_record_writer_matches_canonical_protobuf_without_payload_staging() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let mut record = batch(
            &config,
            Some(&HardState {
                term: 3,
                vote: 1,
                commit: 9,
            }),
            &[],
        );
        record.version = 3;
        record.snapshot = vec![42; SNAPSHOT_FRAGMENT_BYTES].into();
        record.snapshot_offset = SNAPSHOT_FRAGMENT_BYTES as u64;
        record.snapshot_total = 2 * SNAPSHOT_FRAGMENT_BYTES as u64;
        record.snapshot_digest = digest(&record.snapshot);
        let mut expected = record.clone();
        expected.permitted.clone_from(&peer.journal.permitted);
        let expected = expected.encode_to_vec();
        let start = peer.journal.length as usize;
        let mut metadata = Vec::new();
        peer.journal
            .write_snapshot_record_into(&record, &mut metadata)
            .unwrap();
        assert!(metadata.capacity() < 4096);

        let bytes = std::fs::read(config.wal_path).unwrap();
        let frame = &bytes[start..];
        assert_eq!(&frame[..4], MAGIC);
        assert_eq!(
            u32::from_be_bytes(frame[4..8].try_into().unwrap()) as usize,
            expected.len()
        );
        assert_eq!(
            u64::from_be_bytes(frame[8..16].try_into().unwrap()),
            digest(&frame[..8])
        );
        assert_eq!(
            u64::from_be_bytes(frame[16..24].try_into().unwrap()),
            digest(&expected)
        );
        assert_eq!(&frame[24..], expected);
    }
    #[test]
    fn checkpoint_rewrite_bounds_suffix_batches_and_replays_committed_entries() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for (count, width, expected_records) in [
            (0, 64, 0),
            (2048, 64, 2),
            (64, 32768, 3),
            (3, 2 * 1024 * 1024, 3),
        ] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let mut peer = DurablePeer::open(config.clone()).unwrap();
            let snapshot = Snapshot {
                data: b"base".to_vec(),
                metadata: Some(SnapshotMetadata {
                    index: 1,
                    term: 1,
                    conf_state: Some(ConfState {
                        voters: vec![1],
                        ..Default::default()
                    }),
                }),
            };
            let entries: Vec<_> = (0..count)
                .map(|i| Entry {
                    index: i as u64 + 2,
                    term: 1,
                    data: vec![i as u8; width],
                    ..Default::default()
                })
                .collect();
            let committed = if count == 2048 { count / 2 } else { count };
            let hard = HardState {
                term: 1,
                vote: 1,
                commit: committed as u64 + 1,
            };
            let individual_bytes: usize = entries
                .iter()
                .map(|entry| {
                    let mut record = batch(&config, None, std::slice::from_ref(entry));
                    record.permitted.clone_from(&peer.journal.permitted);
                    24 + record.encoded_len()
                })
                .sum();
            let snapshot_wire: prost::bytes::Bytes = snapshot.encode_to_vec().into();
            peer.journal
                .rewrite(
                    &config,
                    &snapshot,
                    snapshot_wire.clone(),
                    &hard,
                    &entries,
                    None,
                    &[],
                )
                .unwrap();
            assert_eq!(snapshot_wire.as_ref(), snapshot.encode_to_vec());
            let bytes = std::fs::read(&config.wal_path).unwrap();
            let mut offset = 0;
            let mut records = 0;
            let mut suffix_bytes = 0;
            let mut decoded = Vec::new();
            while offset < bytes.len() {
                let length =
                    u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
                assert!(length <= LIMIT);
                let record = WalBatch::decode(&bytes[offset + 24..offset + 24 + length]).unwrap();
                if !record.entries.is_empty() {
                    assert!(record.entries.len() <= 1024);
                    assert!(length <= 1024 * 1024 || record.entries.len() == 1);
                    records += 1;
                    suffix_bytes += 24 + length;
                    decoded.extend(
                        record
                            .entries
                            .iter()
                            .map(|entry| Entry::decode(entry.clone()).unwrap()),
                    );
                }
                offset += 24 + length;
            }
            assert_eq!(records, expected_records);
            assert_eq!(decoded, entries);
            assert!(suffix_bytes <= individual_bytes);
            if count > expected_records {
                assert!(suffix_bytes < individual_bytes);
            }
            println!(
                "suffix_entries={count} value_bytes={width} individual_bytes={individual_bytes} batched_bytes={suffix_bytes} records={records}"
            );
            if count == 0 {
                let oversized = Entry {
                    index: 2,
                    term: 1,
                    data: vec![0; LIMIT],
                    ..Default::default()
                };
                assert!(peer
                    .journal
                    .rewrite(
                        &config,
                        &snapshot,
                        snapshot_wire.clone(),
                        &hard,
                        &[oversized],
                        None,
                        &[],
                    )
                    .is_err());
                assert_eq!(std::fs::read(&config.wal_path).unwrap(), bytes);
                assert_eq!(peer.persisted_wal_bytes().unwrap(), bytes.len() as u64);
            }
            drop(peer);
            let mut restored = DurablePeer::open(config).unwrap();
            let mut applied = 0;
            let mut snapshot_seen = false;
            restored
                .process_ready_with_snapshot_reader(
                    |id, data| {
                        assert_eq!(id.index, entries[applied].index);
                        assert_eq!(data, entries[applied].data);
                        applied += 1;
                        Ok(())
                    },
                    |id, reader, length| {
                        assert_eq!(id.index, 1);
                        assert_eq!(length, 4);
                        let mut data = Vec::new();
                        reader.read_to_end(&mut data).unwrap();
                        assert_eq!(data, b"base");
                        snapshot_seen = true;
                        Ok(())
                    },
                )
                .unwrap();
            assert!(snapshot_seen);
            assert_eq!(applied, committed);
            assert_eq!(restored.commit_index(), committed as u64 + 1);
        }
    }

    #[test]
    fn received_payload_reuse_keeps_commit_floor_and_manifest_checks() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        peer.propose(vec![7]).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let hard = peer.store.initial_state().unwrap().hard_state;
        assert!(hard.commit > 1);
        let mut reader = std::io::repeat(19).take(1024 * 1024);
        let payload =
            checkpoint_file::Blob::capture(&peer.store.payload_directory, &mut reader, 1024 * 1024)
                .unwrap();
        let mut snapshot = Snapshot {
            metadata: Some(SnapshotMetadata {
                index: hard.commit - 1,
                term: hard.term,
                conf_state: Some(ConfState {
                    voters: vec![1],
                    ..Default::default()
                }),
            }),
            ..Default::default()
        };
        let mut record = batch(&config, Some(&hard), &[]);
        record.version = 4;
        record.snapshot = snapshot.encode_to_vec().into();
        record.payload_manifest = payload.manifest.encode_to_vec();
        let before = peer.store.first_index().unwrap();
        assert!(install_received(
            &peer.store,
            &record,
            Arc::new(snapshot.clone()),
            Some(Arc::clone(&payload)),
        )
        .is_err());
        assert_eq!(peer.store.first_index().unwrap(), before);
        assert!(peer.store.checkpoint.lock().unwrap().is_none());

        snapshot.metadata.as_mut().unwrap().index = hard.commit;
        record.snapshot = snapshot.encode_to_vec().into();
        record.payload_manifest.push(0);
        assert!(install_received(
            &peer.store,
            &record,
            Arc::new(snapshot.clone()),
            Some(Arc::clone(&payload)),
        )
        .is_err());
        assert_eq!(peer.store.first_index().unwrap(), before);
        assert!(peer.store.checkpoint.lock().unwrap().is_none());

        record.payload_manifest = payload.manifest.encode_to_vec();
        let snapshot = Arc::new(snapshot);
        install_received(
            &peer.store,
            &record,
            Arc::clone(&snapshot),
            Some(Arc::clone(&payload)),
        )
        .unwrap();
        assert!(Arc::ptr_eq(
            peer.store.checkpoint.lock().unwrap().as_ref().unwrap(),
            &snapshot
        ));
        let installed = peer.store.payload.lock().unwrap().clone().unwrap();
        assert!(
            Arc::ptr_eq(&installed, &payload),
            "validated payload must be reused"
        );
        assert_eq!(peer.store.first_index().unwrap(), hard.commit + 1);

        // Reopening from a durable manifest must still validate the whole file.
        let mut damaged = std::fs::OpenOptions::new()
            .write(true)
            .open(peer.store.payload_directory.join(&payload.manifest.name))
            .unwrap();
        damaged.write_all(&[0]).unwrap();
        assert!(checkpoint_file::Blob::open(
            &peer.store.payload_directory,
            &record.payload_manifest
        )
        .is_err());
    }

    #[test]
    fn decoded_installation_enforces_the_journal_state_checks() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for case in 0..6 {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("live.wal"));
            let live = DurablePeer::open(config.clone()).unwrap();
            let replay = DurablePeer::open(options(directory.path().join("replay.wal"))).unwrap();
            let mut entries = vec![Entry {
                term: 1,
                index: 1,
                data: vec![7; 64 * 1024],
                ..Default::default()
            }];
            let mut hard = HardState {
                term: 1,
                vote: 1,
                commit: 1,
            };
            match case {
                1 => entries[0].index = 2,
                2 => entries[0].term = 0,
                3 => hard.commit = 2,
                4 => hard.vote = 99,
                5 => {
                    entries[0].entry_type = EntryType::EntryConfChangeV2 as i32;
                    entries[0].data = vec![0xff];
                }
                _ => {}
            }
            let record = batch(&config, Some(&hard), &entries);
            let decoded = install_decoded(
                &live.store,
                &record,
                SnapshotSource::Journal,
                &entries,
                Some(hard),
            );
            let encoded = install(&replay.store, &record);
            assert_eq!(decoded.is_ok(), case == 0, "case {case}");
            assert_eq!(decoded.is_ok(), encoded.is_ok(), "case {case}");
            assert_eq!(
                live.store.initial_state().unwrap().hard_state,
                replay.store.initial_state().unwrap().hard_state,
            );
            assert_eq!(
                live.store.last_index().unwrap(),
                replay.store.last_index().unwrap(),
            );
            if case == 0 {
                assert_eq!(
                    live.store
                        .entries(1, 2, None, raft_core::GetEntriesContext::empty(false))
                        .unwrap(),
                    entries,
                );
            }
        }
    }

    #[test]
    fn ready_metadata_update_preserves_payload_buffers_and_wal_bytes() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let entries = vec![Entry {
            term: 1,
            index: 1,
            data: vec![7; 1024 * 1024],
            ..Default::default()
        }];
        let hard = HardState {
            term: 1,
            vote: 1,
            commit: 1,
        };
        let mut record = batch(&config, Some(&hard), &entries);
        let payload = record.entries[0].as_ptr();
        let mut expected = record.clone();
        expected.permitted = peer.journal.permitted.clone();
        let offset = peer.journal.length as usize;
        peer.journal
            .append_ready(&mut record, &HardState::default())
            .unwrap();
        assert_eq!(record.entries[0].as_ptr(), payload);
        assert_eq!(record, expected);
        let bytes = std::fs::read(&config.wal_path).unwrap();
        assert_eq!(&bytes[offset + 24..], expected.encode_to_vec());
        drop(peer);
        let mut recovered = DurablePeer::open(config).unwrap();
        let mut applied = Vec::new();
        recovered
            .process_ready(|_, data| {
                applied.push(data.to_vec());
                Ok(())
            })
            .unwrap();
        assert_eq!(applied, vec![entries[0].data.clone()]);
    }

    #[test]
    fn split_writes_restore_entry_buffers_after_success_and_io_failure() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for fail_write in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let mut peer = DurablePeer::open(config.clone()).unwrap();
            let entries: Vec<_> = (1..=9)
                .map(|index| Entry {
                    term: 1,
                    index,
                    data: vec![index as u8; 1024 * 1024],
                    ..Default::default()
                })
                .collect();
            // No hard-state prefix: a read-only file fails inside the entry chunk.
            let mut record = batch(&config, None, &entries);
            let pointers: Vec<_> = record.entries.iter().map(|e| e.as_ptr()).collect();
            let expected = record.entries.clone();
            let before = std::fs::read(&config.wal_path).unwrap();
            if fail_write {
                peer.journal.file = File::open(&config.wal_path).unwrap().into();
            }
            let result = peer
                .journal
                .append_ready(&mut record, &HardState::default());
            assert_eq!(result.is_err(), fail_write);
            assert_eq!(record.entries, expected);
            assert_eq!(
                record
                    .entries
                    .iter()
                    .map(|e| e.as_ptr())
                    .collect::<Vec<_>>(),
                pointers
            );
            let bytes = std::fs::read(&config.wal_path).unwrap();
            if fail_write {
                assert_eq!(bytes, before);
            } else {
                let mut offset = before.len();
                let mut decoded_entries = Vec::new();
                let mut chunks = 0;
                while offset < bytes.len() {
                    let size = u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap())
                        as usize;
                    assert!(size <= LIMIT);
                    let payload = &bytes[offset + 24..offset + 24 + size];
                    let decoded = WalBatch::decode(payload).unwrap();
                    assert_eq!(decoded.encode_to_vec(), payload);
                    assert_eq!(decoded.permitted, peer.journal.permitted);
                    decoded_entries.extend(decoded.entries);
                    offset += 24 + size;
                    chunks += 1;
                }
                assert!(chunks > 1);
                assert_eq!(decoded_entries, expected);
            }
        }
    }

    #[test]
    fn oversized_ready_limits_refuse_before_writing_any_prefix() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = path("append-bound-preflight");
        std::fs::create_dir(&root).unwrap();
        let config = options(root.join("peer.wal"));
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let before = std::fs::read(&config.wal_path).unwrap();
        let hard = HardState {
            term: 2,
            vote: 1,
            commit: 9,
        };
        let entries: Vec<_> = (1..=9)
            .map(|index| Entry {
                term: 2,
                index,
                data: vec![7; 1024 * 1024],
                ..Default::default()
            })
            .collect();
        let mut record = batch(&config, Some(&hard), &entries);
        let saved_length = peer.journal.length;
        peer.journal.length = WAL_LIMIT - 1024;
        assert!(peer
            .journal
            .append_ready(&mut record, &HardState::default())
            .is_err());
        assert_eq!(std::fs::read(&config.wal_path).unwrap(), before);
        peer.journal.length = saved_length;
        let mut too_large = record;
        too_large.entries.push(vec![0; LIMIT].into());
        assert!(peer
            .journal
            .append_ready(&mut too_large, &HardState::default())
            .is_err());
        assert_eq!(std::fs::read(&config.wal_path).unwrap(), before);
        drop(peer);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn follower_command_commit_uses_next_append_or_its_own_barrier() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = tempfile::tempdir().unwrap();
        let window = Duration::from_secs(10);
        let step = |peer: &mut DurablePeer, message: Message| {
            let version = if message.entries.iter().any(commands::is_command) {
                7
            } else {
                1
            };
            peer.step(&encode_envelope(version, 1, &message).unwrap())
                .unwrap();
        };
        let append = |index, commit| Message {
            from: 1,
            to: 2,
            term: 2,
            index: index - 1,
            log_term: if index == 1 { 0 } else { 2 },
            commit,
            msg_type: MessageType::MsgAppend as i32,
            entries: vec![Entry {
                term: 2,
                index,
                context: PeerProposalOptions {
                    durable_command: true,
                    ..Default::default()
                }
                .context(),
                data: vec![index as u8],
                ..Default::default()
            }],
            ..Default::default()
        };
        for next_append in [false, true] {
            let config = PeerOptions {
                group_id: 1,
                node_id: 2,
                voters: vec![1, 2, 3],
                wal_path: root.path().join(format!("follower-{next_append}.wal")),
            };
            let mut peer = DurablePeer::open_with_tuning(
                config,
                PeerTuning {
                    follower_command_sync_window: window,
                    ..Default::default()
                },
            )
            .unwrap();
            step(&mut peer, append(1, 0));
            peer.process_ready(|_, _| panic!("uncommitted command applied"))
                .unwrap();
            let barriers = peer.persisted_wal_barriers().unwrap();
            step(
                &mut peer,
                Message {
                    from: 1,
                    to: 2,
                    term: 2,
                    commit: 1,
                    msg_type: MessageType::MsgHeartbeat as i32,
                    ..Default::default()
                },
            );
            peer.process_ready(|_, _| panic!("command applied before the barrier"))
                .unwrap();
            assert_eq!(peer.persisted_wal_barriers().unwrap(), barriers);
            assert!(!peer.has_ready());

            if next_append {
                step(&mut peer, append(2, 1));
            } else {
                peer.deferred_follower_commit.as_mut().unwrap().1 -= window;
            }
            assert!(peer.has_ready());
            let mut applied = Vec::new();
            peer.process_ready(|id, data| {
                applied.push((id.index, data.to_vec()));
                Ok(())
            })
            .unwrap();
            assert_eq!(applied, [(1, vec![1])]);
            assert_eq!(peer.persisted_wal_barriers().unwrap(), barriers + 1);
            assert_eq!(peer.command_commit_synced, 1);
        }
    }

    #[test]
    fn heartbeat_commit_cannot_exceed_the_local_log() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = tempfile::tempdir().unwrap();
        let config = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: root.path().join("peer.wal"),
        };
        let packet = |message: Message| {
            Packet {
                version: 1,
                group: 1,
                message: message.encode_to_vec().into(),
            }
            .encode_to_vec()
        };
        let heartbeat = |term, commit| {
            packet(Message {
                from: 1,
                to: 2,
                term,
                commit,
                msg_type: MessageType::MsgHeartbeat as i32,
                ..Default::default()
            })
        };
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let before = std::fs::read(&config.wal_path).unwrap();
        assert!(peer.step(&heartbeat(2, 1)).is_err());
        assert_eq!(peer.term(), 0);
        assert_eq!(peer.commit_index(), 0);
        assert_eq!(std::fs::read(&config.wal_path).unwrap(), before);

        peer.step(&packet(Message {
            from: 1,
            to: 2,
            term: 2,
            msg_type: MessageType::MsgAppend as i32,
            entries: vec![Entry {
                term: 2,
                index: 1,
                data: vec![17],
                ..Default::default()
            }],
            ..Default::default()
        }))
        .unwrap();
        // The appended entry is still unstable; a matching heartbeat is valid.
        peer.step(&heartbeat(2, 1)).unwrap();
        let mut applied = Vec::new();
        peer.process_ready(|id, bytes| {
            applied.push((id.index, bytes.to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(applied, vec![(1, vec![17])]);
        let before = std::fs::read(&config.wal_path).unwrap();
        for commit in [2, u64::MAX] {
            assert!(peer.step(&heartbeat(3, commit)).is_err());
            assert_eq!(peer.term(), 2);
            assert_eq!(peer.commit_index(), 1);
            assert_eq!(std::fs::read(&config.wal_path).unwrap(), before);
        }
        peer.tick().unwrap();
        drop(peer);
        let mut peer = DurablePeer::open(config).unwrap();
        let mut replayed = Vec::new();
        peer.process_ready(|id, bytes| {
            replayed.push((id.index, bytes.to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(replayed, applied);
        assert!(peer.step(&heartbeat(3, 2)).is_err());
        peer.step(&heartbeat(2, 1)).unwrap();
        peer.process_ready(|_, _| panic!("heartbeat replayed an applied entry"))
            .unwrap();
    }

    #[test]
    fn accumulated_append_packets_persist_beyond_one_record() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = path("many-append-records");
        std::fs::create_dir(&root).unwrap();
        let config = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: root.join("peer.wal"),
        };
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        for index in 1..=9 {
            let packet = Packet {
                version: 1,
                group: 1,
                message: Message {
                    from: 1,
                    to: 2,
                    term: 2,
                    msg_type: MessageType::MsgAppend as i32,
                    index: index - 1,
                    log_term: if index == 1 { 0 } else { 2 },
                    commit: index,
                    entries: vec![Entry {
                        term: 2,
                        index,
                        data: vec![index as u8; 1024 * 1024],
                        ..Default::default()
                    }],
                    ..Default::default()
                }
                .encode_to_vec()
                .into(),
            }
            .encode_to_vec();
            peer.step(&packet).unwrap();
        }
        let mut applied = Vec::new();
        peer.process_ready(|id, bytes| {
            assert_eq!(bytes, vec![id.index as u8; 1024 * 1024]);
            applied.push(id.index);
            Ok(())
        })
        .unwrap();
        assert_eq!(applied, (1..=9).collect::<Vec<_>>());
        drop(peer);
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let mut replayed = Vec::new();
        peer.process_ready(|id, bytes| {
            assert_eq!(bytes, vec![id.index as u8; 1024 * 1024]);
            replayed.push(id.index);
            Ok(())
        })
        .unwrap();
        assert_eq!(replayed, applied);
        drop(peer);
        let bytes = std::fs::read(&config.wal_path).unwrap();
        let mut offset = 0;
        let mut records = 0;
        while offset < bytes.len() {
            let length =
                u32::from_be_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
            assert!(length <= LIMIT);
            offset += 24 + length;
            records += 1;
            std::fs::write(&config.wal_path, &bytes[..offset]).unwrap();
            let mut peer = DurablePeer::open(config.clone()).unwrap();
            let mut count = 0;
            peer.process_ready(|_, _| {
                count += 1;
                Ok(())
            })
            .unwrap();
            assert!(
                count == 0 || count == 9,
                "commit watermark precedes durable entries"
            );
            drop(peer);
        }
        assert!(records >= 5);
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn incoming_snapshot_restore_failure_is_durable_and_returns_no_acknowledgment() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = path("restore-directory");
        std::fs::create_dir(&root).unwrap();
        let wal = root.join("peer.wal");
        let config = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: wal,
        };
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let snapshot = Snapshot {
            data: 42u64.to_be_bytes().to_vec(),
            metadata: Some(SnapshotMetadata {
                index: 9,
                term: 4,
                conf_state: Some(ConfState {
                    voters: vec![1, 2, 3],
                    ..Default::default()
                }),
            }),
        };
        let packet = |snapshot: Snapshot| {
            Packet {
                version: 1,
                group: 1,
                message: Message {
                    from: 1,
                    to: 2,
                    term: 5,
                    msg_type: MessageType::MsgSnapshot as i32,
                    snapshot: Some(snapshot),
                    ..Default::default()
                }
                .encode_to_vec()
                .into(),
            }
            .encode_to_vec()
        };
        let before = std::fs::read(&config.wal_path).unwrap();
        let mut wrong = snapshot.clone();
        wrong.mut_metadata().mut_conf_state().voters = vec![1, 2];
        assert!(peer.step(&packet(wrong)).is_err());
        let mut wrong = snapshot.clone();
        wrong.mut_metadata().term = 6;
        assert!(peer.step(&packet(wrong)).is_err());
        assert_eq!(std::fs::read(&config.wal_path).unwrap(), before);
        peer.step(&packet(snapshot)).unwrap();
        assert!(peer
            .process_ready_with_snapshot(
                |_, _| Ok(()),
                |_, _| Err(storage_error("injected restore failure"))
            )
            .is_err());
        assert!(peer.tick().is_err());
        drop(peer);
        let mut restored = DurablePeer::open(config).unwrap();
        let mut seen = false;
        restored
            .process_ready_with_snapshot(
                |_, _| Ok(()),
                |id, bytes| {
                    assert_eq!(id.index, 9);
                    assert_eq!(id.term, 4);
                    assert_eq!(bytes, 42u64.to_be_bytes());
                    seen = true;
                    Ok(())
                },
            )
            .unwrap();
        assert!(seen);
        drop(restored);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    #[ignore = "child process used by checkpoint crash-boundary test"]
    fn checkpoint_crash_child() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let Some(path) = std::env::var_os("MATRIXRAFT_CHECKPOINT_TEST_WAL") else {
            return;
        };
        let segmented =
            std::env::var("MATRIXRAFT_CHECKPOINT_TEST_SEGMENTS").is_ok_and(|value| value == "1");
        let zero = std::env::var_os("MATRIXRAFT_CHECKPOINT_TEST_ZERO").is_some();
        let tuning = PeerTuning {
            wal_segment_bytes: segmented.then_some(4096),
            wal_zero_fill_bytes: zero.then_some(4096),
            max_log_cache_bytes: segmented.then_some(4096),
            ..Default::default()
        };
        if std::env::var_os("MATRIXRAFT_CHECKPOINT_TEST_RECOVER").is_some() {
            let _peer = DurablePeer::open_with_tuning(
                options(PathBuf::from(path)),
                PeerTuning {
                    open_mode: PeerOpenMode::RecoverFromCheckpoint,
                    ..tuning
                },
            )
            .unwrap();
            panic!("checkpoint recovery crash hook did not run");
        }
        let mut peer = DurablePeer::open_with_tuning(options(PathBuf::from(path)), tuning).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let size: usize = std::env::var("MATRIXRAFT_CHECKPOINT_TEST_SIZE")
            .unwrap_or_default()
            .parse()
            .unwrap_or(0);
        let bytes = if size == 0 {
            7u64.to_be_bytes().to_vec()
        } else {
            vec![7; size]
        };
        if std::env::var_os("MATRIXRAFT_CHECKPOINT_TEST_FILE").is_some() {
            peer.checkpoint_from_reader(&mut bytes.as_slice(), bytes.len() as u64)
                .unwrap();
        } else {
            peer.checkpoint(bytes).unwrap();
        }
        panic!("checkpoint crash hook did not run");
    }
    #[test]
    fn checkpoint_recovery_process_crashes_preserve_replay_floors() {
        use std::cell::RefCell;
        let _fixture = PROCESS_FIXTURE.write().unwrap();
        for format in 0..6 {
            let segmented = format >= 3;
            let format = format % 3;
            let mut phases = vec!["before_sync", "before_publish", "after_publish"];
            if format == 1 {
                phases.push("during_write");
            } else if format == 2 {
                phases.push("after_payload_sync");
            }
            for phase in phases {
                let directory = tempfile::tempdir().unwrap();
                let wal = directory.path().join("peer.wal");
                let config = options(wal.clone());
                let mut peer = DurablePeer::open_with_tuning(
                    config.clone(),
                    PeerTuning {
                        open_mode: PeerOpenMode::CreateNew { applied_index: 0 },
                        wal_segment_bytes: segmented.then_some(4096),
                        max_log_cache_bytes: segmented.then_some(4096),
                        ..Default::default()
                    },
                )
                .unwrap();
                peer.campaign().unwrap();
                peer.process_ready(|_, _| Ok(())).unwrap();
                for value in 1..=2u64 {
                    peer.propose(value.to_be_bytes().to_vec()).unwrap();
                    peer.process_ready(|_, _| Ok(())).unwrap();
                }
                let length = match format {
                    0 => 16,
                    1 => 5 * 1024 * 1024,
                    _ => 8192,
                };
                let mut image = vec![0; length];
                image[..8].copy_from_slice(&1u64.to_be_bytes());
                image[8..16].copy_from_slice(&2u64.to_be_bytes());
                if format == 2 {
                    peer.checkpoint_from_reader(&mut image.as_slice(), length as u64)
                        .unwrap();
                } else {
                    peer.checkpoint(image.clone()).unwrap();
                }
                for value in 3..=4u64 {
                    peer.propose(value.to_be_bytes().to_vec()).unwrap();
                    peer.process_ready(|_, _| Ok(())).unwrap();
                }
                let floor = peer.applied_index();
                peer.set_flushed_index(floor).unwrap();
                drop(peer);
                let original = std::fs::read(&wal).unwrap();
                let child = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "peer_runtime::tests::checkpoint_crash_child",
                        "--ignored",
                        "--nocapture",
                    ])
                    .env("MATRIXRAFT_CHECKPOINT_TEST_PHASE", phase)
                    .env("MATRIXRAFT_CHECKPOINT_TEST_WAL", &wal)
                    .env("MATRIXRAFT_CHECKPOINT_TEST_RECOVER", "1")
                    .env(
                        "MATRIXRAFT_CHECKPOINT_TEST_SEGMENTS",
                        if segmented { "1" } else { "0" },
                    )
                    .output()
                    .unwrap();
                assert!(child.status.success(), "{format} {phase}: {child:?}");
                assert!(String::from_utf8_lossy(&child.stdout).contains("CHECKPOINT_CRASH_REACHED"));
                if phase != "after_publish" {
                    assert_eq!(std::fs::read(&wal).unwrap(), original);
                }
                let mut peer = DurablePeer::open_with_tuning(
                    config,
                    PeerTuning {
                        open_mode: PeerOpenMode::OpenExisting,
                        ..Default::default()
                    },
                )
                .unwrap();
                let reset = phase == "after_publish";
                assert_eq!(peer.flushed_index().unwrap(), if reset { 0 } else { floor });
                let values = RefCell::new(if reset {
                    Vec::new()
                } else {
                    vec![1u64, 2, 3, 4]
                });
                let mut restored = false;
                peer.process_ready_with_snapshot_reader(
                    |_, data| {
                        if !data.is_empty() {
                            values
                                .borrow_mut()
                                .push(u64::from_be_bytes(data.try_into().unwrap()));
                        }
                        Ok(())
                    },
                    |_, reader, length| {
                        assert_eq!(length, image.len() as u64);
                        let mut bytes = Vec::new();
                        reader.read_to_end(&mut bytes).unwrap();
                        assert_eq!(bytes, image);
                        *values.borrow_mut() = vec![1, 2];
                        restored = true;
                        Ok(())
                    },
                )
                .unwrap();
                assert_eq!(restored, reset);
                assert_eq!(values.borrow().as_slice(), [1, 2, 3, 4]);
                assert_eq!(peer.applied_index(), floor);
                peer.capture_log_reader().unwrap().verify().unwrap();
            }
        }
    }
    #[test]
    fn checkpoint_process_crashes_preserve_old_or_new_complete_history() {
        let _fixture = PROCESS_FIXTURE.write().unwrap();
        let root = path("crash-directory");
        std::fs::create_dir(&root).unwrap();
        let wal = root.join("peer.wal");
        let config = options(wal.clone());
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        for _ in 0..8 {
            peer.propose(7u64.to_be_bytes().to_vec()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        drop(peer);
        let original = std::fs::read(&wal).unwrap();
        for (phase, size, file) in [
            ("before_sync", 0, false),
            ("before_publish", 0, false),
            ("after_publish", 0, false),
            ("during_write", 9 * 1024 * 1024, false),
            ("before_sync", 9 * 1024 * 1024, false),
            ("before_publish", 9 * 1024 * 1024, false),
            ("after_publish", 9 * 1024 * 1024, false),
            ("after_payload_sync", 9 * 1024 * 1024, true),
            ("before_sync", 9 * 1024 * 1024, true),
            ("before_publish", 9 * 1024 * 1024, true),
            ("after_publish", 9 * 1024 * 1024, true),
        ] {
            std::fs::write(&wal, &original).unwrap();
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            if file {
                command.env("MATRIXRAFT_CHECKPOINT_TEST_FILE", "1");
            } else {
                command.env_remove("MATRIXRAFT_CHECKPOINT_TEST_FILE");
            }
            let child = command
                .args([
                    "--exact",
                    "peer_runtime::tests::checkpoint_crash_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env_remove("MATRIXRAFT_CHECKPOINT_TEST_RECOVER")
                .env("MATRIXRAFT_CHECKPOINT_TEST_PHASE", phase)
                .env("MATRIXRAFT_CHECKPOINT_TEST_WAL", &wal)
                .env("MATRIXRAFT_CHECKPOINT_TEST_SIZE", size.to_string())
                .output()
                .unwrap();
            assert!(child.status.success());
            assert!(String::from_utf8_lossy(&child.stdout).contains("CHECKPOINT_CRASH_REACHED"));
            if phase != "after_publish" {
                assert_eq!(std::fs::read(&wal).unwrap(), original);
            } else if size == 0 {
                assert!(std::fs::metadata(&wal).unwrap().len() < original.len() as u64);
            }
            let mut peer = DurablePeer::open(config.clone()).unwrap();
            let value = std::cell::Cell::new(0);
            let restored = std::cell::Cell::new(false);
            peer.process_ready_with_snapshot(
                |_, bytes| {
                    if !bytes.is_empty() {
                        value.set(u64::from_be_bytes(bytes.try_into().unwrap()));
                    }
                    Ok(())
                },
                |_, bytes| {
                    if size == 0 {
                        value.set(u64::from_be_bytes(bytes.try_into().unwrap()));
                    } else {
                        assert_eq!(bytes.len(), size);
                        assert!(bytes.iter().all(|b| *b == 7));
                        value.set(7);
                    }
                    restored.set(true);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(value.get(), 7);
            assert_eq!(restored.get(), phase == "after_publish");
        }
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn streamed_restore_failure_is_durable_and_emits_no_completion() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = path("stream-restore-directory");
        std::fs::create_dir(&root).unwrap();
        let config = PeerOptions {
            group_id: 1,
            node_id: 2,
            voters: vec![1, 2, 3],
            wal_path: root.join("peer.wal"),
        };
        let data = vec![42; 9 * 1024 * 1024];
        let message = Message {
            from: 1,
            to: 2,
            term: 5,
            msg_type: MessageType::MsgSnapshot as i32,
            snapshot: Some(Snapshot {
                data: data.clone(),
                metadata: Some(SnapshotMetadata {
                    index: 9,
                    term: 4,
                    conf_state: Some(ConfState {
                        voters: vec![1, 2, 3],
                        ..Default::default()
                    }),
                }),
            }),
            ..Default::default()
        };
        let mut sender = snapshot_stream::Stream::default();
        sender.start(message).unwrap();
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        let mut failed = false;
        for _ in 0..20 {
            let packets = sender.packets(1).unwrap();
            assert_eq!(packets.len(), 1);
            peer.step(&packets[0].bytes).unwrap();
            match peer.process_ready_with_snapshot(
                |_, _| Ok(()),
                |_, _| Err(storage_error("injected streamed restore failure")),
            ) {
                Err(_) => {
                    failed = true;
                    break;
                }
                Ok(packets) => {
                    for packet in packets {
                        let envelope = Packet::decode(packet.bytes.as_slice()).unwrap();
                        if envelope.version == 2 {
                            let part = snapshot_stream::Fragment::decode(envelope.message.as_ref())
                                .unwrap();
                            assert!(part.ack);
                            assert!(
                                !sender.acknowledge(&part),
                                "completion must not escape a failed restore"
                            );
                        }
                    }
                }
            }
        }
        assert!(failed);
        assert!(peer.tick().is_err());
        assert!(peer
            .process_ready_with_snapshot(|_, _| Ok(()), |_, _| Ok(()))
            .is_err());
        drop(peer);
        let mut peer = DurablePeer::open(config).unwrap();
        let mut restored = false;
        peer.process_ready_with_snapshot(
            |_, _| Ok(()),
            |id, bytes| {
                assert_eq!(id.index, 9);
                assert_eq!(bytes, data);
                restored = true;
                Ok(())
            },
        )
        .unwrap();
        assert!(restored);
        drop(peer);
        std::fs::remove_dir_all(root).unwrap();
    }
    #[test]
    fn pending_restore_shares_the_retained_checkpoint_payload() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for length in [1024 * 1024, 5 * 1024 * 1024] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let mut peer = DurablePeer::open(config.clone()).unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            let position = peer.applied_index();
            peer.checkpoint(vec![37; length]).unwrap();
            drop(peer);
            let mut restored = DurablePeer::open(config).unwrap();
            let retained = restored.store.checkpoint.lock().unwrap().clone().unwrap();
            assert!(Arc::ptr_eq(
                &retained,
                restored.pending_restore.as_ref().unwrap()
            ));
            assert_eq!(retained.data.len(), length);
            assert_eq!(restored.store.first_index().unwrap(), position + 1);
            let mut seen = false;
            restored
                .process_ready_with_snapshot_reader(
                    |_, _| panic!("unexpected suffix entry"),
                    |id, reader, size| {
                        assert_eq!(id.index, position);
                        assert_eq!(size, length as u64);
                        let mut buffer = [0; 8192];
                        let mut total = 0;
                        loop {
                            let count = reader.read(&mut buffer).unwrap();
                            if count == 0 {
                                break;
                            }
                            assert!(buffer[..count].iter().all(|b| *b == 37));
                            total += count;
                        }
                        assert_eq!(total, length);
                        seen = true;
                        Ok(())
                    },
                )
                .unwrap();
            assert!(seen);
            assert!(restored.pending_restore.is_none());
            assert_eq!(retained.data.len(), length);
        }
    }

    /// A write used to cost two durability barriers: one for the entry and a second for a record
    /// holding only the new commit index. A barrier is the expensive part of an append, so the
    /// second one halved the write rate for no durability, because the commit index is recomputed
    /// by whoever leads after a restart.
    ///
    /// The watermark is still written -- recovery still reads it when it survives -- so this
    /// asserts both halves: one barrier, and at least two records.
    #[test]
    fn a_commit_advance_is_written_without_a_barrier_of_its_own() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = DurablePeer::open(options(directory.path().join("peer.wal"))).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();

        let barriers = peer.journal.barriers;
        let records = peer.journal.records;
        let applied = peer.applied_index();
        peer.propose(vec![7; 256]).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();

        assert_eq!(
            peer.applied_index(),
            applied + 1,
            "the write must have committed and applied for this to measure a commit"
        );
        assert_eq!(
            peer.journal.barriers - barriers,
            1,
            "one write should cost one barrier, not one for the entry and one for the commit"
        );
        assert!(
            peer.journal.records - records >= 2,
            "the commit watermark must still be written, only without its own barrier"
        );
    }

    /// A leader's append packets leave before its own journal write, so replication overlaps its
    /// fsync. The Ready that wins the election carries the leader's first entry and the packets
    /// that replicate it. The sink is told the WAL length at the moment it is called: it must still
    /// be the length from before that Ready, because the entry is not written yet.
    #[test]
    fn a_leaders_append_packets_leave_before_its_journal_is_synced() {
        check_leader_early_dispatch(false);
    }

    #[test]
    fn filtered_early_dispatch_returns_other_destinations() {
        check_leader_early_dispatch(true);
    }

    fn check_leader_early_dispatch(filtered: bool) {
        use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut config = options(directory.path().join("peer.wal"));
        config.voters = vec![1, 2, 3];
        let wal = config.wal_path.clone();
        let length = |path: &std::path::Path| std::fs::metadata(path).unwrap().len();
        let mut peer = DurablePeer::open(config).unwrap();

        // (WAL length when the sink ran, WAL length just before the Ready it belongs to, packets)
        let seen = Arc::new(Mutex::new(Vec::<(u64, u64, usize)>::new()));
        let before = Arc::new(AtomicU64::new(0));
        let (log, mark, path) = (Arc::clone(&seen), Arc::clone(&before), wal.clone());
        let sink: EarlyPacketSink = Box::new(move |packets| {
            if filtered {
                assert!(packets.iter().all(|packet| packet.to == 2));
            }
            let now = std::fs::metadata(&path).unwrap().len();
            log.lock()
                .unwrap()
                .push((now, mark.load(AtomicOrdering::SeqCst), packets.len()));
            Ok(())
        });
        if filtered {
            peer.set_early_packet_sink_for_voters(sink, [2]);
        } else {
            peer.set_early_packet_sink(Some(sink));
        }

        before.store(length(&wal), AtomicOrdering::SeqCst);
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let mut won_after = None;
        for kind in [
            MessageType::MsgRequestPreVoteResponse,
            MessageType::MsgRequestVoteResponse,
        ] {
            // Read the term fresh: a pre-vote asks for the next term, and once it is granted the
            // candidate is in that term for the real vote.
            let term =
                peer.raw.raft.term + u64::from(kind == MessageType::MsgRequestPreVoteResponse);
            let grant = Message {
                msg_type: kind.into(),
                from: 2,
                to: 1,
                term,
                ..Default::default()
            };
            peer.step(&encode_packet(1, &grant).unwrap()).unwrap();
            before.store(length(&wal), AtomicOrdering::SeqCst);
            let returned = peer.process_ready(|_, _| Ok(())).unwrap();
            if peer.raw.raft.state == raft_core::StateRole::Leader {
                won_after = Some(returned);
                break;
            }
        }
        let returned = won_after.expect("the peer must have won an election to measure a leader");
        let after = length(&wal);

        let seen = seen.lock().unwrap();
        assert!(
            !seen.is_empty() && seen.iter().all(|(_, _, packets)| *packets > 0),
            "the leader's append packets must reach the sink"
        );
        for (now, ready_start, _) in seen.iter() {
            assert_eq!(
                now, ready_start,
                "the packets must leave before the journal write: the WAL was {now} long when they                  were sent and {ready_start} before the Ready"
            );
        }
        assert!(
            after > before.load(AtomicOrdering::SeqCst),
            "the winning Ready must have persisted the leader's first entry"
        );
        if filtered {
            assert!(!returned.is_empty());
            assert!(returned.iter().all(|packet| packet.to == 3));
        } else {
            assert!(
                returned.is_empty(),
                "a packet given to the sink must not also be returned"
            );
        }
    }

    #[test]
    fn early_sink_cannot_send_a_vote_before_it_is_durable() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for fail_wal in [false, true] {
            let directory = tempfile::tempdir().unwrap();
            let mut config = options(directory.path().join("peer.wal"));
            config.voters = vec![1, 2, 3];
            let mut peer = DurablePeer::open(config.clone()).unwrap();
            peer.set_early_packet_sink(Some(Box::new(|_| {
                panic!("a follower exposed a vote through the early sink");
            })));
            if fail_wal {
                peer.journal.file = File::open(&config.wal_path).unwrap().into();
            }
            let request = Message {
                msg_type: MessageType::MsgRequestVote.into(),
                from: 2,
                to: 1,
                term: 1,
                ..Default::default()
            };
            peer.step(&encode_packet(config.group_id, &request).unwrap())
                .unwrap();
            let result = peer.process_ready(|_, _| Ok(()));
            if fail_wal {
                assert!(result.is_err());
            } else {
                let packets = result.unwrap();
                assert_eq!(packets.len(), 1);
                assert_eq!(packets[0].to, 2);
                drop(peer);
                let reopened = DurablePeer::open(config).unwrap();
                let state = reopened.store.initial_state().unwrap().hard_state;
                assert_eq!((state.term, state.vote), (1, 2));
            }
        }
    }

    /// The public counters are what a host reads to see its own fsync cost.
    #[test]
    fn the_peer_reports_one_barrier_for_a_write() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = DurablePeer::open(options(directory.path().join("peer.wal"))).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let (barriers, records) = (
            peer.persisted_wal_barriers().unwrap(),
            peer.persisted_wal_records().unwrap(),
        );
        assert!(barriers > 0, "opening and electing must have synced");

        for _ in 0..3 {
            peer.propose(vec![9; 128]).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        assert_eq!(
            peer.persisted_wal_barriers().unwrap() - barriers,
            3,
            "three writes must cost three barriers"
        );
        assert!(peer.persisted_wal_records().unwrap() - records >= 3);
    }

    /// Elect node 1 leader of a three-voter group by granting its votes from node 2.
    fn elected_leader(path: PathBuf) -> DurablePeer {
        let mut peer = leader_with_pending_election_append(path);
        peer.process_ready(|_, _| Ok(())).unwrap();
        peer
    }

    fn leader_with_pending_election_append(path: PathBuf) -> DurablePeer {
        let mut config = options(path);
        config.voters = vec![1, 2, 3];
        let mut peer = DurablePeer::open(config).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        for kind in [
            MessageType::MsgRequestPreVoteResponse,
            MessageType::MsgRequestVoteResponse,
        ] {
            let term =
                peer.raw.raft.term + u64::from(kind == MessageType::MsgRequestPreVoteResponse);
            let grant = Message {
                msg_type: kind.into(),
                from: 2,
                to: 1,
                term,
                ..Default::default()
            };
            peer.step(&encode_packet(1, &grant).unwrap()).unwrap();
            if peer.raw.raft.state == raft_core::StateRole::Leader {
                return peer;
            }
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        panic!("node 1 must win the election");
    }

    /// Acknowledge, as `from`, the leader's log up to `index`.
    fn acknowledge(peer: &mut DurablePeer, from: u64, index: u64) {
        let ack = Message {
            msg_type: MessageType::MsgAppendResponse.into(),
            from,
            to: 1,
            term: peer.raw.raft.term,
            index,
            ..Default::default()
        };
        peer.step(&encode_packet(1, &ack).unwrap()).unwrap();
    }

    #[test]
    fn first_proposal_shares_the_unsent_election_append() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = leader_with_pending_election_append(directory.path().join("peer.wal"));
        let proposal = peer.propose(vec![7; 64]).unwrap();
        assert_eq!(peer.raw.raft.msgs.len(), 2);
        for append in &peer.raw.raft.msgs {
            assert_eq!(append.get_msg_type(), MessageType::MsgAppend);
            assert_eq!(append.entries.len(), 2);
            assert!(append.entries[0].data.is_empty());
            assert_eq!(append.entries[1].index, proposal.index);
            assert_eq!(append.entries[1].data.as_slice(), &[7; 64]);
        }
        let packets = peer.process_ready(|_, _| Ok(())).unwrap();
        assert_eq!(packets.len(), 2);
        let mut applied = Vec::new();
        acknowledge(&mut peer, 2, proposal.index);
        peer.process_ready(|_, payload| {
            applied.extend_from_slice(payload);
            Ok(())
        })
        .unwrap();
        assert_eq!(applied, vec![7; 64]);
    }

    #[test]
    fn independent_proposals_share_only_appends_that_fit_the_byte_budget() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = elected_leader(directory.path().join("peer.wal"));
        let elected_at = peer.raw.raft.raft_log.last_index();
        for follower in [2, 3] {
            acknowledge(&mut peer, follower, elected_at);
        }
        peer.process_ready(|_, _| Ok(())).unwrap();

        let payload = vec![7; 400 * 1024];
        for _ in 0..3 {
            peer.propose(payload.clone()).unwrap();
        }
        for follower in [2, 3] {
            let appends: Vec<_> = peer
                .raw
                .raft
                .msgs
                .iter()
                .filter(|message| message.to == follower)
                .collect();
            assert_eq!(appends.len(), 2);
            assert_eq!(appends[0].entries.len(), 2);
            assert_eq!(appends[1].entries.len(), 1);
            assert_eq!(appends[1].index, elected_at + 2);
            assert!(appends
                .iter()
                .all(|message| message.encoded_len() <= peer.append_batch_limit));
        }
        peer.process_ready(|_, _| Ok(())).unwrap();
    }

    #[test]
    fn the_closest_follower_is_the_one_matched_furthest() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = elected_leader(directory.path().join("peer.wal"));
        let first = peer.raw.raft.raft_log.last_index();

        // A vote does not count as activity: the leader has heard from nobody since it won, so
        // there is no voter it knows to be reachable and the answer is none.
        assert_eq!(peer.closest_follower(), None);

        acknowledge(&mut peer, 3, first);
        assert_eq!(
            peer.closest_follower(),
            Some(3),
            "node 3 is the only voter heard from"
        );

        peer.propose(vec![1; 16]).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let second = peer.raw.raft.raft_log.last_index();
        assert!(second > first);

        // Both are heard from now, node 3 further along: the higher id wins on its match.
        acknowledge(&mut peer, 3, second);
        acknowledge(&mut peer, 2, first);
        assert_eq!(
            peer.closest_follower(),
            Some(3),
            "node 3 has matched {second}, node 2 only {first}"
        );

        // Equally matched voters tie to the lowest node id.
        acknowledge(&mut peer, 2, second);
        assert_eq!(peer.closest_follower(), Some(2));
    }

    #[test]
    fn transfer_to_the_closest_follower_names_it_and_refuses_when_there_is_none() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = elected_leader(directory.path().join("peer.wal"));
        let last = peer.raw.raft.raft_log.last_index();
        acknowledge(&mut peer, 3, last);
        assert_eq!(peer.transfer_leadership_to_closest().unwrap(), 3);
        assert_eq!(peer.raw.raft.lead_transferee, Some(3));

        // A follower, and a lone voter, have nobody to hand over to.
        let alone = tempfile::tempdir().unwrap();
        let mut single = DurablePeer::open(options(alone.path().join("peer.wal"))).unwrap();
        single.campaign().unwrap();
        single.process_ready(|_, _| Ok(())).unwrap();
        assert!(single.is_leader());
        assert_eq!(single.closest_follower(), None);
        assert!(single.transfer_leadership_to_closest().is_err());

        let other = tempfile::tempdir().unwrap();
        let mut config = options(other.path().join("peer.wal"));
        config.voters = vec![1, 2, 3];
        let mut follower = DurablePeer::open(config).unwrap();
        assert_eq!(follower.closest_follower(), None);
        assert!(follower.transfer_leadership_to_closest().is_err());
    }

    /// Write `count` payloads through a single-voter peer and return their log indexes. The
    /// leader's own no-op takes index 1, so payload `n` (counting from 1) has index `n + 1`.
    fn write_payloads(config: &PeerOptions, count: u8) -> Vec<Vec<u8>> {
        let payloads: Vec<Vec<u8>> = (1..=count).map(|n| vec![n; 64]).collect();
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        for payload in &payloads {
            peer.propose(payload.clone()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        payloads
    }

    /// An application with a durable state machine reports how far it has flushed, and a restart
    /// does not deliver those entries again. Without the floor every committed entry replays.
    #[test]
    fn a_restart_does_not_deliver_entries_at_or_below_the_flushed_index() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let payloads = write_payloads(&config, 5);

        let mut peer = DurablePeer::open(config.clone()).unwrap();
        // Replay everything once, as an application with no durable state would see it.
        let mut every = Vec::new();
        peer.campaign().unwrap();
        peer.process_ready(|id, data| {
            if !data.is_empty() {
                every.push((id.index, data.to_vec()));
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(
            every
                .iter()
                .map(|(_, data)| data.clone())
                .collect::<Vec<_>>(),
            payloads,
            "with no floor every payload is delivered again"
        );
        // The application flushed through the third payload, which has index 4.
        let floor = every[2].0;
        assert_eq!(floor, 4);
        peer.set_flushed_index(floor).unwrap();
        assert_eq!(peer.flushed_index().unwrap(), floor);
        drop(peer);

        let mut peer = DurablePeer::open(config).unwrap();
        assert_eq!(
            peer.applied_index(),
            floor,
            "the peer must reopen with the floor already applied"
        );
        let mut delivered = Vec::new();
        peer.campaign().unwrap();
        peer.process_ready(|id, data| {
            if !data.is_empty() {
                delivered.push((id.index, data.to_vec()));
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(
            delivered,
            every[3..].to_vec(),
            "only the entries after the floor are delivered, and each exactly once"
        );
    }

    #[test]
    fn the_flushed_index_cannot_pass_what_was_applied_and_never_moves_back() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        write_payloads(&config, 3);
        let mut peer = DurablePeer::open(config).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let applied = peer.applied_index();

        assert!(
            peer.set_flushed_index(applied + 1).is_err(),
            "the application cannot have flushed what it was never given"
        );
        assert_eq!(peer.flushed_index().unwrap(), 0);

        let barriers = peer.persisted_wal_barriers().unwrap();
        peer.set_flushed_index(3).unwrap();
        assert_eq!(
            peer.persisted_wal_barriers().unwrap() - barriers,
            1,
            "recording a floor costs exactly one barrier"
        );
        for index in [3, 2, 0] {
            peer.set_flushed_index(index).unwrap();
            assert_eq!(peer.flushed_index().unwrap(), 3, "a lower value is ignored");
        }
        assert_eq!(
            peer.persisted_wal_barriers().unwrap() - barriers,
            1,
            "a value at or below the floor writes nothing"
        );
    }

    /// A checkpoint replaces the WAL file. The floor lives only in that file, so the replacement
    /// must carry it or a restart would quietly replay entries the application already holds.
    #[test]
    fn the_flushed_index_survives_a_checkpoint_rewrite() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        write_payloads(&config, 3);
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        peer.set_flushed_index(3).unwrap();
        peer.checkpoint(vec![7; 8]).unwrap();
        assert_eq!(peer.flushed_index().unwrap(), 3);
        drop(peer);

        let peer = DurablePeer::open(config).unwrap();
        assert_eq!(
            peer.flushed_index().unwrap(),
            3,
            "the replacement WAL must still report the floor after a reopen"
        );
    }

    /// Make a single-voter peer the leader and write `count` 128-byte payloads. Payload `n`
    /// (counting from zero) lands at log index `n + 2`: the leader's own no-op takes index 1.
    fn leader_with_payloads(config: &PeerOptions, count: usize) -> (DurablePeer, Vec<Vec<u8>>) {
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let payloads: Vec<Vec<u8>> = (0..count).map(|i| vec![(i % 251) as u8; 128]).collect();
        for chunk in payloads.chunks(50) {
            peer.propose_batch(chunk.to_vec()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        (peer, payloads)
    }

    /// A trim drops the log the application no longer needs, so the WAL stops growing with it, and
    /// a restart resumes above the floor without handing the application anything to restore.
    #[test]
    fn a_trim_drops_the_log_below_the_flushed_index_and_a_restart_resumes_above_it() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let (mut peer, payloads) = leader_with_payloads(&config, 200);
        let applied = peer.applied_index();
        assert_eq!(applied, 201, "200 payloads after the leader's no-op");
        let floor = applied - 10;
        peer.set_flushed_index(floor).unwrap();
        let before = peer.persisted_wal_bytes().unwrap();
        assert_eq!(
            peer.store.first_index().unwrap(),
            1,
            "nothing is trimmed yet"
        );

        peer.trim_log_to(floor).unwrap();
        let after = peer.persisted_wal_bytes().unwrap();
        assert!(
            after * 4 < before,
            "the WAL must shrink with the dropped log: {before} bytes -> {after}"
        );
        assert_eq!(peer.store.first_index().unwrap(), floor + 1);
        drop(peer);

        let mut peer = DurablePeer::open(config).unwrap();
        assert_eq!(
            peer.applied_index(),
            floor,
            "a trimmed peer reopens with the floor applied"
        );
        let (mut restored, mut delivered) = (0, Vec::new());
        peer.campaign().unwrap();
        peer.process_ready_with_snapshot(
            |id, data| {
                if !data.is_empty() {
                    delivered.push((id.index, data.to_vec()));
                }
                Ok(())
            },
            |_, _| {
                restored += 1;
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(restored, 0, "the marker is never handed to the application");
        assert!(delivered.iter().all(|(index, _)| *index > floor));
        assert_eq!(
            delivered
                .into_iter()
                .map(|(_, data)| data)
                .collect::<Vec<_>>(),
            payloads[payloads.len() - 10..].to_vec(),
            "exactly the entries after the floor are delivered, once each"
        );
    }

    #[test]
    fn a_trim_is_refused_past_the_flushed_index_and_ignored_below_the_log_start() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let (mut peer, _) = leader_with_payloads(&config, 60);
        assert!(
            peer.trim_log_to(1).is_err(),
            "with no floor reported nothing may be dropped"
        );
        peer.set_flushed_index(40).unwrap();
        assert!(
            peer.trim_log_to(41).is_err(),
            "the application has not reported entry 41 flushed"
        );
        peer.trim_log_to(40).unwrap();
        assert_eq!(peer.store.first_index().unwrap(), 41);

        let (bytes, barriers) = (
            peer.persisted_wal_bytes().unwrap(),
            peer.persisted_wal_barriers().unwrap(),
        );
        for index in [40, 10, 1, 0] {
            peer.trim_log_to(index).unwrap();
        }
        assert_eq!(
            peer.persisted_wal_bytes().unwrap(),
            bytes,
            "no-ops write nothing"
        );
        assert_eq!(peer.persisted_wal_barriers().unwrap(), barriers);
        assert_eq!(peer.store.first_index().unwrap(), 41);
    }

    /// The marker stands for state the application holds, not for an image a follower could
    /// restore, so it is never served. The host is told, and a real checkpoint answers it.
    #[test]
    fn a_follower_is_not_given_the_marker_and_a_real_checkpoint_answers_the_request() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let (mut peer, _) = leader_with_payloads(&config, 60);
        peer.set_flushed_index(40).unwrap();
        assert!(!peer.snapshot_wanted());
        peer.trim_log_to(40).unwrap();
        assert!(
            !peer.snapshot_wanted(),
            "nobody has asked for a snapshot yet, so nothing is wanted"
        );

        assert!(matches!(
            peer.store.snapshot(0, 2),
            Err(raft_core::Error::Store(
                raft_core::StorageError::SnapshotTemporarilyUnavailable
            ))
        ));
        assert!(
            peer.snapshot_wanted(),
            "the refusal asks the host for an image"
        );

        peer.checkpoint(vec![9; 4]).unwrap();
        assert!(
            !peer.snapshot_wanted(),
            "a real checkpoint answers the request"
        );
        assert_eq!(peer.store.snapshot(0, 2).unwrap().data, vec![9; 4]);
    }

    /// The host often trims at its current applied index and then answers the request for an image
    /// at that same index, so a real checkpoint must be able to replace the marker there.
    #[test]
    fn a_real_checkpoint_replaces_the_marker_at_the_same_index() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let (mut peer, _) = leader_with_payloads(&config, 60);
        let applied = peer.applied_index();
        peer.set_flushed_index(applied).unwrap();
        peer.trim_log_to(applied).unwrap();
        assert_eq!(peer.store.first_index().unwrap(), applied + 1);

        peer.checkpoint(vec![7; 4]).unwrap();
        assert_eq!(peer.store.snapshot(0, 2).unwrap().data, vec![7; 4]);
        assert_eq!(peer.store.first_index().unwrap(), applied + 1);
        assert!(
            peer.checkpoint(vec![8; 4]).is_err(),
            "a real checkpoint is not replaced again at the same index"
        );
    }

    /// Preallocation reserves disk blocks beyond the end of the log and leaves the file's length
    /// alone, so recovery, `persisted_wal_bytes` and everything keyed to the length are unchanged.
    #[test]
    fn preallocation_reserves_disk_ahead_of_the_log_without_changing_its_length() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let tuning = PeerTuning {
            wal_preallocate_bytes: Some(1 << 20),
            ..PeerTuning::default()
        };
        let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let payloads: Vec<Vec<u8>> = (0..20u8).map(|n| vec![n; 200]).collect();
        for payload in &payloads {
            peer.propose(payload.clone()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        let length = std::fs::metadata(&config.wal_path).unwrap().len();
        assert_eq!(
            peer.persisted_wal_bytes().unwrap(),
            length,
            "the file's length must stay the logical length of the log"
        );

        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::MetadataExt;
            // A filesystem that cannot reserve space only loses the benefit, so the allocation is
            // asserted only where a reservation is accepted.
            let probe = std::fs::File::create(directory.path().join("probe")).unwrap();
            let supported =
                rustix::fs::fallocate(&probe, rustix::fs::FallocateFlags::KEEP_SIZE, 0, 4096)
                    .is_ok();
            if supported {
                let allocated = std::fs::metadata(&config.wal_path).unwrap().blocks() * 512;
                assert!(
                    allocated >= (1 << 20),
                    "the log holds {length} bytes but only {allocated} are allocated"
                );
            }
        }

        drop(peer);
        let mut peer = DurablePeer::open(config).unwrap();
        let mut delivered = Vec::new();
        peer.campaign().unwrap();
        peer.process_ready(|_, data| {
            if !data.is_empty() {
                delivered.push(data.to_vec());
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(delivered, payloads, "a preallocated WAL recovers exactly");
    }

    #[test]
    fn a_preallocation_size_outside_its_bounds_is_refused() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for bytes in [0u64, 1, 4095, WAL_LIMIT + 1] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let tuning = PeerTuning {
                wal_preallocate_bytes: Some(bytes),
                ..PeerTuning::default()
            };
            assert!(
                DurablePeer::open_with_tuning(config, tuning).is_err(),
                "{bytes} bytes must be refused"
            );
        }
        for bytes in [4096u64, 1 << 20, WAL_LIMIT] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let tuning = PeerTuning {
                wal_preallocate_bytes: Some(bytes),
                ..PeerTuning::default()
            };
            DurablePeer::open_with_tuning(config, tuning)
                .unwrap_or_else(|error| panic!("{bytes} bytes must be accepted: {error:?}"));
        }
    }

    /// The control for the test above: a term or a vote still costs its barrier.
    ///
    /// Granting a vote moves the term and the vote and nothing else, so its Ready carries a hard
    /// state and no entries -- the same shape as a commit advance. Only the fields that changed
    /// tell them apart, and losing a vote can let a peer vote twice.
    #[test]
    fn a_granted_vote_still_costs_a_barrier() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut config = options(directory.path().join("peer.wal"));
        config.voters = vec![1, 2, 3];
        let mut peer = DurablePeer::open(config).unwrap();
        let before = peer.store.initial_state().unwrap().hard_state;

        let request = Message {
            msg_type: MessageType::MsgRequestVote.into(),
            from: 2,
            to: 1,
            term: before.term + 1,
            ..Default::default()
        };
        peer.step(&encode_packet(1, &request).unwrap()).unwrap();
        let barriers = peer.journal.barriers;
        peer.process_ready(|_, _| Ok(())).unwrap();

        let after = peer.store.initial_state().unwrap().hard_state;
        assert_eq!(
            after.vote, 2,
            "the vote must have been granted for this to measure one"
        );
        assert_eq!(after.term, before.term + 1);
        assert_eq!(
            peer.journal.barriers - barriers,
            1,
            "a granted vote moves the term and the vote, so it must be synced"
        );
    }

    /// Losing the commit watermark loses no acknowledged entry.
    ///
    /// The unsynced record is the last thing in the file, so cutting the file back to the start of
    /// the last record is exactly what a crash before the next barrier leaves. Every entry must
    /// still be there, and the group must commit and apply each one once, in order, under the next
    /// leader.
    #[test]
    fn a_lost_commit_watermark_loses_no_acknowledged_entry() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let payloads: Vec<Vec<u8>> = (1..=3u8).map(|n| vec![n; 100 + n as usize]).collect();

        let mut peer = DurablePeer::open(config.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        for payload in &payloads {
            peer.propose(payload.clone()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        let committed = peer.commit_index();
        drop(peer);

        // Walk the records to find where the last one starts, then cut the file there.
        let bytes = std::fs::read(&config.wal_path).unwrap();
        let (mut at, mut last) = (0usize, 0usize);
        while at + 24 <= bytes.len() {
            last = at;
            let size = u32::from_be_bytes(bytes[at + 4..at + 8].try_into().unwrap()) as usize;
            at += 24 + size;
        }
        assert_eq!(
            at,
            bytes.len(),
            "the walk must land exactly on the end of the file"
        );
        std::fs::OpenOptions::new()
            .write(true)
            .open(&config.wal_path)
            .unwrap()
            .set_len(last as u64)
            .unwrap();

        let mut peer = DurablePeer::open(config).unwrap();
        assert!(
            peer.commit_index() < committed,
            "cutting the last record must have lost a commit watermark ({} vs {committed})",
            peer.commit_index()
        );
        peer.campaign().unwrap();
        let mut applied = Vec::new();
        peer.process_ready(|_, data| {
            if !data.is_empty() {
                applied.push(data.to_vec());
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(
            applied, payloads,
            "every acknowledged entry must be applied exactly once, in order"
        );
    }

    #[test]
    fn persisted_wal_length_tracks_append_checkpoint_and_recovery() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let check = |peer: &DurablePeer| {
            let length = peer.persisted_wal_bytes().unwrap();
            assert_eq!(length, std::fs::metadata(&config.wal_path).unwrap().len());
            length
        };
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        check(&peer);
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let empty = check(&peer);
        peer.propose(vec![7; 65536]).unwrap();
        assert_eq!(check(&peer), empty);
        peer.process_ready(|_, _| Ok(())).unwrap();
        let appended = check(&peer);
        assert!(appended > empty);
        let barriers = peer.persisted_wal_barriers().unwrap();
        peer.checkpoint(vec![7; 8]).unwrap();
        let compacted = check(&peer);
        assert!(compacted < appended);
        assert!(
            peer.persisted_wal_barriers().unwrap() > barriers,
            "a checkpoint syncs its replacement and the count must not go backwards"
        );
        drop(peer);
        // Recovery discards an incomplete trailing frame before reporting size.
        OpenOptions::new()
            .append(true)
            .open(&config.wal_path)
            .unwrap()
            .write_all(&MAGIC[..2])
            .unwrap();
        let peer = DurablePeer::open(config.clone()).unwrap();
        assert_eq!(check(&peer), compacted);
    }

    #[test]
    fn wal_failure_returns_no_packets_or_application_and_stops_peer() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let path = path("failure");
        let options = options(path.clone());
        let mut peer = DurablePeer::open(options.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let readonly = File::open(&path).unwrap();
        peer.journal.file = readonly.into();
        peer.propose(b"not durable".to_vec()).unwrap();
        let mut applied = 0;
        assert!(peer
            .process_ready(|_, _| {
                applied += 1;
                Ok(())
            })
            .is_err());
        assert_eq!(applied, 0);
        assert!(peer.persisted_wal_bytes().is_err());
        assert!(peer.persisted_wal_barriers().is_err());
        assert!(peer.persisted_wal_records().is_err());
        assert!(peer.tick().is_err());
        assert!(!peer.is_leader());
        drop(peer);
        let mut peer = DurablePeer::open(options).unwrap();
        peer.process_ready(|_, p| {
            assert_ne!(p, b"not durable");
            Ok(())
        })
        .unwrap();
        drop(peer);
        std::fs::remove_file(path.with_extension("runtime.lock")).unwrap();
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn compact_command_records_restore_command_context_after_reopen() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let options = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open_with_tuning(
            options.clone(),
            PeerTuning {
                compact_command_records: true,
                ..Default::default()
            },
        )
        .unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        peer.propose_with_options(
            PeerProposalOptions {
                durable_command: true,
                ..Default::default()
            },
            b"compact command".to_vec(),
        )
        .unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let index = peer.applied_index();
        peer.propose(b"ordinary entry".to_vec()).unwrap();
        peer.propose_with_options(
            PeerProposalOptions {
                durable_command: true,
                ..Default::default()
            },
            b"mixed batch command".to_vec(),
        )
        .unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        assert_eq!(peer.applied_index(), index + 2);
        let permitted = peer.store.permitted.clone();
        drop(peer);

        let wal = std::fs::read(&options.wal_path).unwrap();
        let mut offset = 0;
        let mut commands_written = 0;
        while offset < wal.len() {
            let size = u32::from_be_bytes(wal[offset + 4..offset + 8].try_into().unwrap()) as usize;
            let payload = &wal[offset + 24..offset + 24 + size];
            let record = WalBatch::decode(payload).unwrap();
            if record.version == COMPACT_COMMAND_RECORD_VERSION {
                commands_written += 1;
                let expected = WalConfiguration::new(&options.voters, &permitted);
                let wrong = WalConfiguration::new(&[42], &permitted);
                assert!(record.matches_configuration(&expected, offset as u64));
                let checksum =
                    u64::from_be_bytes(wal[offset + 16..offset + 24].try_into().unwrap());
                assert_eq!(wal_record_checksum(payload, &expected), checksum);
                assert_ne!(wal_record_checksum(payload, &wrong), checksum);
                assert!(Entry::decode(record.entries[0].clone())
                    .unwrap()
                    .context
                    .is_empty());
            }
            offset += 24 + size;
        }
        assert_eq!(commands_written, 1);

        let peer = DurablePeer::open(options).unwrap();
        let mut reader = peer.capture_log_reader().unwrap();
        reader.verify().unwrap();
        let entries = reader.entries(index, index + 3, None).unwrap();
        assert_eq!(entries.len(), 3);
        assert!(commands::is_command(&entries[0]));
        assert!(!commands::is_command(&entries[1]));
        assert!(commands::is_command(&entries[2]));
        assert_eq!(entries[0].data, b"compact command");
        assert_eq!(entries[1].data, b"ordinary entry");
        assert_eq!(entries[2].data, b"mixed batch command");
    }

    #[test]
    fn compact_watermark_replays_and_is_visible_to_every_log_reader() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let options = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open(options.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let previous = peer.store.initial_state().unwrap().hard_state;
        let index = peer.store.last_index().unwrap() + 1;
        let entry = Entry {
            term: previous.term,
            index,
            data: b"durable write".to_vec(),
            ..Default::default()
        };
        peer.journal
            .append(&batch(&options, None, std::slice::from_ref(&entry)))
            .unwrap();
        drop(peer);

        let original = std::fs::read(&options.wal_path).unwrap();
        let long = encode_commit_watermark(
            index,
            options.group_id,
            options.node_id,
            original.len() as u64,
        );
        let short = encode_short_commit_watermark(
            u32::try_from(index).unwrap(),
            options.group_id,
            options.node_id,
            original.len() as u64,
        );
        for (allow_short, frame) in [(false, long.as_slice()), (true, short.as_slice())] {
            std::fs::write(&options.wal_path, &original).unwrap();
            let mut peer = DurablePeer::open(options.clone()).unwrap();
            peer.journal
                .append_compact_watermark(index, options.group_id, options.node_id, allow_short)
                .unwrap();
            drop(peer);
            let complete = std::fs::read(&options.wal_path).unwrap();
            assert_eq!(&complete[original.len()..], frame);
            for stop in 0..frame.len() {
                std::fs::write(&options.wal_path, [&original[..], &frame[..stop]].concat())
                    .unwrap();
                let peer = DurablePeer::open(options.clone()).unwrap();
                assert_eq!(peer.store.initial_state().unwrap().hard_state, previous);
            }
            std::fs::write(&options.wal_path, &complete).unwrap();
            let mut peer = DurablePeer::open(options.clone()).unwrap();
            let hard_state = peer.store.initial_state().unwrap().hard_state;
            assert_eq!(hard_state.commit, index);
            assert_eq!(
                (hard_state.term, hard_state.vote),
                (previous.term, previous.vote)
            );
            let next = Entry {
                index: index + 1,
                ..entry.clone()
            };
            peer.journal
                .append(&batch(&options, None, std::slice::from_ref(&next)))
                .unwrap();
            peer.journal
                .append_compact_watermark(
                    next.index,
                    options.group_id,
                    options.node_id,
                    allow_short,
                )
                .unwrap();
            drop(peer);
            let peer = DurablePeer::open(options.clone()).unwrap();
            let mut reader = peer.capture_log_reader().unwrap();
            reader.verify().unwrap();
            assert_eq!(
                reader.entries(index, index + 2, None).unwrap(),
                [entry.clone(), next],
            );
            assert!(reader.scrub_step(0, u64::MAX).unwrap().done);
            drop(reader);
            drop(peer);

            let mut damaged = complete;
            *damaged.last_mut().unwrap() ^= 1;
            std::fs::write(&options.wal_path, damaged).unwrap();
            assert!(DurablePeer::open(options.clone()).is_err());
        }
        std::fs::write(&options.wal_path, &original).unwrap();
        let mut peer = DurablePeer::open(options.clone()).unwrap();
        let high = u64::from(u32::MAX) + 1;
        peer.journal
            .append_compact_watermark(high, options.group_id, options.node_id, true)
            .unwrap();
        let written = std::fs::read(&options.wal_path).unwrap();
        assert_eq!(
            &written[original.len()..],
            &encode_commit_watermark(
                high,
                options.group_id,
                options.node_id,
                original.len() as u64
            ),
        );
    }

    #[test]
    fn wal_corruption_and_each_torn_final_append_are_handled_safely() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let path = path("damage");
        let options = options(path.clone());
        let mut peer = DurablePeer::open(options.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let base = std::fs::read(&path).unwrap();
        peer.propose(b"new value".to_vec()).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let full = std::fs::read(&path).unwrap();
        drop(peer);
        for cut in base.len()..full.len() {
            std::fs::write(&path, &full[..cut]).unwrap();
            let mut restored = DurablePeer::open(options.clone()).unwrap();
            restored
                .process_ready(|_, p| {
                    assert_ne!(p, b"new value");
                    Ok(())
                })
                .unwrap();
        }
        for index in 0..full.len() {
            let mut damaged = full.clone();
            damaged[index] ^= 1;
            std::fs::write(&path, &damaged).unwrap();
            assert!(DurablePeer::open(options.clone()).is_err(), "byte {index}");
            assert_eq!(std::fs::read(&path).unwrap(), damaged);
        }
        std::fs::remove_file(path.with_extension("runtime.lock")).unwrap();
        std::fs::remove_file(path).unwrap();
    }
    // ---- zero-tail journal (`wal_zero_fill_bytes`) ----
    //
    // Every oracle below is what was ACKNOWLEDGED, never what the file holds: an acknowledged
    // record must come back, a record that was cut short must not, and damage to an acknowledged
    // record must refuse the open instead of being dropped as if it were a cut.

    fn zero_tuning() -> PeerTuning {
        PeerTuning {
            wal_zero_fill_bytes: Some(1 << 16),
            ..PeerTuning::default()
        }
    }

    /// Reopen as a single voter and return every non-empty payload the application is handed.
    fn recover_payloads(config: &PeerOptions, campaign: bool) -> Result<Vec<Vec<u8>>, RaftError> {
        let mut peer = DurablePeer::open_with_tuning(config.clone(), zero_tuning())?;
        if campaign {
            peer.campaign()?;
        }
        let mut delivered = Vec::new();
        peer.process_ready(|_, data| {
            if !data.is_empty() {
                delivered.push(data.to_vec());
            }
            Ok(())
        })?;
        Ok(delivered)
    }

    /// A zero-tail peer with `acked` payloads written and acknowledged, then one more write whose
    /// bytes are returned separately: `(config, acknowledged, logical end before the last write,
    /// logical end after it, file image after it)`.
    fn zero_tail_fixture(label: &str) -> (PeerOptions, Vec<Vec<u8>>, u64, u64, Vec<u8>) {
        let config = options(path(label));
        let mut peer = DurablePeer::open_with_tuning(config.clone(), zero_tuning()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let acked: Vec<Vec<u8>> = (0..3u8).map(|n| vec![n + 1; 100]).collect();
        for payload in &acked {
            peer.propose(payload.clone()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        let before = peer.persisted_wal_bytes().unwrap();
        peer.propose(b"new value".to_vec()).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let after = peer.persisted_wal_bytes().unwrap();
        drop(peer);
        let image = std::fs::read(&config.wal_path).unwrap();
        (config, acked, before, after, image)
    }

    fn remove_wal(config: &PeerOptions) {
        let _ = std::fs::remove_file(config.wal_path.with_extension("runtime.lock"));
        let _ = std::fs::remove_file(&config.wal_path);
    }

    /// A crash at every byte of the last write, simulated as the prefix that reached the file
    /// followed by the zeros that were there before. Every acknowledged record must come back,
    /// nothing partial may, and the log must go on from where it stopped.
    #[test]
    fn a_zero_tail_journal_recovers_every_acknowledged_record_after_a_crash_at_any_byte() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let (config, acked, before, after, full) = zero_tail_fixture("zt-cut");
        assert!(
            full.len() as u64 > after,
            "the file must be longer than the log"
        );
        for cut in before..after {
            let mut image = full.clone();
            image[cut as usize..].fill(0);
            std::fs::write(&config.wal_path, &image).unwrap();
            let seen = recover_payloads(&config, false)
                .unwrap_or_else(|error| panic!("cut {cut}: a cut-short write refused: {error:?}"));
            // The last byte of the last record is its terminator: without it the record is not
            // whole, so it may be absent; every earlier cut must not deliver the new value.
            if cut < after - 1 {
                assert!(
                    seen.iter().all(|payload| payload != b"new value"),
                    "cut {cut}: a partial record was delivered"
                );
            }
            std::fs::write(&config.wal_path, &image).unwrap();
            let recovered = recover_payloads(&config, true)
                .unwrap_or_else(|error| panic!("cut {cut}: campaign refused: {error:?}"));
            assert_eq!(
                &recovered[..acked.len()],
                &acked[..],
                "cut {cut}: acknowledged lost"
            );
            assert!(
                recovered.len() <= acked.len() + 1
                    && recovered[acked.len()..].iter().all(|p| p == b"new value"),
                "cut {cut}: {} payloads",
                recovered.len()
            );
            // Writing on after the recovery must not be followed by the rest of the lost record.
            let mut peer = DurablePeer::open_with_tuning(config.clone(), zero_tuning()).unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            peer.propose(b"after".to_vec()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            drop(peer);
            let again = recover_payloads(&config, false)
                .unwrap_or_else(|error| panic!("cut {cut}: reopen after writing: {error:?}"));
            assert_eq!(
                &again[..acked.len()],
                &acked[..],
                "cut {cut}: acknowledged lost later"
            );
            assert_eq!(again.last().unwrap(), b"after", "cut {cut}");
        }
        remove_wal(&config);
    }

    /// A flipped byte anywhere in an acknowledged record, with only zeros after the last of them,
    /// is damage and must refuse the open. This is the arm a "bad last record followed by zeros
    /// is a torn write" rule turns red: it would drop the record and open.
    #[test]
    fn damage_to_an_acknowledged_record_in_a_zero_tail_journal_is_never_dropped() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let (config, _acked, _before, after, full) = zero_tail_fixture("zt-flip");
        for index in 0..after as usize {
            let mut damaged = full.clone();
            damaged[index] ^= 1;
            std::fs::write(&config.wal_path, &damaged).unwrap();
            assert!(
                DurablePeer::open_with_tuning(config.clone(), zero_tuning()).is_err(),
                "byte {index} of {after}: damage to an acknowledged record was accepted"
            );
            assert_eq!(
                std::fs::read(&config.wal_path).unwrap(),
                damaged,
                "byte {index}"
            );
        }
        // Every byte of the acknowledged log set to zero in turn, as a zeroed sector would be.
        for start in (24..after as usize).step_by(7) {
            let mut damaged = full.clone();
            let end = (start + 16).min(after as usize);
            damaged[start..end].fill(0);
            if damaged == full {
                continue;
            }
            std::fs::write(&config.wal_path, &damaged).unwrap();
            let result = DurablePeer::open_with_tuning(config.clone(), zero_tuning());
            if let Ok(peer) = result {
                // The only legal acceptance is a zeroed range that reaches the log's own end.
                assert!(
                    end as u64 == after,
                    "zeroed bytes {start}..{end} of {after} were accepted"
                );
                drop(peer);
            }
        }
        remove_wal(&config);
    }

    /// Nonzero bytes past the end of the log, or a hole of zeros before later records, are not an
    /// unwritten tail.
    #[test]
    fn bytes_beyond_the_end_of_a_zero_tail_journal_refuse_the_open() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let (config, _acked, _before, after, full) = zero_tail_fixture("zt-beyond");
        for offset in [after + 24, after + 4096, full.len() as u64 - 1] {
            let mut damaged = full.clone();
            damaged[offset as usize] = 1;
            std::fs::write(&config.wal_path, &damaged).unwrap();
            assert!(
                DurablePeer::open_with_tuning(config.clone(), zero_tuning()).is_err(),
                "a stray byte at {offset} was accepted"
            );
        }
        remove_wal(&config);
    }

    /// A clean shutdown reopens with every record, the file keeps its zero tail, appends do not
    /// change the file length, and the switch is not needed to read the file back.
    #[test]
    fn a_zero_tail_journal_reopens_after_a_clean_shutdown_and_appends_do_not_grow_the_file() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open_with_tuning(config.clone(), zero_tuning()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let payloads: Vec<Vec<u8>> = (0..40u8).map(|n| vec![n; 200]).collect();
        let file_length = |config: &PeerOptions| std::fs::metadata(&config.wal_path).unwrap().len();
        peer.propose(payloads[0].clone()).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let physical = file_length(&config);
        assert!(physical >= 1 << 16);
        for payload in &payloads[1..] {
            peer.propose(payload.clone()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            assert_eq!(
                file_length(&config),
                physical,
                "an append changed the file length"
            );
        }
        let logical = peer.persisted_wal_bytes().unwrap();
        assert!(
            logical < physical,
            "the logical length must not be the file length"
        );
        let sync_free_barriers = peer.journal.barriers;
        assert!(sync_free_barriers > 0);
        drop(peer);
        assert_eq!(
            file_length(&config),
            physical,
            "a clean close changed the file length"
        );
        // Without the switch: the layout is read from the file.
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        assert_eq!(peer.persisted_wal_bytes().unwrap(), logical);
        assert_eq!(
            file_length(&config),
            physical,
            "an open truncated the zero tail"
        );
        let mut delivered = Vec::new();
        peer.campaign().unwrap();
        peer.process_ready(|_, data| {
            if !data.is_empty() {
                delivered.push(data.to_vec());
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(delivered, payloads);
    }

    /// The default layout is untouched: no terminator, the file is the log, and a file that is not
    /// a zero-tail journal keeps its layout when the switch is on.
    #[test]
    fn the_original_layout_is_unchanged_and_keeps_its_layout_when_the_switch_turns_on() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open(config.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        peer.propose(b"one".to_vec()).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let logical = peer.persisted_wal_bytes().unwrap();
        assert_eq!(logical, std::fs::metadata(&config.wal_path).unwrap().len());
        drop(peer);
        assert_eq!(&std::fs::read(&config.wal_path).unwrap()[..4], MAGIC);
        let mut peer = DurablePeer::open_with_tuning(config.clone(), zero_tuning()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        peer.propose(b"two".to_vec()).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        assert_eq!(
            peer.persisted_wal_bytes().unwrap(),
            std::fs::metadata(&config.wal_path).unwrap().len(),
            "an original-layout file must stay the log's length"
        );
        drop(peer);
        assert_eq!(&std::fs::read(&config.wal_path).unwrap()[..4], MAGIC);
        assert_ne!(MAGIC, MAGIC_ZERO_TAIL);
        assert_ne!(
            FRAME_END, 0,
            "a zero terminator could not tell a cut write from a whole one"
        );
    }

    /// A trim rewrites the WAL: the replacement is a zero-tail journal of the log kept, its logical
    /// length is what `persisted_wal_bytes` reports, and a restart finds the same floor.
    #[test]
    fn a_trim_of_a_zero_tail_journal_agrees_with_the_logical_length() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let config = options(directory.path().join("peer.wal"));
        let mut peer = DurablePeer::open_with_tuning(config.clone(), zero_tuning()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let payloads: Vec<Vec<u8>> = (0..200usize).map(|i| vec![(i % 251) as u8; 128]).collect();
        for chunk in payloads.chunks(50) {
            peer.propose_batch(chunk.to_vec()).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
        }
        let floor = peer.applied_index() - 10;
        peer.set_flushed_index(floor).unwrap();
        let before = peer.persisted_wal_bytes().unwrap();
        peer.trim_log_to(floor).unwrap();
        let after = peer.persisted_wal_bytes().unwrap();
        assert!(after * 4 < before, "{before} -> {after}");
        let physical = std::fs::metadata(&config.wal_path).unwrap().len();
        assert!(physical > after, "the replacement is a zero-tail journal");
        assert_eq!(
            &std::fs::read(&config.wal_path).unwrap()[..4],
            MAGIC_ZERO_TAIL
        );
        peer.propose(b"later".to_vec()).unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let end = peer.persisted_wal_bytes().unwrap();
        drop(peer);
        let peer = DurablePeer::open_with_tuning(config.clone(), zero_tuning()).unwrap();
        assert_eq!(peer.applied_index(), floor);
        assert_eq!(peer.persisted_wal_bytes().unwrap(), end);
    }

    /// A file that mixes the two layouts is refused, not read as either.
    #[test]
    fn a_frame_of_the_other_layout_inside_a_journal_is_refused() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let (config, _acked, _before, after, full) = zero_tail_fixture("zt-mix");
        // Rewrite the magic of the last record only.
        let mut image = full.clone();
        let mut offset = 0usize;
        let mut last = 0usize;
        while (offset as u64) < after {
            last = offset;
            let size =
                u32::from_be_bytes(image[offset + 4..offset + 8].try_into().unwrap()) as usize;
            offset += 24 + size + 1;
        }
        image[last..last + 4].copy_from_slice(MAGIC);
        std::fs::write(&config.wal_path, &image).unwrap();
        assert!(DurablePeer::open_with_tuning(config.clone(), zero_tuning()).is_err());
        remove_wal(&config);
    }

    #[test]
    fn a_zero_fill_size_outside_its_bounds_is_refused() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for bytes in [0u64, 1, 4095, WAL_LIMIT + 1] {
            let directory = tempfile::tempdir().unwrap();
            let result = DurablePeer::open_with_tuning(
                options(directory.path().join("peer.wal")),
                PeerTuning {
                    wal_zero_fill_bytes: Some(bytes),
                    ..PeerTuning::default()
                },
            );
            assert!(result.is_err(), "{bytes}");
        }
    }
    /// Per-write latency of a single voter with and without the zero-tail layout, interleaved in
    /// both orders. Run with `--ignored --nocapture`; prints microseconds per write and the file
    /// length against the log length. `AB_EXTENT` (bytes, default 32 MiB) and `AB_PAYLOAD`
    /// (bytes, default 256) set the zero-fill extent and the write size, and each run prints its
    /// p50, p99, p99.9 and maximum: a refill shows in the tail, not the median, so size the
    /// extent and the write count together (4000 writes of 4096 bytes cross four 4 MiB extents).
    #[test]
    #[ignore]
    fn zero_fill_write_latency_ab() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let rounds: usize = std::env::var("AB_ROUNDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(8);
        let writes: usize = std::env::var("AB_WRITES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(400);
        let extent: u64 = std::env::var("AB_EXTENT")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(32 << 20);
        let payload: usize = std::env::var("AB_PAYLOAD")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(256);
        let run = |zero: bool| -> (f64, u64, u64) {
            let directory =
                tempfile::tempdir_in(std::env::var("AB_DIR").unwrap_or("/tmp".into())).unwrap();
            let config = options(directory.path().join("peer.wal"));
            let tuning = if zero {
                PeerTuning {
                    wal_zero_fill_bytes: Some(extent),
                    ..PeerTuning::default()
                }
            } else {
                PeerTuning::default()
            };
            let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning).unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            // The first write pays the fill; it is outside the timing.
            peer.propose(vec![0; payload]).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            let mut times = Vec::with_capacity(writes);
            for i in 0..writes {
                let start = std::time::Instant::now();
                peer.propose(vec![(i % 251) as u8; payload]).unwrap();
                peer.process_ready(|_, _| Ok(())).unwrap();
                times.push(start.elapsed().as_secs_f64() * 1e6);
            }
            times.sort_by(|a, b| a.partial_cmp(b).unwrap());
            let at =
                |per_mille: usize| times[(times.len() * per_mille / 1000).min(times.len() - 1)];
            println!(
                "\n  [{}] p50 {:.0} p99 {:.0} p99.9 {:.0} max {:.0} us",
                if zero { "on " } else { "off" },
                at(500),
                at(990),
                at(999),
                times[times.len() - 1]
            );
            (
                times[times.len() / 2],
                peer.persisted_wal_bytes().unwrap(),
                std::fs::metadata(&config.wal_path).unwrap().len(),
            )
        };
        let mut ratios = Vec::new();
        for round in 0..rounds {
            let (off, on) = if round % 2 == 0 {
                let off = run(false);
                (off, run(true))
            } else {
                let on = run(true);
                (run(false), on)
            };
            println!(
                "round {round}: off {:.0} us (log {} file {}) on {:.0} us (log {} file {}) ratio {:.2}",
                off.0,
                off.1,
                off.2,
                on.0,
                on.1,
                on.2,
                off.0 / on.0
            );
            ratios.push(off.0 / on.0);
        }
        ratios.sort_by(|a, b| a.partial_cmp(b).unwrap());
        println!("median off/on ratio {:.2}", ratios[ratios.len() / 2]);
    }

    /// Group commit: a write costs one barrier, a batch of writes that shares a Ready costs one
    /// barrier, and a commit advance costs none, in the zero-tail layout exactly as in the
    /// original. The zero fill syncs only when it extends the file, never per write.
    #[test]
    fn both_layouts_cost_one_barrier_per_ready_whatever_it_carries() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for tuning in [PeerTuning::default(), zero_tuning()] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let mut peer = DurablePeer::open_with_tuning(config, tuning).unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            let start = peer.persisted_wal_barriers().unwrap();
            for i in 0..3u8 {
                peer.propose(vec![i; 64]).unwrap();
                peer.process_ready(|_, _| Ok(())).unwrap();
            }
            assert_eq!(
                peer.persisted_wal_barriers().unwrap() - start,
                3,
                "three writes must cost three barriers"
            );
            let before = peer.persisted_wal_barriers().unwrap();
            let batch: Vec<Vec<u8>> = (0..200u8).map(|i| vec![i; 64]).collect();
            peer.propose_batch(batch).unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            assert_eq!(
                peer.persisted_wal_barriers().unwrap() - before,
                1,
                "200 entries in one Ready must share one barrier"
            );
        }
    }

    /// A scrub walks sealed records in bounded steps, finds damage reads would not, and stops at
    /// the log's own end in a zero-tail journal, never walking its zero fill.
    #[test]
    fn a_scrub_walks_in_bounded_steps_and_finds_damage_in_both_layouts() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for tuning in [PeerTuning::default(), zero_tuning()] {
            let directory = tempfile::tempdir().unwrap();
            let config = options(directory.path().join("peer.wal"));
            let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning).unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            for i in 0..50u8 {
                peer.propose(vec![i; 300]).unwrap();
                peer.process_ready(|_, _| Ok(())).unwrap();
            }
            let logical = peer.persisted_wal_bytes().unwrap();
            let mut reader = peer.capture_log_reader().unwrap();
            let (mut at, mut steps) = (0, 0);
            loop {
                let step = reader.scrub_step(at, 1000).unwrap();
                assert!(step.next > at, "a step must make progress");
                assert!(
                    step.next - at < 1000 + 1024,
                    "a step overshoots by one record at most"
                );
                at = step.next;
                steps += 1;
                if step.done {
                    break;
                }
            }
            assert_eq!(at, logical, "the scrub covers the log and not the file");
            assert!(steps > 10);
            assert_eq!(reader.scrub(1 << 30).unwrap(), logical);
            // Damage a record no read has touched since.
            let mut bytes = std::fs::read(&config.wal_path).unwrap();
            bytes[(logical / 2) as usize] ^= 1;
            std::fs::write(&config.wal_path, &bytes).unwrap();
            let mut damaged = peer.capture_log_reader().unwrap();
            assert!(damaged.scrub(1 << 30).is_err(), "damage went unnoticed");
            assert!(damaged.scrub_step(logical + 1, 10).is_err());
        }
    }

    #[test]
    fn canceling_ready_reads_releases_core_confirmations() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = DurablePeer::open(options(directory.path().join("peer.wal"))).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let bytes = peer.persisted_wal_bytes().unwrap();
        for _ in 0..64 {
            let token = peer.begin_read().unwrap();
            assert_eq!(peer.raw.raft.ready_read_count(), 1);
            assert!(peer.cancel_read(token).unwrap());
            assert_eq!(peer.raw.raft.ready_read_count(), 0);
            assert_eq!(peer.raw.raft.pending_read_count(), 0);
            assert!(peer.poll_read(token).is_err());
        }
        let token = peer.begin_read().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        assert!(peer.poll_read(token).unwrap());
        assert!(!peer.cancel_read(token).unwrap());
        assert_eq!(peer.persisted_wal_bytes().unwrap(), bytes);
    }

    #[test]
    fn concurrent_read_admission_bounds_core_and_confirmed_state() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peer = DurablePeer::open_with_tuning(
            options(directory.path().join("peer.wal")),
            PeerTuning {
                max_pending_reads: 1024,
                ..PeerTuning::default()
            },
        )
        .unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let bytes = peer.persisted_wal_bytes().unwrap();
        let tokens: Vec<_> = (0..1024).map(|_| peer.begin_read().unwrap()).collect();
        assert_eq!(peer.raw.raft.ready_read_count(), 1024);
        assert!(peer.begin_read().is_err());
        for token in tokens.iter().rev().step_by(2) {
            assert!(peer.cancel_read(*token).unwrap());
        }
        assert_eq!(peer.raw.raft.ready_read_count(), 512);
        peer.process_ready(|_, _| Ok(())).unwrap();
        assert_eq!(peer.raw.raft.ready_read_count(), 0);
        assert_eq!(peer.pending_reads.len(), 512);
        for _ in 0..512 {
            peer.begin_read().unwrap();
        }
        assert!(peer.begin_read().is_err());
        assert_eq!(peer.raw.raft.ready_read_count(), 512);
        while let Some((&token, _)) = peer.pending_reads.first_key_value() {
            assert!(peer.cancel_read(token).unwrap());
        }
        assert_eq!(peer.raw.raft.ready_read_count(), 0);
        assert_eq!(peer.raw.raft.pending_read_count(), 0);
        assert!(peer.raw.raft.read_only.read_index_queue.is_empty());
        assert_eq!(peer.persisted_wal_bytes().unwrap(), bytes);
    }

    #[test]
    fn invalid_read_limits_do_not_create_peer_storage() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        for limit in [0, 1025] {
            let options = options(directory.path().join(format!("peer-{limit}.wal")));
            assert!(DurablePeer::open_with_tuning(
                options.clone(),
                PeerTuning {
                    max_pending_reads: limit,
                    ..PeerTuning::default()
                }
            )
            .is_err());
            assert!(!options.wal_path.exists());
            assert!(!options.wal_path.with_extension("runtime.lock").exists());
        }
    }

    #[test]
    fn checkpoint_send_limits_validate_before_storage_and_configure_framing() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = tempfile::tempdir().unwrap();
        for limit in [0, 65] {
            let options = options(root.path().join(format!("bad-{limit}.wal")));
            assert!(DurablePeer::open_with_tuning(
                options.clone(),
                PeerTuning {
                    max_checkpoint_sends: Some(limit),
                    ..PeerTuning::default()
                }
            )
            .is_err());
            assert!(!options.wal_path.exists());
            assert!(!options.wal_path.with_extension("runtime.lock").exists());
        }
        for limit in [1, 64] {
            let peer = DurablePeer::open_with_tuning(
                options(root.path().join(format!("good-{limit}.wal"))),
                PeerTuning {
                    max_checkpoint_sends: Some(limit),
                    ..PeerTuning::default()
                },
            )
            .unwrap();
            assert_eq!(peer.stream.send_capacity, limit);
            assert!(peer.stream.frame_all_sends);
        }
    }

    #[test]
    fn checkpoint_inactivity_validates_before_storage_and_can_change_on_reopen() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opts = options(root.path().join("peer.wal"));
        for ticks in [0, usize::MAX / 2 + 1, usize::MAX] {
            assert!(DurablePeer::open_with_tuning(
                opts.clone(),
                PeerTuning {
                    checkpoint_inactivity_tick: Some(ticks),
                    ..Default::default()
                },
            )
            .is_err());
            assert!(!opts.wal_path.exists());
            assert!(!opts.wal_path.with_extension("runtime.lock").exists());
        }
        for ticks in [None, Some(1), Some(300), Some(usize::MAX / 2)] {
            let peer = DurablePeer::open_with_tuning(
                opts.clone(),
                PeerTuning {
                    checkpoint_inactivity_tick: ticks,
                    ..Default::default()
                },
            )
            .unwrap();
            assert_eq!(peer.checkpoint_inactivity_tick, ticks);
            assert_eq!(peer.stream.inactivity_tick, ticks.unwrap_or(100));
        }
    }

    #[test]
    fn checkpoint_inactivity_bounds_final_response_waits_without_changing_defaults() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = tempfile::tempdir().unwrap();
        for window in [None, Some(3), Some(300)] {
            let mut peer = DurablePeer::open_with_tuning(
                options(root.path().join(format!("peer-{window:?}.wal"))),
                PeerTuning {
                    checkpoint_inactivity_tick: window,
                    ..Default::default()
                },
            )
            .unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            peer.snapshot_flights.insert(2, (peer.term(), 1, 0));
            for _ in 1..window.unwrap_or(10) {
                peer.tick().unwrap();
                assert!(peer.snapshot_flights.contains_key(&2));
            }
            peer.tick().unwrap();
            assert!(peer.snapshot_flights.is_empty());
        }
    }

    #[test]
    fn checkpoint_inactivity_releases_failed_streams_without_a_second_wait() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = tempfile::tempdir().unwrap();
        let mut peer = DurablePeer::open_with_tuning(
            options(root.path().join("peer.wal")),
            PeerTuning {
                checkpoint_inactivity_tick: Some(3),
                ..Default::default()
            },
        )
        .unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let term = peer.term();
        peer.snapshot_flights.insert(2, (term, 1, 0));
        peer.stream
            .start(Message {
                from: 1,
                to: 2,
                term,
                msg_type: MessageType::MsgSnapshot as i32,
                snapshot: Some(Snapshot {
                    data: vec![7; 16],
                    metadata: Some(SnapshotMetadata {
                        index: 1,
                        term,
                        conf_state: Some(ConfState {
                            voters: vec![1],
                            ..Default::default()
                        }),
                    }),
                }),
                ..Default::default()
            })
            .unwrap();
        for _ in 0..2 {
            peer.tick().unwrap();
            assert!(peer.stream.sending_to(2));
            assert!(peer.snapshot_flights.contains_key(&2));
        }
        peer.tick().unwrap();
        assert!(!peer.stream.sending_to(2));
        assert!(!peer.snapshot_flights.contains_key(&2));
    }

    #[test]
    fn stopping_cancels_read_contexts_and_rejects_late_host_completions() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let root = tempfile::tempdir().unwrap();
        let opts = options(root.path().join("peer.wal"));
        let mut peer = DurablePeer::open(opts.clone()).unwrap();
        peer.campaign().unwrap();
        peer.process_ready(|_, _| Ok(())).unwrap();
        let token = peer.begin_read().unwrap();
        assert_eq!(peer.raw.raft.ready_read_count(), 1);
        peer.enable_async_log_reads(2).unwrap();
        for _ in 0..2 {
            assert!(async_reads::fetch(
                &peer.store,
                1,
                peer.commit_index() + 1,
                None,
                raft_core::GetEntriesContext::empty(true)
            )
            .is_err());
        }
        let mut tasks = peer.take_log_read_tasks().unwrap();
        assert_eq!(tasks.len(), 2);
        peer.stop();
        assert!(peer.pending_reads.is_empty());
        assert!(peer.deferred_reads.is_empty());
        assert_eq!(peer.raw.raft.ready_read_count(), 0);
        assert_eq!(peer.raw.raft.pending_read_count(), 0);
        assert!(peer.raw.raft.msgs.is_empty());
        assert!(peer.store.async_reads.lock().unwrap().is_none());
        assert!(peer.poll_read(token).is_err());
        assert!(peer
            .complete_log_read(tasks.pop().unwrap().execute())
            .is_err());
        drop(peer);
        let mut peer = DurablePeer::open(opts).unwrap();
        assert!(peer
            .complete_log_read(tasks.pop().unwrap().execute())
            .is_err());
    }

    #[test]
    fn packet_decoder_rejects_local_commands_and_deep_unknown_groups() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let path = path("packets");
        let mut options = options(path.clone());
        options.voters = vec![1, 2, 3];
        let mut peer = DurablePeer::open(options).unwrap();
        for kind in [
            MessageType::MsgHup,
            MessageType::MsgPropose,
            MessageType::MsgSnapshot,
            MessageType::MsgTransferLeader,
            MessageType::MsgTimeoutNow,
            MessageType::MsgUnreachable,
        ] {
            let message = Message {
                from: 2,
                to: 1,
                term: 1,
                msg_type: kind as i32,
                ..Default::default()
            };
            let bytes = Packet {
                version: 1,
                group: 1,
                message: message.encode_to_vec().into(),
            }
            .encode_to_vec();
            assert!(peer.step(&bytes).is_err());
        }
        for (index, term) in [(2, 1), (1, 0), (1, 2), (u64::MAX, 1)] {
            let message = Message {
                from: 2,
                to: 1,
                term: 1,
                msg_type: MessageType::MsgAppend as i32,
                entries: vec![Entry {
                    index,
                    term,
                    ..Default::default()
                }],
                ..Default::default()
            };
            let bytes = Packet {
                version: 1,
                group: 1,
                message: message.encode_to_vec().into(),
            }
            .encode_to_vec();
            assert!(peer.step(&bytes).is_err());
        }
        // Unknown protobuf groups are nested beyond the decoder's recursion limit.
        let mut bytes = vec![0x23; 1024];
        bytes.extend(vec![0x24; 1024]);
        assert!(peer.step(&bytes).is_err());
        drop(peer);
        std::fs::remove_file(path.with_extension("runtime.lock")).unwrap();
        std::fs::remove_file(path).unwrap();
    }
}
