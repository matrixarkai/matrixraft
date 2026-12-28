// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(feature = "peer-runtime")]

use matrixraft::{
    peer_runtime::{DurablePeer, PeerHost, PeerOptions, PeerTuning},
    DriverOptions, RaftError,
};
use serde::{Deserialize, Serialize};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{mpsc, Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Serialize, Deserialize)]
enum Request {
    State,
    Propose(Vec<u8>),
    Packet(Vec<u8>),
}

#[derive(Default, Serialize, Deserialize)]
struct Reply {
    leader: bool,
    admitted: bool,
    applied: Vec<Vec<u8>>,
}

fn send(stream: &mut TcpStream, value: &impl Serialize) {
    let bytes = serde_json::to_vec(value).unwrap();
    stream
        .write_all(&(bytes.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(&bytes).unwrap();
}

fn receive<T: serde::de::DeserializeOwned>(stream: &mut TcpStream) -> T {
    let mut header = [0; 4];
    stream.read_exact(&mut header).unwrap();
    let length = u32::from_be_bytes(header) as usize;
    assert!(length <= 8 * 1024 * 1024);
    let mut bytes = vec![0; length];
    stream.read_exact(&mut bytes).unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

#[test]
#[ignore = "entry point for an independently hosted TCP peer process"]
fn host_process_child() {
    let Some(root) = std::env::var_os("MATRIXRAFT_HOST_PROCESS_DIR") else {
        return;
    };
    let root = PathBuf::from(root);
    let id: u64 = std::env::var("MATRIXRAFT_HOST_PROCESS_ID")
        .unwrap()
        .parse()
        .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let node = DurablePeer::open_with_tuning(
        PeerOptions {
            group_id: 71,
            node_id: id,
            voters: vec![1, 2, 3],
            wal_path: root.join(format!("{id}.wal")),
        },
        PeerTuning {
            heartbeat_tick: 1,
            election_tick: 10,
            ..Default::default()
        },
    )
    .unwrap();
    let history = Arc::new(Mutex::new(Vec::new()));
    let applied = Arc::clone(&history);
    let (outbound, packets) = mpsc::sync_channel::<Vec<matrixraft::peer_runtime::PeerPacket>>(64);
    let directory = root.clone();
    thread::spawn(move || {
        while let Ok(batch) = packets.recv() {
            for packet in batch {
                let address =
                    std::fs::read_to_string(directory.join(format!("{}.addr", packet.to)));
                if let Ok(address) = address {
                    if let Ok(mut stream) = TcpStream::connect_timeout(
                        &address.parse().unwrap(),
                        Duration::from_millis(100),
                    ) {
                        stream.set_nodelay(true).unwrap();
                        stream
                            .set_write_timeout(Some(Duration::from_millis(100)))
                            .unwrap();
                        // Delivery failure is retried by periodic consensus traffic.
                        let bytes = serde_json::to_vec(&Request::Packet(packet.bytes)).unwrap();
                        let _ = stream
                            .write_all(&(bytes.len() as u32).to_be_bytes())
                            .and_then(|()| stream.write_all(&bytes));
                    }
                }
            }
        }
    });
    let mut host = PeerHost::start(DriverOptions {
        tick_interval_ms: 10,
        ..Default::default()
    })
    .unwrap();
    let handle = host
        .register(
            node,
            Box::new(move |peer| {
                peer.process_ready(|_, data| {
                    if !data.is_empty() {
                        applied.lock().unwrap().push(data.to_vec());
                    }
                    Ok(())
                })
            }),
            Arc::new(move |_, packets| {
                outbound
                    .try_send(packets)
                    .map_err(|_| RaftError::Transport("test TCP dispatch queue full".into()))
            }),
        )
        .unwrap();
    let pending = root.join(format!("{id}.pending"));
    std::fs::write(&pending, listener.local_addr().unwrap().to_string()).unwrap();
    std::fs::rename(pending, root.join(format!("{id}.addr"))).unwrap();
    for stream in listener.incoming() {
        let mut stream = stream.unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        let request: Request = receive(&mut stream);
        let reply = match request {
            Request::Packet(bytes) => {
                let _ = handle
                    .submit(bytes.len(), move |peer| peer.step_owned(bytes))
                    .unwrap()
                    .wait_timeout(WAIT);
                continue;
            }
            Request::Propose(bytes) => Reply {
                admitted: handle
                    .submit(bytes.len(), move |peer| peer.propose(bytes))
                    .unwrap()
                    .wait_timeout(WAIT)
                    .is_ok(),
                ..Default::default()
            },
            Request::State => Reply {
                leader: handle
                    .submit(1, |peer| Ok(peer.is_leader()))
                    .unwrap()
                    .wait_timeout(WAIT)
                    .unwrap(),
                applied: history.lock().unwrap().clone(),
                ..Default::default()
            },
        };
        send(&mut stream, &reply);
    }
}

struct Process {
    child: Child,
    address: String,
    id: u64,
}

impl Process {
    fn start(root: &Path, id: u64) -> Self {
        let address = root.join(format!("{id}.addr"));
        if address.exists() {
            std::fs::remove_file(&address).unwrap();
        }
        let child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "host_process_child", "--ignored", "--nocapture"])
            .env("MATRIXRAFT_HOST_PROCESS_DIR", root)
            .env("MATRIXRAFT_HOST_PROCESS_ID", id.to_string())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap();
        let mut process = Self {
            child,
            address: String::new(),
            id,
        };
        let deadline = Instant::now() + WAIT;
        loop {
            assert!(
                process.child.try_wait().unwrap().is_none(),
                "peer process exited during startup"
            );
            if let Ok(value) = std::fs::read_to_string(&address) {
                process.address = value;
                return process;
            }
            assert!(Instant::now() < deadline, "peer process startup timed out");
            thread::sleep(Duration::from_millis(5));
        }
    }

    fn request(&self, request: Request) -> Reply {
        let mut stream = TcpStream::connect_timeout(&self.address.parse().unwrap(), WAIT).unwrap();
        stream.set_nodelay(true).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        send(&mut stream, &request);
        receive(&mut stream)
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn eventually(mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !check() {
        assert!(Instant::now() < deadline, "TCP peer progress timed out");
        thread::sleep(Duration::from_millis(10));
    }
}

#[test]
fn background_hosts_elect_fail_over_and_recover_across_tcp_processes() {
    let root = tempfile::tempdir().unwrap();
    let mut peers: Vec<_> = (1..=3).map(|id| Process::start(root.path(), id)).collect();
    let mut leader = None;
    eventually(|| {
        let elected: Vec<_> = peers
            .iter()
            .enumerate()
            .filter_map(|(i, peer)| peer.request(Request::State).leader.then_some(i))
            .collect();
        leader = (elected.len() == 1).then(|| elected[0]);
        leader.is_some()
    });
    let leader = leader.unwrap();
    assert!(
        peers[leader]
            .request(Request::Propose(b"before-exit".to_vec()))
            .admitted
    );
    eventually(|| {
        peers
            .iter()
            .all(|peer| peer.request(Request::State).applied == [b"before-exit".to_vec()])
    });
    let stopped = peers.remove(leader);
    let stopped_id = stopped.id;
    drop(stopped);
    let mut replacement = None;
    eventually(|| {
        replacement = peers
            .iter()
            .position(|peer| peer.request(Request::State).leader);
        replacement.is_some()
    });
    assert!(
        peers[replacement.unwrap()]
            .request(Request::Propose(b"after-exit".to_vec()))
            .admitted
    );
    let expected = vec![b"before-exit".to_vec(), b"after-exit".to_vec()];
    eventually(|| {
        peers
            .iter()
            .all(|peer| peer.request(Request::State).applied == expected)
    });
    peers.push(Process::start(root.path(), stopped_id));
    eventually(|| {
        peers
            .iter()
            .all(|peer| peer.request(Request::State).applied == expected)
    });
}
