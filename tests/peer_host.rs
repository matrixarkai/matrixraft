// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(feature = "peer-runtime")]

use matrixraft::{
    peer_runtime::{
        DurablePeer, PeerHost, PeerHostHandle, PeerOptions, PeerPacketDispatch, PeerProposalStatus,
        PeerReadyHandler, PeerTuning,
    },
    DriverGroupKey, DriverOptions, RaftError,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc, Arc, Mutex, Weak,
    },
    thread,
    time::{Duration, Instant},
};

const WAIT: Duration = Duration::from_secs(6);
type History = Arc<Mutex<Vec<Vec<u8>>>>;

fn eventually(mut check: impl FnMut() -> bool) {
    let deadline = Instant::now() + WAIT;
    while !check() {
        assert!(
            Instant::now() < deadline,
            "peer host progress deadline elapsed"
        );
        thread::sleep(Duration::from_millis(5));
    }
}

fn peer(root: &Path, group: u64, id: u64, voters: u64) -> DurablePeer {
    DurablePeer::open_with_membership_and_tuning(
        PeerOptions {
            group_id: group,
            node_id: id,
            voters: (1..=voters).collect(),
            wal_path: root.join(format!("{group}-{id}.wal")),
        },
        (1..=voters).collect(),
        PeerTuning {
            heartbeat_tick: 1,
            election_tick: 5,
            max_pending_proposal_receipts: Some(32),
            ..Default::default()
        },
    )
    .unwrap()
}

fn ready(history: &History) -> PeerReadyHandler {
    let history = Arc::clone(history);
    Box::new(move |peer| {
        peer.process_ready(|_, data| {
            if !data.is_empty() {
                history.lock().unwrap().push(data.to_vec());
            }
            Ok(())
        })
    })
}

fn discard() -> PeerPacketDispatch {
    Arc::new(|_, _| Ok(()))
}

#[derive(Default)]
struct Network {
    peers: Mutex<BTreeMap<DriverGroupKey, Weak<PeerHostHandle>>>,
    blocked: Mutex<BTreeSet<u64>>,
    unavailable: AtomicBool,
}

impl Network {
    fn dispatch(self: &Arc<Self>) -> PeerPacketDispatch {
        let network = Arc::clone(self);
        Arc::new(move |from, packets| {
            if network.unavailable.load(Ordering::Acquire) {
                return Err(RaftError::Transport("test network unavailable".into()));
            }
            for packet in packets {
                let blocked = network.blocked.lock().unwrap();
                if blocked.contains(&from.node_id) || blocked.contains(&packet.to) {
                    continue;
                }
                drop(blocked);
                let target = network
                    .peers
                    .lock()
                    .unwrap()
                    .get(&DriverGroupKey::new(from.group_id, packet.to))
                    .and_then(Weak::upgrade);
                if let Some(target) = target {
                    let _ = target.submit(packet.bytes.len(), move |peer| {
                        peer.step_owned(packet.bytes)
                    })?;
                }
            }
            Ok(())
        })
    }
}

fn leader(handles: &[Arc<PeerHostHandle>]) -> Option<usize> {
    let leaders: Vec<_> = handles
        .iter()
        .enumerate()
        .filter_map(|(index, handle)| {
            handle
                .submit(1, |peer| Ok(peer.is_leader()))
                .unwrap()
                .wait_timeout(WAIT)
                .unwrap()
                .then_some(index)
        })
        .collect();
    (leaders.len() == 1).then(|| leaders[0])
}

#[test]
fn automatic_ticks_elect_replicate_fail_over_and_replay_independent_peers() {
    let root = tempfile::tempdir().unwrap();
    let network = Arc::new(Network::default());
    network.unavailable.store(true, Ordering::Release);
    let mut host = PeerHost::start(DriverOptions {
        worker_num: 2,
        tick_interval_ms: 10,
        ..Default::default()
    })
    .unwrap();
    let mut histories = Vec::new();
    let mut handles = Vec::new();
    for id in 1..=3 {
        let history = History::default();
        let handle = Arc::new(
            host.register(
                peer(root.path(), 17, id, 3),
                ready(&history),
                network.dispatch(),
            )
            .unwrap(),
        );
        network
            .peers
            .lock()
            .unwrap()
            .insert(handle.key(), Arc::downgrade(&handle));
        handles.push(handle);
        histories.push(history);
    }
    thread::sleep(Duration::from_millis(150));
    assert!(leader(&handles).is_none());
    network.unavailable.store(false, Ordering::Release);
    eventually(|| leader(&handles).is_some());
    let first = leader(&handles).unwrap();
    let receipt = handles[first]
        .submit(5, |peer| {
            peer.propose_tracked(b"first".to_vec(), Some(WAIT))
        })
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    eventually(|| receipt.status() == PeerProposalStatus::Applied);
    eventually(|| {
        histories
            .iter()
            .all(|history| *history.lock().unwrap() == [b"first".to_vec()])
    });
    network
        .blocked
        .lock()
        .unwrap()
        .insert(handles[first].key().node_id);
    let unconfirmed = handles[first]
        .submit(8, |peer| {
            peer.propose_tracked(b"isolated".to_vec(), Some(WAIT))
        })
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    let mut next = None;
    eventually(|| {
        next = handles
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != first)
            .find_map(|(i, handle)| {
                handle
                    .submit(1, |peer| Ok(peer.is_leader()))
                    .unwrap()
                    .wait_timeout(WAIT)
                    .unwrap()
                    .then_some(i)
            });
        next.is_some()
    });
    let second = next.unwrap();
    let receipt = handles[second]
        .submit(6, |peer| {
            peer.propose_tracked(b"second".to_vec(), Some(WAIT))
        })
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    eventually(|| receipt.status() == PeerProposalStatus::Applied);
    assert_ne!(unconfirmed.status(), PeerProposalStatus::Applied);
    network.blocked.lock().unwrap().clear();
    let expected = vec![b"first".to_vec(), b"second".to_vec()];
    eventually(|| {
        histories
            .iter()
            .all(|history| *history.lock().unwrap() == expected)
    });
    host.stop().unwrap();
    for handle in &handles {
        assert!(handle.submit(1, |peer| Ok(peer.term())).is_err());
    }
    let mut reopened = PeerHost::start(DriverOptions {
        tick_interval_ms: 10,
        ..Default::default()
    })
    .unwrap();
    let mut replayed = Vec::new();
    let mut replacements = Vec::new();
    for id in 1..=3 {
        let history = History::default();
        let handle = Arc::new(
            reopened
                .register(
                    peer(root.path(), 17, id, 3),
                    ready(&history),
                    network.dispatch(),
                )
                .unwrap(),
        );
        network
            .peers
            .lock()
            .unwrap()
            .insert(handle.key(), Arc::downgrade(&handle));
        replacements.push(handle);
        replayed.push(history);
    }
    eventually(|| {
        replayed
            .iter()
            .all(|history| *history.lock().unwrap() == expected)
    });
    reopened.stop().unwrap();
}

#[test]
fn commands_are_refused_before_execution_at_the_queue_bound() {
    let root = tempfile::tempdir().unwrap();
    let mut host = PeerHost::start(DriverOptions {
        max_queue_depth: 1,
        tick_interval_ms: 10_000,
        ..Default::default()
    })
    .unwrap();
    let (entered, started) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let mut first = true;
    let handle = host
        .register(
            peer(root.path(), 17, 1, 1),
            Box::new(move |peer| {
                if first {
                    first = false;
                    entered.send(()).unwrap();
                    gate.recv().unwrap();
                }
                peer.process_ready(|_, _| Ok(()))
            }),
            discard(),
        )
        .unwrap();
    started.recv_timeout(WAIT).unwrap();
    let called = Arc::new(AtomicUsize::new(0));
    let admitted_calls = Arc::clone(&called);
    let admitted = handle
        .submit(1, move |_| {
            admitted_calls.fetch_add(1, Ordering::SeqCst);
            Ok(42)
        })
        .unwrap();
    let refused_calls = Arc::clone(&called);
    assert!(handle
        .submit(1, move |_| {
            refused_calls.fetch_add(100, Ordering::SeqCst);
            Ok(())
        })
        .is_err());
    release.send(()).unwrap();
    assert_eq!(admitted.wait_timeout(WAIT).unwrap(), 42);
    assert_eq!(called.load(Ordering::SeqCst), 1);
    host.stop().unwrap();
}

#[test]
fn removal_quiesces_callbacks_cancels_queued_commands_and_releases_storage() {
    let root = tempfile::tempdir().unwrap();
    let mut host = PeerHost::start(DriverOptions {
        tick_interval_ms: 10_000,
        ..Default::default()
    })
    .unwrap();
    let (entered, started) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let mut first = true;
    let handle = host
        .register(
            peer(root.path(), 17, 1, 1),
            Box::new(move |peer| {
                if first {
                    first = false;
                    entered.send(()).unwrap();
                    gate.recv().unwrap();
                }
                peer.process_ready(|_, _| Ok(()))
            }),
            discard(),
        )
        .unwrap();
    started.recv_timeout(WAIT).unwrap();
    let calls = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&calls);
    let queued = handle
        .submit(1, move |_| {
            called.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    let key = handle.key();
    let (removed, finished) = mpsc::channel();
    let removal = thread::spawn(move || {
        host.remove(key).unwrap();
        removed.send(()).unwrap();
        host
    });
    assert!(finished.recv_timeout(Duration::from_millis(40)).is_err());
    release.send(()).unwrap();
    finished.recv_timeout(WAIT).unwrap();
    let mut host = removal.join().unwrap();
    assert!(queued.wait_timeout(WAIT).is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let history = History::default();
    let replacement = host
        .register(peer(root.path(), 17, 1, 1), ready(&history), discard())
        .unwrap();
    assert!(handle.submit(1, |_| Ok(())).is_err());
    replacement
        .submit(1, |peer| Ok(peer.node_id()))
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    host.stop().unwrap();
}

#[test]
fn worker_callbacks_cannot_block_waiting_for_other_commands() {
    let root = tempfile::tempdir().unwrap();
    let mut host = PeerHost::start(DriverOptions::default()).unwrap();
    let handle = host
        .register(
            peer(root.path(), 17, 1, 1),
            ready(&History::default()),
            discard(),
        )
        .unwrap();
    let nested = handle.clone();
    assert!(handle
        .submit(1, move |_| {
            Ok(nested.submit(1, |_| Ok(7))?.wait().is_err())
        })
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap());
    handle
        .submit(1, |_| Ok(()))
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    host.stop().unwrap();
}

#[test]
fn callback_failure_is_fenced_without_losing_the_shared_worker() {
    let root = tempfile::tempdir().unwrap();
    let mut host = PeerHost::start(DriverOptions::default()).unwrap();
    let failed = host
        .register(
            peer(root.path(), 17, 1, 1),
            Box::new(|_| {
                panic!("intentional application callback failure");
            }),
            discard(),
        )
        .unwrap();
    let healthy = host
        .register(
            peer(root.path(), 18, 1, 1),
            ready(&History::default()),
            discard(),
        )
        .unwrap();
    // Nothing has to be submitted to learn that the group failed.
    eventually(|| matches!(failed.failure(), Some(RaftError::Storage(_))));
    assert!(healthy.failure().is_none());
    assert!(matches!(
        failed.submit(1, |_| Ok(())),
        Err(RaftError::Storage(_))
    ));
    assert_eq!(
        healthy
            .submit(1, |peer| Ok(peer.node_id()))
            .unwrap()
            .wait_timeout(WAIT)
            .unwrap(),
        1
    );
    host.stop().unwrap();
}

#[test]
fn zero_host_budgets_are_rejected() {
    for options in [
        DriverOptions {
            max_queue_depth: 0,
            ..Default::default()
        },
        DriverOptions {
            max_messages_each_poll: 0,
            ..Default::default()
        },
        DriverOptions {
            driver_batch_bytes: 0,
            ..Default::default()
        },
        DriverOptions {
            worker_num: 0,
            ..Default::default()
        },
        DriverOptions {
            tick_interval_ms: 0,
            ..Default::default()
        },
    ] {
        assert!(PeerHost::start(options).is_err());
    }
}

#[test]
fn shared_host_recycles_reported_durable_application_without_manual_trimming() {
    let root = tempfile::tempdir().unwrap();
    let config = PeerOptions {
        group_id: 71,
        node_id: 1,
        voters: vec![1],
        wal_path: root.path().join("recycle.wal"),
    };
    let settings = PeerTuning {
        wal_recycle_after_bytes: Some(4096),
        max_log_cache_bytes: Some(1),
        ..Default::default()
    };
    let durable = DurablePeer::open_with_tuning(config.clone(), settings).unwrap();
    let history = History::default();
    let mut host = PeerHost::start(DriverOptions {
        worker_num: 1,
        tick_interval_ms: 10,
        ..Default::default()
    })
    .unwrap();
    let handle = host.register(durable, ready(&history), discard()).unwrap();
    handle
        .submit(1, DurablePeer::campaign)
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    eventually(|| {
        handle
            .submit(1, |peer| Ok(peer.is_leader()))
            .unwrap()
            .wait_timeout(WAIT)
            .unwrap()
    });
    let payloads: Vec<_> = (0..32).map(|n| vec![n; 256]).collect();
    let submitted = payloads.clone();
    let last = handle
        .submit(8192, move |peer| {
            Ok(peer.propose_batch(submitted)?.last().unwrap().index)
        })
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    eventually(|| history.lock().unwrap().len() == 32);
    let before = handle
        .submit(1, |peer| peer.persisted_wal_bytes())
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    handle
        .submit(1, move |peer| peer.set_flushed_index(last))
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    eventually(|| {
        handle
            .submit(1, move |peer| {
                Ok(peer.capture_log_reader()?.entries(1, 2, None).is_err()
                    && peer.persisted_wal_bytes()? < before / 2)
            })
            .unwrap()
            .wait_timeout(WAIT)
            .unwrap()
    });
    assert_eq!(*history.lock().unwrap(), payloads);
    host.stop().unwrap();
    drop(handle);
    let mut reopened = DurablePeer::open(config).unwrap();
    assert_eq!(reopened.flushed_index().unwrap(), last);
    reopened
        .process_ready_with_snapshot(
            |_, data| {
                assert!(data.is_empty());
                Ok(())
            },
            |_, _| panic!("flushed application must not restore a marker"),
        )
        .unwrap();
}

#[test]
fn bounded_application_batches_continue_without_waiting_for_another_tick() {
    let root = tempfile::tempdir().unwrap();
    let mut host = PeerHost::start(DriverOptions {
        tick_interval_ms: 60_000,
        ..Default::default()
    })
    .unwrap();
    let history = History::default();
    let node = DurablePeer::open_with_tuning(
        PeerOptions {
            group_id: 17,
            node_id: 1,
            voters: vec![1],
            wal_path: root.path().join("bounded.wal"),
        },
        PeerTuning {
            max_apply_bytes: Some(32),
            ..Default::default()
        },
    )
    .unwrap();
    let handle = host.register(node, ready(&history), discard()).unwrap();
    handle
        .submit(1, |peer| peer.campaign())
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    let expected: Vec<_> = (0u8..32).map(|value| vec![value; 50]).collect();
    let payloads = expected.clone();
    handle
        .submit(1600, move |peer| peer.propose_batch(payloads))
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    eventually(|| *history.lock().unwrap() == expected);
    host.stop().unwrap();
}

#[test]
fn a_response_wait_timeout_does_not_cancel_an_admitted_command() {
    let root = tempfile::tempdir().unwrap();
    let mut host = PeerHost::start(DriverOptions::default()).unwrap();
    let handle = host
        .register(
            peer(root.path(), 17, 1, 1),
            ready(&History::default()),
            discard(),
        )
        .unwrap();
    let (entered, started) = mpsc::channel();
    let (release, gate) = mpsc::channel();
    let calls = Arc::new(AtomicUsize::new(0));
    let called = Arc::clone(&calls);
    let request = handle
        .submit(1, move |_| {
            entered.send(()).unwrap();
            gate.recv().unwrap();
            called.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
        .unwrap();
    started.recv_timeout(WAIT).unwrap();
    assert!(request.wait_timeout(Duration::from_millis(10)).is_err());
    release.send(()).unwrap();
    handle
        .submit(1, |_| Ok(()))
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    host.stop().unwrap();
}

#[test]
fn dropping_a_host_inside_a_worker_defers_quiescent_cleanup() {
    let root = tempfile::tempdir().unwrap();
    let owner = Arc::new(Mutex::new(Some(
        PeerHost::start(DriverOptions::default()).unwrap(),
    )));
    let handle = owner
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .register(
            peer(root.path(), 17, 1, 1),
            ready(&History::default()),
            discard(),
        )
        .unwrap();
    let captured = Arc::clone(&owner);
    handle
        .submit(1, move |_| {
            drop(captured.lock().unwrap().take());
            Ok(())
        })
        .unwrap()
        .wait_timeout(WAIT)
        .unwrap();
    eventually(|| handle.submit(1, |_| Ok(())).is_err());
    eventually(|| {
        DurablePeer::open_with_membership(
            PeerOptions {
                group_id: 17,
                node_id: 1,
                voters: vec![1],
                wal_path: root.path().join("17-1.wal"),
            },
            vec![1],
        )
        .is_ok()
    });
}
