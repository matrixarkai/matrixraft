// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(feature = "peer-runtime")]
//! Measures whether applying committed entries on a host worker overlaps with
//! the next persist. One voter, a real-disk journal, 4 KiB writes, and an
//! application whose per-entry cost is `AB_APPLY_US` microseconds. Each round
//! runs the synchronous callback and the pipeline with `AB_CAPACITY` outstanding
//! batches in alternating order and prints the total time for `AB_WRITES` writes.
//!
//! Run: `AB_DIR=<dir on the disk under test> AB_APPLY_US=1000 cargo test --release
//! --features peer-runtime --test async_apply_overlap_probe -- --ignored --nocapture`
use matrixraft::peer_runtime::{
    DurablePeer, PeerApplyCompletion, PeerApplyTask, PeerOptions, PeerTuning, RestoreDecision,
};
use std::sync::mpsc;
use std::time::{Duration, Instant};

fn open(dir: &std::path::Path, capacity: Option<usize>) -> DurablePeer {
    let options = PeerOptions {
        group_id: 7,
        node_id: 1,
        voters: vec![1],
        wal_path: dir.join("peer.wal"),
    };
    let tuning = PeerTuning {
        max_inflight_apply_tasks: capacity,
        ..PeerTuning::default()
    };
    DurablePeer::open_with_tuning(options, tuning).unwrap()
}

fn sync_run(dir: &std::path::Path, writes: usize, apply: Duration) -> (f64, f64) {
    let mut peer = open(dir, None);
    peer.campaign().unwrap();
    peer.process_ready(|_, _| Ok(())).unwrap();
    let mut each = Vec::with_capacity(writes);
    let start = Instant::now();
    for i in 0..writes {
        let at = Instant::now();
        peer.propose(vec![(i % 251) as u8; 4096]).unwrap();
        peer.process_ready(|_, _| {
            std::thread::sleep(apply);
            Ok(())
        })
        .unwrap();
        each.push(at.elapsed().as_secs_f64() * 1e6);
    }
    let total = start.elapsed().as_secs_f64() * 1e6;
    each.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (total, each[each.len() / 2])
}

fn async_run(dir: &std::path::Path, writes: usize, apply: Duration, capacity: usize) -> (f64, f64) {
    let mut peer = open(dir, Some(capacity));
    let restore =
        |_: matrixraft::LogId, _: &mut dyn std::io::Read, _: u64| Ok(RestoreDecision::Restored);
    peer.campaign().unwrap();
    peer.process_ready_async_apply(restore).unwrap();
    let (task_tx, task_rx) = mpsc::channel::<PeerApplyTask>();
    let (done_tx, done_rx) = mpsc::channel::<PeerApplyCompletion>();
    let worker = std::thread::spawn(move || {
        while let Ok(task) = task_rx.recv() {
            for _ in 0..task.entries().len() {
                std::thread::sleep(apply);
            }
            if done_tx.send(task.finish()).is_err() {
                break;
            }
        }
    });
    let mut each = Vec::with_capacity(writes);
    let start = Instant::now();
    let pump = |peer: &mut DurablePeer| {
        for task in peer.take_application_tasks().unwrap() {
            task_tx.send(task).unwrap();
        }
        while let Ok(done) = done_rx.try_recv() {
            peer.complete_application_task(done).unwrap();
        }
    };
    for i in 0..writes {
        let at = Instant::now();
        // A full pipeline refuses new work until a task settles; keep draining.
        loop {
            match peer.propose(vec![(i % 251) as u8; 4096]) {
                Ok(_) => break,
                Err(_) => {
                    peer.process_ready_async_apply(restore).unwrap();
                    pump(&mut peer);
                    std::thread::yield_now();
                }
            }
        }
        peer.process_ready_async_apply(restore).unwrap();
        pump(&mut peer);
        each.push(at.elapsed().as_secs_f64() * 1e6);
    }
    // Wait until every issued task has completed.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        peer.process_ready_async_apply(restore).unwrap();
        pump(&mut peer);
        if peer.applied_index() >= peer.commit_index() || Instant::now() > deadline {
            break;
        }
        std::thread::sleep(Duration::from_micros(200));
    }
    let total = start.elapsed().as_secs_f64() * 1e6;
    drop(task_tx);
    worker.join().unwrap();
    each.sort_by(|a, b| a.partial_cmp(b).unwrap());
    (total, each[each.len() / 2])
}

#[test]
#[ignore = "run explicitly to measure overlapped application"]
fn async_apply_overlap_probe() {
    let writes: usize = std::env::var("AB_WRITES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300);
    let rounds: usize = std::env::var("AB_ROUNDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let apply_us: u64 = std::env::var("AB_APPLY_US")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let capacity: usize = std::env::var("AB_CAPACITY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let base = std::env::var("AB_DIR").unwrap_or_else(|_| "/tmp".into());
    let apply = Duration::from_micros(apply_us);
    for round in 0..rounds {
        let a = tempfile::tempdir_in(&base).unwrap();
        let b = tempfile::tempdir_in(&base).unwrap();
        let (s, p) = if round % 2 == 0 {
            let s = sync_run(a.path(), writes, apply);
            (s, async_run(b.path(), writes, apply, capacity))
        } else {
            let p = async_run(b.path(), writes, apply, capacity);
            (sync_run(a.path(), writes, apply), p)
        };
        println!(
            "\nprobe round {round} apply_us={apply_us} cap={capacity}: sync total {:.0} ms (p50 write {:.0} us) async total {:.0} ms (p50 submit {:.0} us) speedup {:.2}",
            s.0 / 1e3, s.1, p.0 / 1e3, p.1, s.0 / p.0
        );
    }
}
