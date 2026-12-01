// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

//! Local comparison of independent and shared WAL durability.
//! Run with `cargo run --release --features peer-runtime --example shared_wal_latency`.
//! Pass `-- 1` to measure the single-writer fallback.
//! Allocation counts cover Ready calls and their callbacks. Proposals,
//! worker creation, and benchmark bookkeeping are outside that scope.

#[cfg(all(target_os = "linux", feature = "peer-runtime"))]
mod allocations {
    use std::{
        alloc::{GlobalAlloc, Layout, System},
        cell::Cell,
    };

    thread_local! {
        static TOTAL: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
    }

    pub fn now() -> (usize, usize) {
        TOTAL.get()
    }

    fn record(size: usize) {
        let _ = TOTAL.try_with(|total| {
            let (calls, bytes) = total.get();
            total.set((calls + 1, bytes + size));
        });
    }

    struct Counter;

    unsafe impl GlobalAlloc for Counter {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc(layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            record(layout.size());
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
            record(size);
            unsafe { System.realloc(ptr, layout, size) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            unsafe { System.dealloc(ptr, layout) }
        }
    }

    #[global_allocator]
    static ALLOCATOR: Counter = Counter;
}

#[cfg(all(target_os = "linux", feature = "peer-runtime"))]
fn main() {
    use matrixraft::peer_runtime::{DurablePeer, PeerOptions, SharedWalDurability};
    use std::{
        sync::Arc,
        thread,
        time::{Duration, Instant},
    };

    const ROUNDS: usize = 128;
    let mut args = std::env::args().skip(1);
    let (groups, capacity) = match (args.next().as_deref(), args.next().as_deref(), args.next()) {
        (groups @ (None | Some("1" | "4" | "8")), capacity @ (None | Some("4" | "8")), None) => (
            groups.unwrap_or("4").parse::<usize>().unwrap(),
            capacity.unwrap_or("4").parse::<usize>().unwrap(),
        ),
        _ => {
            eprintln!("usage: shared_wal_latency [1|4|8] [4|8]");
            std::process::exit(2);
        }
    };
    let window_us = std::env::var("MATRIXRAFT_BENCH_SHARED_WAL_WINDOW_US").map_or(2_000, |value| {
        value
            .parse::<u64>()
            .expect("MATRIXRAFT_BENCH_SHARED_WAL_WINDOW_US must be an integer")
    });

    let stagger_us = std::env::var("MATRIXRAFT_BENCH_SHARED_WAL_STAGGER_US").map_or(0, |value| {
        value
            .parse::<u32>()
            .expect("MATRIXRAFT_BENCH_SHARED_WAL_STAGGER_US must be an integer")
    });
    println!(
        "mode,groups,batch_capacity,rounds,syncs,wal_bytes,p50_round_us,p99_round_us,allocation_calls,allocation_requested_bytes,window_us,stagger_us"
    );
    for mode in ["independent", "concurrent", "single-driver"] {
        let directory = tempfile::tempdir().unwrap();
        let coordinator = (mode != "independent").then(|| {
            Arc::new(
                SharedWalDurability::new(
                    directory.path(),
                    Duration::from_micros(window_us),
                    capacity,
                )
                .unwrap(),
            )
        });
        let mut peers: Vec<_> = (1..=groups)
            .map(|group| {
                let mut peer = DurablePeer::open(PeerOptions {
                    group_id: group as u64,
                    node_id: 1,
                    voters: vec![1],
                    wal_path: directory.path().join(format!("{group}.wal")),
                })
                .unwrap();
                peer.campaign().unwrap();
                peer.process_ready(|_, _| Ok(())).unwrap();
                if let Some(coordinator) = coordinator.as_ref().filter(|_| mode == "concurrent") {
                    peer.set_shared_wal_durability(Arc::clone(coordinator))
                        .unwrap();
                }
                peer
            })
            .collect();
        let initial_barriers: u64 = peers
            .iter()
            .map(|peer| peer.persisted_wal_barriers().unwrap())
            .sum();
        let initial_bytes: u64 = peers
            .iter()
            .map(|peer| peer.persisted_wal_bytes().unwrap())
            .sum();
        let mut samples = Vec::with_capacity(ROUNDS);
        let mut ready_results = Vec::with_capacity(groups);
        let (mut allocation_calls, mut allocation_bytes) = (0, 0);
        for _ in 0..ROUNDS {
            for peer in &mut peers {
                peer.propose(vec![42; 4096]).unwrap();
            }
            if let Some(coordinator) = coordinator.as_ref().filter(|_| mode == "single-driver") {
                let mut applied = 0;
                let (calls_before, bytes_before) = allocations::now();
                let start = Instant::now();
                for batch_peers in peers.chunks_mut(capacity) {
                    DurablePeer::process_ready_group_into(
                        batch_peers,
                        coordinator,
                        |_, _, batch| {
                            for entry in batch.iter() {
                                assert_eq!(entry.payload, &[42; 4096]);
                                applied += 1;
                            }
                            Ok(batch.len())
                        },
                        |_, _, _, _, _| panic!("unexpected checkpoint restore"),
                        &mut ready_results,
                    )
                    .unwrap();
                    for result in ready_results.drain(..) {
                        assert!(result.unwrap().is_empty());
                    }
                }
                let elapsed = start.elapsed();
                let (calls, bytes) = allocations::now();
                allocation_calls += calls - calls_before;
                allocation_bytes += bytes - bytes_before;
                assert_eq!(applied, groups);
                samples.push(elapsed.as_micros());
                continue;
            }
            let (start, end) = thread::scope(|scope| {
                let handles: Vec<_> = peers
                    .iter_mut()
                    .enumerate()
                    .map(|(index, peer)| {
                        scope.spawn(move || {
                            if index != 0 && stagger_us != 0 {
                                thread::sleep(Duration::from_micros(
                                    u64::from(stagger_us) * index as u64,
                                ));
                            }
                            let (calls_before, bytes_before) = allocations::now();
                            let start = Instant::now();
                            let mut applied = 0;
                            peer.process_ready(|_, bytes| {
                                assert_eq!(bytes, &[42; 4096]);
                                applied += 1;
                                Ok(())
                            })
                            .unwrap();
                            let finished = Instant::now();
                            let (calls, bytes) = allocations::now();
                            assert_eq!(applied, 1);
                            (start, finished, calls - calls_before, bytes - bytes_before)
                        })
                    })
                    .collect();
                let mut start = Instant::now();
                let mut end = None;
                for handle in handles {
                    let (entered, finished, calls, bytes) = handle.join().unwrap();
                    allocation_calls += calls;
                    allocation_bytes += bytes;
                    start = start.min(entered);
                    end = Some(end.map_or(finished, |latest: Instant| latest.max(finished)));
                }
                (start, end.unwrap())
            });
            samples.push((end - start).as_micros());
        }
        samples.sort_unstable();
        let syncs = coordinator.as_ref().map_or_else(
            || {
                peers
                    .iter()
                    .map(|peer| peer.persisted_wal_barriers().unwrap())
                    .sum::<u64>()
                    - initial_barriers
            },
            |coordinator| coordinator.barriers(),
        );
        let bytes = peers
            .iter()
            .map(|peer| peer.persisted_wal_bytes().unwrap())
            .sum::<u64>()
            - initial_bytes;
        println!(
            "{mode},{groups},{capacity},{ROUNDS},{syncs},{bytes},{},{},{allocation_calls},{allocation_bytes},{window_us},{stagger_us}",
            samples[ROUNDS.div_ceil(2) - 1],
            samples[(ROUNDS * 99).div_ceil(100) - 1],
        );
    }
}

#[cfg(not(all(target_os = "linux", feature = "peer-runtime")))]
fn main() {
    eprintln!("shared_wal_latency requires Linux and the peer-runtime feature");
}
