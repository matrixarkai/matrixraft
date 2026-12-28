// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;

#[test]
fn segmented_checkpoint_publication_survives_process_exit() {
    let _fixture = tests::PROCESS_FIXTURE.write().unwrap();
    for zero in [false, true] {
        for (phase, size, file) in [
            ("before_sync", 0, false),
            ("before_publish", 0, false),
            ("after_publish", 0, false),
            ("after_segment_unlink", 0, false),
            ("during_write", 9 * 1024 * 1024, false),
            ("before_sync", 9 * 1024 * 1024, false),
            ("before_publish", 9 * 1024 * 1024, false),
            ("after_publish", 9 * 1024 * 1024, false),
            ("after_segment_unlink", 9 * 1024 * 1024, false),
            ("after_payload_sync", 9 * 1024 * 1024, true),
            ("before_sync", 9 * 1024 * 1024, true),
            ("before_publish", 9 * 1024 * 1024, true),
            ("after_publish", 9 * 1024 * 1024, true),
            ("after_segment_unlink", 9 * 1024 * 1024, true),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let wal = dir.path().join("peer.wal");
            let config = PeerOptions {
                group_id: 1,
                node_id: 1,
                voters: vec![1],
                wal_path: wal.clone(),
            };
            let mut peer = DurablePeer::open_with_tuning(
                config.clone(),
                PeerTuning {
                    wal_segment_bytes: Some(4096),
                    wal_zero_fill_bytes: zero.then_some(4096),
                    max_log_cache_bytes: Some(4096),
                    ..Default::default()
                },
            )
            .unwrap();
            peer.campaign().unwrap();
            peer.process_ready(|_, _| Ok(())).unwrap();
            for value in 1..=7u64 {
                peer.propose(value.to_be_bytes().to_vec()).unwrap();
                peer.process_ready(|_, _| Ok(())).unwrap();
            }
            let applied = peer.applied_index();
            drop(peer);
            let original = std::fs::read(&wal).unwrap();
            let mut command = std::process::Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    "peer_runtime::tests::checkpoint_crash_child",
                    "--ignored",
                    "--nocapture",
                ])
                .env("MATRIXRAFT_CHECKPOINT_TEST_WAL", &wal)
                .env("MATRIXRAFT_CHECKPOINT_TEST_SEGMENTS", "1")
                .env("MATRIXRAFT_CHECKPOINT_TEST_PHASE", phase)
                .env("MATRIXRAFT_CHECKPOINT_TEST_SIZE", size.to_string())
                .env_remove("MATRIXRAFT_CHECKPOINT_TEST_RECOVER");
            if zero {
                command.env("MATRIXRAFT_CHECKPOINT_TEST_ZERO", "1");
            } else {
                command.env_remove("MATRIXRAFT_CHECKPOINT_TEST_ZERO");
            }
            if file {
                command.env("MATRIXRAFT_CHECKPOINT_TEST_FILE", "1");
            } else {
                command.env_remove("MATRIXRAFT_CHECKPOINT_TEST_FILE");
            }
            let child = command.output().unwrap();
            assert!(child.status.success(), "{zero} {phase}: {child:?}");
            assert!(String::from_utf8_lossy(&child.stdout).contains("CHECKPOINT_CRASH_REACHED"));
            let published = phase == "after_publish" || phase == "after_segment_unlink";
            if !published {
                assert_eq!(std::fs::read(&wal).unwrap(), original);
            }
            let mut peer = DurablePeer::open(config).unwrap();
            let value = Cell::new(0u64);
            let replayed = Cell::new(0u64);
            let restored = Cell::new(false);
            peer.process_ready_with_snapshot(
                |_, data| {
                    if !data.is_empty() {
                        let next = u64::from_be_bytes(data.try_into().unwrap());
                        assert_eq!(next, replayed.get() + 1);
                        replayed.set(next);
                        value.set(next);
                    }
                    Ok(())
                },
                |_, bytes| {
                    if size == 0 {
                        assert_eq!(u64::from_be_bytes(bytes.try_into().unwrap()), 7);
                    } else {
                        assert_eq!(bytes.len(), size);
                        assert!(bytes.iter().all(|byte| *byte == 7));
                    }
                    restored.set(true);
                    value.set(7);
                    Ok(())
                },
            )
            .unwrap();
            assert_eq!(value.get(), 7);
            assert_eq!(replayed.get(), if published { 0 } else { 7 });
            assert_eq!(restored.get(), published);
            assert_eq!(peer.applied_index(), applied);
            peer.capture_log_reader().unwrap().verify().unwrap();
        }
    }
}
