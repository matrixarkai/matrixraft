// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(feature = "peer-runtime")]

use matrixraft::peer_runtime::{DurablePeer, PeerOptions, PeerTuning};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

fn options(root: &Path, name: &str) -> PeerOptions {
    PeerOptions {
        group_id: 83,
        node_id: 1,
        voters: vec![1],
        wal_path: root.join(name),
    }
}
fn tuning(zero: bool) -> PeerTuning {
    PeerTuning {
        wal_segment_bytes: Some(4096),
        wal_zero_fill_bytes: zero.then_some(4096),
        wal_preallocate_bytes: (!zero).then_some(4096),
        max_log_cache_bytes: Some(4096),
        ..Default::default()
    }
}
fn settle(peer: &mut DurablePeer, history: &mut Vec<Vec<u8>>) {
    for _ in 0..128 {
        peer.process_ready_with_snapshot(
            |_, bytes| {
                if !bytes.is_empty() {
                    history.push(bytes.to_vec());
                }
                Ok(())
            },
            |_, _| panic!("no image restoration expected"),
        )
        .unwrap();
        if !peer.has_ready() {
            return;
        }
    }
    panic!("local peer work did not settle");
}
fn write(peer: &mut DurablePeer, history: &mut Vec<Vec<u8>>, low: u8, high: u8) {
    for n in low..high {
        peer.propose(vec![n; 1024]).unwrap();
        settle(peer, history);
    }
}
fn save(path: &Path, bytes: &[u8]) {
    let mut file = File::create(path).unwrap();
    file.write_all(bytes).unwrap();
    file.sync_all().unwrap();
    #[cfg(unix)]
    File::open(path.parent().unwrap())
        .unwrap()
        .sync_all()
        .unwrap();
}
fn data_files(path: &Path) -> Vec<PathBuf> {
    let mut root = path.as_os_str().to_os_string();
    root.push(".segments");
    let mut files: Vec<_> = fs::read_dir(PathBuf::from(root))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir())
        .flat_map(|entry| fs::read_dir(entry.path()).unwrap().filter_map(Result::ok))
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "wal"))
        .collect();
    files.sort();
    files
}

#[test]
fn segmented_journals_recycle_replay_and_preserve_captured_generations_in_both_layouts() {
    for zero in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let config = options(dir.path(), "peer.wal");
        let app = dir.path().join("application.json");
        let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning(zero)).unwrap();
        let mut history = Vec::new();
        peer.campaign().unwrap();
        settle(&mut peer, &mut history);
        write(&mut peer, &mut history, 0, 96);
        let last = peer.applied_index();
        let floor = last - 16;
        let mut captured = peer.capture_log_reader().unwrap();
        let entries = captured.entries(2, last + 1, None).unwrap();
        assert_eq!(
            entries
                .iter()
                .map(|entry| entry.data.clone())
                .collect::<Vec<_>>(),
            history
        );
        assert!(data_files(&config.wal_path).len() > 16);
        assert_eq!(fs::metadata(&config.wal_path).unwrap().len(), 40);
        save(&app, &serde_json::to_vec(&history[..80]).unwrap());
        peer.set_flushed_index(floor).unwrap();
        peer.trim_flushed_log().unwrap();
        assert_eq!(captured.entries(2, last + 1, None).unwrap(), entries);
        captured.verify().unwrap();
        let mut current = peer.capture_log_reader().unwrap();
        assert!(current.entries(2, 3, None).is_err());
        assert_eq!(
            current.entries(floor + 1, last + 1, None).unwrap(),
            entries[80..]
        );
        drop(current);
        drop(peer);
        let mut peer = DurablePeer::open_with_tuning(
            config.clone(),
            PeerTuning {
                max_log_cache_bytes: Some(4096),
                ..Default::default()
            },
        )
        .unwrap();
        let mut replayed: Vec<Vec<u8>> = serde_json::from_slice(&fs::read(&app).unwrap()).unwrap();
        settle(&mut peer, &mut replayed);
        assert_eq!(replayed, history);
        peer.campaign().unwrap();
        settle(&mut peer, &mut replayed);
        write(&mut peer, &mut replayed, 96, 112);
        peer.checkpoint(serde_json::to_vec(&replayed).unwrap())
            .unwrap();
        drop(captured);
        assert_eq!(&fs::read(&config.wal_path).unwrap()[..8], b"MRSEG001");
        drop(peer);
        let mut peer = DurablePeer::open_with_tuning(
            config,
            PeerTuning {
                max_log_cache_bytes: Some(4096),
                ..Default::default()
            },
        )
        .unwrap();
        let mut restored: Vec<Vec<u8>> = Vec::new();
        peer.process_ready_with_snapshot(
            |_, data| {
                assert!(data.is_empty());
                Ok(())
            },
            |_, data| {
                restored = serde_json::from_slice(data).unwrap();
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(restored, replayed);
    }
}

#[test]
fn legacy_journals_convert_only_at_checkpoint_publication() {
    let dir = tempfile::tempdir().unwrap();
    let config = options(dir.path(), "peer.wal");
    let mut peer = DurablePeer::open(config.clone()).unwrap();
    let mut history = Vec::new();
    peer.campaign().unwrap();
    settle(&mut peer, &mut history);
    write(&mut peer, &mut history, 0, 20);
    drop(peer);
    let original = fs::read(&config.wal_path).unwrap();
    let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning(false)).unwrap();
    let mut replayed = Vec::new();
    settle(&mut peer, &mut replayed);
    assert_eq!(replayed, history);
    assert_eq!(fs::read(&config.wal_path).unwrap(), original);
    let mut old = peer.capture_log_reader().unwrap();
    peer.checkpoint(serde_json::to_vec(&history).unwrap())
        .unwrap();
    assert_eq!(&fs::read(&config.wal_path).unwrap()[..8], b"MRSEG001");
    old.verify().unwrap();
    assert_eq!(old.entries(2, 22, None).unwrap().len(), 20);
    drop(peer);
    let mut peer = DurablePeer::open(config).unwrap();
    let mut restored: Vec<Vec<u8>> = Vec::new();
    peer.process_ready_with_snapshot(
        |_, _| Ok(()),
        |_, bytes| {
            restored = serde_json::from_slice(bytes).unwrap();
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(restored, history);
}

#[test]
fn segmented_recovery_repairs_only_a_torn_active_tail_not_sealed_damage() {
    let dir = tempfile::tempdir().unwrap();
    let config = options(dir.path(), "peer.wal");
    let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning(false)).unwrap();
    let mut history = Vec::new();
    peer.campaign().unwrap();
    settle(&mut peer, &mut history);
    write(&mut peer, &mut history, 0, 24);
    drop(peer);
    let files = data_files(&config.wal_path);
    assert!(files.len() > 2);
    let active = files.last().unwrap();
    let length = fs::metadata(active).unwrap().len();
    let prefix = fs::read(&files[0]).unwrap()[..3].to_vec();
    let mut tail = OpenOptions::new().append(true).open(active).unwrap();
    tail.write_all(&prefix).unwrap();
    tail.sync_all().unwrap();
    drop(tail);
    let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning(false)).unwrap();
    let mut replayed = Vec::new();
    settle(&mut peer, &mut replayed);
    assert_eq!(replayed, history);
    assert_eq!(fs::metadata(active).unwrap().len(), length);
    drop(peer);
    let sealed = &files[0];
    let damaged_length = fs::metadata(sealed).unwrap().len() - 1;
    OpenOptions::new()
        .write(true)
        .open(sealed)
        .unwrap()
        .set_len(damaged_length)
        .unwrap();
    assert!(DurablePeer::open_with_tuning(config, tuning(false)).is_err());
    assert_eq!(fs::metadata(sealed).unwrap().len(), damaged_length);
}

#[test]
fn segment_targets_validate_before_any_storage_is_created() {
    let dir = tempfile::tempdir().unwrap();
    for bytes in [0, 1, 4095, 512 * 1024 * 1024 + 1, u64::MAX] {
        assert!(DurablePeer::open_with_tuning(
            options(dir.path(), "peer.wal"),
            PeerTuning {
                wal_segment_bytes: Some(bytes),
                ..Default::default()
            }
        )
        .is_err());
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[test]
fn segmented_journals_cross_the_legacy_capacity_and_recycle_with_bounded_cache() {
    let dir = tempfile::tempdir().unwrap();
    let config = options(dir.path(), "large.wal");
    let settings = PeerTuning {
        wal_segment_bytes: Some(4 * 1024 * 1024),
        wal_recycle_after_bytes: Some(513 * 1024 * 1024),
        max_log_cache_bytes: Some(2 * 1024 * 1024),
        ..Default::default()
    };
    let mut peer = DurablePeer::open_with_tuning(config.clone(), settings).unwrap();
    peer.campaign().unwrap();
    peer.process_ready(|_, data| {
        assert!(data.is_empty());
        Ok(())
    })
    .unwrap();
    let mut count = 0u64;
    for number in 0..520u64 {
        let mut payload = vec![(number % 251) as u8; 1024 * 1024];
        payload[..8].copy_from_slice(&number.to_be_bytes());
        peer.propose(payload).unwrap();
        peer.process_ready(|_, bytes| {
            if !bytes.is_empty() {
                assert_eq!(u64::from_be_bytes(bytes[..8].try_into().unwrap()), count);
                assert!(bytes[8..].iter().all(|byte| *byte == (count % 251) as u8));
                count += 1;
            }
            Ok(())
        })
        .unwrap();
    }
    assert_eq!(count, 520);
    assert!(peer.persisted_wal_bytes().unwrap() > 512 * 1024 * 1024);
    assert!(peer.persisted_wal_bytes().unwrap() > settings.wal_recycle_after_bytes.unwrap());
    assert!(data_files(&config.wal_path).len() > 128);
    drop(peer);
    let mut peer = DurablePeer::open_with_tuning(
        config.clone(),
        PeerTuning {
            wal_segment_bytes: None,
            ..settings
        },
    )
    .unwrap();
    let mut recovered = 0u64;
    for _ in 0..1024 {
        peer.process_ready(|_, bytes| {
            if !bytes.is_empty() {
                assert_eq!(
                    u64::from_be_bytes(bytes[..8].try_into().unwrap()),
                    recovered
                );
                assert!(bytes[8..]
                    .iter()
                    .all(|byte| *byte == (recovered % 251) as u8));
                recovered += 1;
            }
            Ok(())
        })
        .unwrap();
        if !peer.has_ready() {
            break;
        }
    }
    assert_eq!(recovered, 520);
    assert!(peer.persisted_wal_bytes().unwrap() > 512 * 1024 * 1024);
    assert!(peer.persisted_wal_bytes().unwrap() > settings.wal_recycle_after_bytes.unwrap());
    let floor = peer.applied_index() - 8;
    save(&dir.path().join("application.count"), &512u64.to_be_bytes());
    peer.set_flushed_index(floor).unwrap();
    peer.process_ready(|_, _| panic!("no application is pending"))
        .unwrap();
    assert!(peer.persisted_wal_bytes().unwrap() < 10 * 1024 * 1024);
    peer.capture_log_reader().unwrap().verify().unwrap();
    drop(peer);
    let mut peer = DurablePeer::open_with_tuning(
        config,
        PeerTuning {
            max_log_cache_bytes: Some(2 * 1024 * 1024),
            ..Default::default()
        },
    )
    .unwrap();
    let mut count = u64::from_be_bytes(
        fs::read(dir.path().join("application.count"))
            .unwrap()
            .try_into()
            .unwrap(),
    );
    for _ in 0..32 {
        peer.process_ready(|_, bytes| {
            if !bytes.is_empty() {
                assert_eq!(u64::from_be_bytes(bytes[..8].try_into().unwrap()), count);
                assert!(bytes[8..].iter().all(|byte| *byte == (count % 251) as u8));
                count += 1;
            }
            Ok(())
        })
        .unwrap();
        if !peer.has_ready() {
            break;
        }
    }
    assert_eq!(count, 520);
}

#[test]
fn an_existing_manifest_with_empty_data_is_not_reinitialized() {
    let dir = tempfile::tempdir().unwrap();
    let config = options(dir.path(), "peer.wal");
    let peer = DurablePeer::open_with_tuning(config.clone(), tuning(false)).unwrap();
    drop(peer);
    let files = data_files(&config.wal_path);
    assert_eq!(files.len(), 1);
    OpenOptions::new()
        .write(true)
        .open(&files[0])
        .unwrap()
        .set_len(0)
        .unwrap();
    let manifest = fs::read(&config.wal_path).unwrap();
    assert!(DurablePeer::open(config.clone()).is_err());
    assert_eq!(fs::metadata(&files[0]).unwrap().len(), 0);
    assert_eq!(fs::read(config.wal_path).unwrap(), manifest);
}
