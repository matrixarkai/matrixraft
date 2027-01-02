// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;

impl DurablePeer {
    pub(super) fn recycle_flushed_if_due(&mut self) -> Result<(), RaftError> {
        let Some(bytes) = self.wal_recycle_after_bytes else {
            return Ok(());
        };
        if self
            .journal
            .length
            .saturating_sub(self.journal.recycle_base)
            < bytes
            || self.recovering_membership
            || self.drain_through.is_some()
            || !self.application_settled()
            || self.has_ready()
            || !self.pending_reads.is_empty()
            || self.pending_restore.is_some()
        {
            return Ok(());
        }
        let index = self
            .replication_retention_index()?
            .min(self.journal.flushed_index);
        if index >= self.store.first_index().map_err(storage_error)? {
            // Reuse the atomic checkpoint replacement and durable membership floor.
            // The replacement sets a new byte baseline, so a large retained suffix
            // does not cause another rewrite until more WAL bytes arrive.
            self.trim_log_to_inner(index, true)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::PROCESS_FIXTURE;
    use super::*;

    fn options(path: PathBuf) -> PeerOptions {
        PeerOptions {
            group_id: 63,
            node_id: 1,
            voters: vec![1],
            wal_path: path,
        }
    }
    fn tuning(zero: bool) -> PeerTuning {
        PeerTuning {
            wal_recycle_after_bytes: Some(4096),
            wal_zero_fill_bytes: zero.then_some(4096),
            max_log_cache_bytes: Some(1),
            ..Default::default()
        }
    }
    fn settle(peer: &mut DurablePeer) {
        for _ in 0..32 {
            peer.process_ready(|_, _| Ok(())).unwrap();
            if !peer.has_ready() {
                return;
            }
        }
        panic!("local work did not settle");
    }
    fn leader(config: &PeerOptions, tuning: PeerTuning) -> DurablePeer {
        let mut peer = DurablePeer::open_with_tuning(config.clone(), tuning).unwrap();
        peer.campaign().unwrap();
        settle(&mut peer);
        peer
    }
    fn write(peer: &mut DurablePeer, count: usize) {
        for n in 0..count {
            peer.propose(vec![n as u8; 256]).unwrap();
            settle(peer);
        }
    }

    #[test]
    fn a_journal_near_capacity_refuses_writes_until_it_is_trimmed() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut peer = leader(&options(dir.path().join("peer.wal")), PeerTuning::default());
        assert_eq!(peer.journal_high_water, WAL_LIMIT - JOURNAL_HEADROOM);
        write(&mut peer, 20);
        peer.journal_high_water = peer.journal.length;
        assert!(matches!(
            peer.propose(vec![1; 256]),
            Err(RaftError::Busy(_))
        ));
        assert!(matches!(
            peer.propose_batch(vec![vec![1; 256]]),
            Err(RaftError::Busy(_))
        ));
        // Refusing left the peer healthy, and a trim makes room again.
        let floor = peer.applied_index();
        peer.set_flushed_index(floor).unwrap();
        settle(&mut peer);
        peer.trim_log_to(floor).unwrap();
        write(&mut peer, 1);
        assert_eq!(peer.applied_index(), floor + 1);
    }

    #[test]
    fn zero_recycle_threshold_is_refused_before_storage() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(PeerTuning::default().wal_recycle_after_bytes, None);
        let config = options(dir.path().join("zero.wal"));
        assert!(DurablePeer::open_with_tuning(
            config,
            PeerTuning {
                wal_recycle_after_bytes: Some(0),
                ..Default::default()
            }
        )
        .is_err());
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        for bytes in [
            1,
            WAL_LIMIT,
            WAL_LIMIT + 1,
            32 * 1024 * 1024 * 1024 * 1024,
            u64::MAX,
        ] {
            let config = options(dir.path().join(format!("valid-{bytes}.wal")));
            DurablePeer::open_with_tuning(
                config,
                PeerTuning {
                    wal_recycle_after_bytes: Some(bytes),
                    ..Default::default()
                },
            )
            .unwrap();
        }
    }

    #[test]
    fn large_recycle_budgets_do_not_wrap_or_trim_early() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        for bytes in [WAL_LIMIT + 1, u64::MAX] {
            let config = options(dir.path().join(format!("large-{bytes}.wal")));
            let settings = PeerTuning {
                wal_recycle_after_bytes: Some(bytes),
                wal_segment_bytes: Some(4096),
                ..Default::default()
            };
            let mut peer = leader(&config, settings);
            write(&mut peer, 20);
            let floor = peer.applied_index();
            peer.set_flushed_index(floor).unwrap();
            settle(&mut peer);
            assert_eq!(peer.store.first_index().unwrap(), 1);
            drop(peer);
            let mut peer = DurablePeer::open_with_tuning(config, settings).unwrap();
            assert_eq!(peer.applied_index(), floor);
            for _ in 0..4 {
                peer.tick().unwrap();
                settle(&mut peer);
            }
            assert_eq!(peer.store.first_index().unwrap(), 1);
        }
    }

    #[test]
    fn disabled_recycling_and_unflushed_application_keep_the_log() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        for limit in [None, Some(1)] {
            let config = options(dir.path().join(format!("{limit:?}.wal")));
            let mut peer = leader(
                &config,
                PeerTuning {
                    wal_recycle_after_bytes: limit,
                    ..Default::default()
                },
            );
            write(&mut peer, 20);
            for _ in 0..4 {
                peer.tick().unwrap();
                settle(&mut peer);
            }
            assert_eq!(peer.store.first_index().unwrap(), 1);
            if limit.is_none() {
                peer.set_flushed_index(peer.applied_index()).unwrap();
                settle(&mut peer);
                peer.tick().unwrap();
                assert_eq!(peer.store.first_index().unwrap(), 1);
            }
        }
    }

    #[test]
    fn exact_growth_threshold_runs_on_an_idle_ready_boundary() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut peer = leader(&options(dir.path().join("peer.wal")), tuning(false));
        write(&mut peer, 20);
        peer.set_flushed_index(peer.applied_index()).unwrap();
        let length = peer.journal.length;
        peer.wal_recycle_after_bytes = Some(length + 1);
        settle(&mut peer);
        assert_eq!(peer.store.first_index().unwrap(), 1);
        peer.wal_recycle_after_bytes = Some(length);
        settle(&mut peer);
        assert_eq!(peer.store.first_index().unwrap(), peer.applied_index() + 1);
        assert_eq!(peer.journal.recycle_base, peer.journal.length);
    }

    #[test]
    fn recycling_keeps_cold_suffix_readers_and_replays_only_above_the_flush() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        for zero in [false, true] {
            let config = options(dir.path().join(format!("{zero}.wal")));
            let mut peer = leader(&config, tuning(zero));
            write(&mut peer, 64);
            let applied = peer.applied_index();
            let floor = applied - 8;
            let mut old = peer.capture_log_reader().unwrap();
            let old_entries = old.entries(1, applied + 1, None).unwrap();
            let suffix = old.entries(floor + 1, applied + 1, None).unwrap();
            let before = peer.journal.length;
            peer.set_flushed_index(floor).unwrap();
            settle(&mut peer);
            assert_eq!(peer.store.first_index().unwrap(), floor + 1);
            assert!(peer.journal.length < before / 2);
            assert_eq!(old.entries(1, applied + 1, None).unwrap(), old_entries);
            old.verify().unwrap();
            let mut new = peer.capture_log_reader().unwrap();
            assert_eq!(new.entries(floor + 1, applied + 1, None).unwrap(), suffix);
            new.verify().unwrap();
            drop(peer);
            // The policy can change on reopen; it adds no new record format.
            let mut peer = DurablePeer::open_with_tuning(config, PeerTuning::default()).unwrap();
            assert_eq!(peer.flushed_index().unwrap(), floor);
            assert_eq!(peer.applied_index(), floor);
            let mut replay = Vec::new();
            peer.process_ready_with_snapshot(
                |id, data| {
                    if !data.is_empty() {
                        replay.push((id.index, data.to_vec()));
                    }
                    Ok(())
                },
                |_, _| panic!("a deferred marker must not restore application state"),
            )
            .unwrap();
            assert_eq!(
                replay,
                suffix
                    .iter()
                    .map(|entry| (entry.index, entry.data.clone()))
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn a_large_retained_suffix_does_not_rewrite_again_without_new_bytes() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut peer = leader(&options(dir.path().join("peer.wal")), tuning(false));
        write(&mut peer, 64);
        peer.set_flushed_index(3).unwrap();
        settle(&mut peer);
        assert_eq!(peer.store.first_index().unwrap(), 4);
        assert!(peer.journal.length > 4096);
        let barriers = peer.journal.barriers;
        let length = peer.journal.length;
        for _ in 0..4 {
            settle(&mut peer);
            assert_eq!(peer.journal.barriers, barriers);
            assert_eq!(peer.journal.length, length);
        }
        peer.set_flushed_index(peer.applied_index()).unwrap();
        settle(&mut peer);
        assert_eq!(peer.store.first_index().unwrap(), 4);
        write(&mut peer, 20);
        assert_eq!(peer.store.first_index().unwrap(), 66);
    }

    #[test]
    fn pending_quorum_reads_postpone_recycling_until_released() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut peer = leader(&options(dir.path().join("peer.wal")), tuning(false));
        write(&mut peer, 20);
        let read = peer.begin_read().unwrap();
        settle(&mut peer);
        peer.set_flushed_index(peer.applied_index()).unwrap();
        settle(&mut peer);
        assert_eq!(peer.store.first_index().unwrap(), 1);
        assert!(peer.poll_read(read).unwrap());
        settle(&mut peer);
        assert_eq!(peer.store.first_index().unwrap(), peer.applied_index() + 1);
    }

    #[test]
    fn publication_rechecks_busy_state_without_consuming_the_growth_budget() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut peer = leader(&options(dir.path().join("peer.wal")), PeerTuning::default());
        write(&mut peer, 20);
        let floor = peer.applied_index();
        peer.set_flushed_index(floor).unwrap();
        let read = peer.begin_read().unwrap();
        settle(&mut peer);
        let before = (
            peer.journal.length,
            peer.journal.recycle_base,
            peer.journal.barriers,
        );
        // Exercise publication's recheck independently of the outer eligibility gate.
        peer.trim_log_to_inner(floor, true).unwrap();
        assert_eq!(peer.store.first_index().unwrap(), 1);
        assert_eq!(
            (
                peer.journal.length,
                peer.journal.recycle_base,
                peer.journal.barriers
            ),
            before
        );
        assert!(!peer.failed);
        assert!(peer.trim_log_to(floor).is_err());
        assert!(peer.poll_read(read).unwrap());
        peer.trim_log_to_inner(floor, true).unwrap();
        assert_eq!(peer.store.first_index().unwrap(), floor + 1);
    }

    #[test]
    fn silent_learners_hold_retention_until_the_configured_window_expires() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        for timeout in [None, Some(3)] {
            let config = options(dir.path().join(format!("{timeout:?}.wal")));
            let settings = PeerTuning {
                replica_inactivity_tick: timeout,
                ..tuning(false)
            };
            let mut peer =
                DurablePeer::open_with_membership_and_tuning(config.clone(), vec![1, 2], settings)
                    .unwrap();
            peer.campaign().unwrap();
            settle(&mut peer);
            peer.propose_membership(MembershipChange::AddLearner(2))
                .unwrap();
            settle(&mut peer);
            write(&mut peer, 20);
            let floor = peer.applied_index();
            peer.set_flushed_index(floor).unwrap();
            settle(&mut peer);
            assert_eq!(peer.store.first_index().unwrap(), 1);
            for _ in 0..2 {
                peer.tick().unwrap();
                settle(&mut peer);
                assert_eq!(peer.store.first_index().unwrap(), 1);
            }
            for _ in 0..2 {
                peer.tick().unwrap();
                settle(&mut peer);
            }
            assert_eq!(
                peer.store.first_index().unwrap(),
                if timeout.is_some() { floor + 1 } else { 1 }
            );
            drop(peer);
            let mut peer = DurablePeer::open_with_membership_and_tuning(
                config,
                vec![1, 2],
                PeerTuning::default(),
            )
            .unwrap();
            settle(&mut peer);
            assert!(peer.membership().learners.contains(&2));
            assert_eq!(peer.flushed_index().unwrap(), floor);
        }
    }

    #[test]
    fn real_checkpoints_reset_growth_but_trims_do_not_reset_capture_requests() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let mut peer = leader(
            &options(dir.path().join("peer.wal")),
            PeerTuning {
                checkpoint_after_bytes: Some(1),
                ..tuning(false)
            },
        );
        write(&mut peer, 20);
        let charged = peer.checkpoint_policy.total();
        assert!(peer.checkpoint_policy.due());
        peer.set_flushed_index(peer.applied_index()).unwrap();
        settle(&mut peer);
        assert!(peer.checkpoint_policy.due());
        assert_eq!(peer.checkpoint_policy.total(), charged);
        peer.checkpoint(vec![9; 8192]).unwrap();
        assert!(!peer.checkpoint_policy.due());
        assert_eq!(peer.journal.recycle_base, peer.journal.length);
        let baseline = peer.journal.recycle_base;
        write(&mut peer, 1);
        peer.set_flushed_index(peer.applied_index()).unwrap();
        settle(&mut peer);
        assert_eq!(peer.journal.recycle_base, baseline);
    }

    #[test]
    fn enabling_on_reopen_counts_retained_bytes_without_replaying_flushed_data() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        let config = options(dir.path().join("peer.wal"));
        let mut peer = leader(&config, PeerTuning::default());
        write(&mut peer, 20);
        let floor = peer.applied_index();
        peer.set_flushed_index(floor).unwrap();
        drop(peer);
        let mut peer = DurablePeer::open_with_tuning(config, tuning(false)).unwrap();
        let mut count = 0;
        peer.process_ready(|_, _| {
            count += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 0);
        assert_eq!(peer.store.first_index().unwrap(), floor + 1);
    }

    #[test]
    fn replacement_failure_fences_the_peer_in_both_entry_paths() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let dir = tempfile::tempdir().unwrap();
        for tick in [false, true] {
            let config = options(dir.path().join(format!("{tick}.wal")));
            let mut peer = leader(&config, tuning(false));
            write(&mut peer, 20);
            peer.set_flushed_index(peer.applied_index()).unwrap();
            std::fs::create_dir(config.wal_path.with_extension("checkpoint.tmp")).unwrap();
            let result = if tick {
                peer.tick().map(|_| Vec::new())
            } else {
                peer.process_ready(|_, _| panic!("no application is pending"))
            };
            assert!(result.is_err());
            assert!(peer.failed);
            assert!(peer.propose(vec![1]).is_err());
            assert!(peer.persisted_wal_bytes().is_err());
        }
    }
}
