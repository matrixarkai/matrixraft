// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;

/// Storage intent for one open attempt. All peer constructors honor this mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum PeerOpenMode {
    /// Reopen existing storage or create a new group at index zero.
    #[default]
    OpenOrCreate,
    /// Create fresh storage only. The host must already hold durable application
    /// state through `applied_index`; a nonzero base is not a transferable image.
    CreateNew { applied_index: u64 },
    /// Require existing storage, retaining normal checkpoint and flush recovery.
    OpenExisting,
    /// Require a real retained checkpoint, durably discard the old application
    /// flush floor, then restore the image and replay its complete retained tail.
    RecoverFromCheckpoint,
}

impl PeerOpenMode {
    pub(super) fn validate(self) -> Result<(), RaftError> {
        if matches!(self, Self::CreateNew { applied_index } if applied_index >= u64::MAX - 1) {
            return Err(invalid(
                "initial application index exceeds supported bounds",
            ));
        }
        Ok(())
    }

    pub(super) fn check_path(self, path: &Path) -> Result<(), RaftError> {
        if self == Self::OpenOrCreate {
            return Ok(());
        }
        let exists = path.try_exists().map_err(storage_error)?;
        match self {
            Self::CreateNew { .. } if exists => Err(storage_error("peer storage already exists")),
            Self::OpenExisting | Self::RecoverFromCheckpoint if !exists => {
                Err(storage_error("peer storage does not exist"))
            }
            _ => Ok(()),
        }
    }

    pub(super) fn check_checkpoint(self, store: &PeerStorage) -> Result<(), RaftError> {
        if self == Self::RecoverFromCheckpoint
            && store
                .checkpoint
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|snapshot| is_deferred_snapshot(&snapshot.data))
        {
            return Err(storage_error(
                "application recovery requires a retained checkpoint",
            ));
        }
        Ok(())
    }

    pub(super) fn initial_record(
        self,
        options: &PeerOptions,
        store: &PeerStorage,
    ) -> Result<WalBatch, RaftError> {
        let mut record = batch(options, None, &[]);
        record.witness_identity = witness_identity::bytes(&store.witness_identity).to_vec();
        if let Self::CreateNew { applied_index } = self {
            if applied_index != 0 {
                let conf = store.initial_state().map_err(storage_error)?.conf_state;
                let policy = membership_roles::decode(
                    &[],
                    &conf,
                    &store.permitted,
                    &store.witness_identity,
                )?;
                let snapshot = Snapshot {
                    data: DEFERRED_SNAPSHOT.to_vec(),
                    metadata: Some(SnapshotMetadata {
                        index: applied_index,
                        term: 1,
                        conf_state: Some(conf),
                    }),
                };
                validate_snapshot_for(&snapshot, &options.voters, &store.permitted)?;
                record.version = 2;
                record.snapshot = snapshot.encode_to_vec().into();
                record.hard_state = HardState {
                    term: 1,
                    vote: 0,
                    commit: applied_index,
                }
                .encode_to_vec();
                record.promotion_policy =
                    membership_roles::encode(&policy.promotions, policy.roles.as_deref());
            }
        }
        Ok(record)
    }
}

impl Journal {
    pub(super) fn reset_application_floor(
        &mut self,
        options: &PeerOptions,
        store: &PeerStorage,
    ) -> Result<(), RaftError> {
        if self.flushed_index == 0 {
            return Ok(());
        }
        let snapshot =
            store.checkpoint.lock().unwrap().clone().ok_or_else(|| {
                storage_error("application recovery requires a retained checkpoint")
            })?;
        let index = snapshot.get_metadata().index;
        let hs = store.initial_state().map_err(storage_error)?.hard_state;
        if !store.permitted.is_empty() {
            if flushed_membership::covering_checkpoint(&self.flushed_membership)? > index {
                return Err(storage_error(
                    "flushed membership requires its covering checkpoint",
                ));
            }
            if self.flushed_index > index {
                if self.flushed_index > hs.commit {
                    return Err(storage_error(
                        "flushed configuration exceeds durable commitment",
                    ));
                }
                flushed_membership::decode_with_roles(
                    &self.flushed_membership,
                    self.flushed_index,
                    &store.permitted,
                    &store.witness_identity,
                )?;
            }
        }
        let last = store.last_index().map_err(storage_error)?;
        let suffix = if index >= last {
            Vec::new()
        } else {
            store
                .entries(
                    index + 1,
                    last + 1,
                    None,
                    raft_core::GetEntriesContext::empty(false),
                )
                .map_err(storage_error)?
        };
        store.cache.check()?;
        if index > last
            || suffix.len() as u64 != last - index
            || suffix.first().is_some_and(|entry| entry.index != index + 1)
            || suffix.last().is_some_and(|entry| entry.index != last)
        {
            return Err(storage_error(
                "application recovery requires the complete retained log",
            ));
        }
        let payload = store.payload.lock().unwrap().clone();
        let policy = store.checkpoint_promotions.lock().unwrap().clone();
        // Publish the reset before any host callback can replace durable application state.
        // A failed open exposes no peer and leaves recovery to the journal on disk.
        self.flushed_index = 0;
        self.flushed_membership.clear();
        self.rewrite(
            options,
            &snapshot,
            snapshot.encode_to_vec().into(),
            &hs,
            &suffix,
            payload.as_deref(),
            &policy,
        )?;
        *store.journal_reader.lock().unwrap() = self.file.reader_source();
        store.refresh_cache(options, self.length, true)
    }
}

impl DurablePeer {
    /// Stop immediately, canceling local admission and unsent transport work.
    /// Committed entries may remain unapplied. Drop this instance before reopening.
    /// Already returned packets and host-owned tasks cannot be recalled.
    pub fn stop(&mut self) {
        self.finish_campaign_receipts(PeerCampaignStatus::Stopped);
        self.finish_proposal_receipts(PeerProposalStatus::Stopped);
        self.cancel_local_requests();
        self.incoming_payload = None;
        self.incoming_promotions = None;
        if let Some(pipeline) = &self.apply_pipeline {
            pipeline.stop();
        }
        self.stopped = true;
    }

    /// Close admission and capture the current committed index for local draining.
    /// Continue Ready processing with the application's normal callbacks. No
    /// packets are returned and no new peer inputs are accepted during the drain.
    /// Repeated calls retain the original fence, including after successful stop.
    pub fn begin_shutdown(&mut self) -> Result<u64, RaftError> {
        self.storage_healthy()?;
        if self.application_repair_needs_input() {
            return Err(invalid(
                "restore the application checkpoint before graceful shutdown",
            ));
        }
        if let Some(fence) = self.drain_through {
            if self.stopped && !self.drain_complete() {
                return Err(invalid(
                    "shutdown was stopped before its committed fence applied",
                ));
            }
            return Ok(fence);
        }
        if self.stopped {
            return Err(invalid("peer is already stopped"));
        }
        let fence = self.commit_index();
        self.finish_campaign_receipts(PeerCampaignStatus::Stopped);
        self.cancel_local_requests();
        self.drain_through = Some(fence);
        self.service_proposal_receipts();
        self.finish_drain();
        Ok(fence)
    }

    /// True only after a requested shutdown has applied its committed fence.
    /// Application or storage failures, and an immediate stop before the fence,
    /// remain errors rather than successful graceful completion.
    pub fn poll_shutdown(&mut self) -> Result<bool, RaftError> {
        self.storage_healthy()?;
        if self.drain_through.is_none() {
            return Err(invalid("graceful shutdown has not been requested"));
        }
        if self.application_repair_needs_input() {
            return Err(invalid(
                "application checkpoint required; shutdown cannot drain",
            ));
        }
        if self.stopped && !self.drain_complete() {
            return Err(invalid(
                "shutdown was stopped before its committed fence applied",
            ));
        }
        self.finish_drain();
        Ok(self.stopped)
    }

    pub(super) fn drain_complete(&self) -> bool {
        self.drain_through
            .is_some_and(|fence| self.pending_restore.is_none() && self.applied_index() >= fence)
    }
    pub(super) fn finish_drain(&mut self) {
        if !self.stopped && self.drain_complete() {
            self.stop();
        }
    }
    fn cancel_local_requests(&mut self) {
        self.raw.raft.become_follower(self.term(), 0);
        self.align_replica_contacts();
        self.transfer_clock = None;
        self.append_reorder.clear();
        self.pending_reads.clear();
        self.deferred_reads.clear();
        self.raw.raft.read_only.pending_read_index.clear();
        self.raw.raft.read_only.read_index_queue.clear();
        self.raw.raft.read_states.clear();
        self.raw.raft.msgs.clear();
        *self.store.async_reads.lock().unwrap() = None;
        self.snapshot_flights.clear();
        self.stream.cancel_transfers();
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::PROCESS_FIXTURE;
    use super::*;
    use std::cell::RefCell;

    fn options(path: &Path) -> PeerOptions {
        PeerOptions {
            group_id: 47,
            node_id: 1,
            voters: vec![1],
            wal_path: path.to_path_buf(),
        }
    }

    fn open(path: &Path, mode: PeerOpenMode, flavor: u8) -> Result<DurablePeer, RaftError> {
        let tuning = PeerTuning {
            open_mode: mode,
            max_log_cache_bytes: Some(256),
            max_apply_bytes: Some(64),
            compact_commit_watermarks: flavor == 3,
            short_commit_watermarks: flavor == 3,
            compact_command_records: flavor == 3,
            wal_zero_fill_bytes: (flavor == 4).then_some(4096),
            ..Default::default()
        };
        match flavor {
            1 => DurablePeer::open_with_membership_and_tuning(options(path), vec![1, 2, 3], tuning),
            2 => DurablePeer::open_with_roles_and_tuning(
                options(path),
                vec![1, 2, 3],
                PeerRoles {
                    local: PeerRole::Data,
                    bootstrap_witnesses: Vec::new(),
                },
                tuning,
            ),
            _ => DurablePeer::open_with_tuning(options(path), tuning),
        }
    }

    fn settle(peer: &mut DurablePeer, values: &RefCell<Vec<u64>>) {
        for _ in 0..256 {
            peer.process_ready(|_, data| {
                if !data.is_empty() {
                    values
                        .borrow_mut()
                        .push(u64::from_be_bytes(data.try_into().unwrap()));
                }
                Ok(())
            })
            .unwrap();
            if !peer.has_ready() {
                return;
            }
        }
        panic!("peer application did not settle");
    }

    #[test]
    fn explicit_open_intents_reject_missing_or_existing_storage_without_replacing_it() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("peer.wal");
        for mode in [
            PeerOpenMode::OpenExisting,
            PeerOpenMode::RecoverFromCheckpoint,
        ] {
            assert!(open(&path, mode, 0).is_err());
            assert!(!path.exists());
            assert!(!path.with_extension("runtime.lock").exists());
        }
        for applied_index in [u64::MAX - 1, u64::MAX] {
            assert!(open(&path, PeerOpenMode::CreateNew { applied_index }, 0).is_err());
            assert!(!path.exists());
            assert!(!path.with_extension("runtime.lock").exists());
        }
        let peer = open(&path, PeerOpenMode::CreateNew { applied_index: 0 }, 0).unwrap();
        let before = std::fs::read(&path).unwrap();
        assert!(open(&path, PeerOpenMode::CreateNew { applied_index: 23 }, 0).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        drop(peer);
        assert!(open(&path, PeerOpenMode::CreateNew { applied_index: 0 }, 0).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), before);
        open(&path, PeerOpenMode::OpenExisting, 0).unwrap();
    }

    #[test]
    fn zero_index_creation_retains_the_default_journal_bytes() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for flavor in 0..5 {
            let directory = tempfile::tempdir().unwrap();
            let first = directory.path().join("first.wal");
            let second = directory.path().join("second.wal");
            let a = open(&first, PeerOpenMode::OpenOrCreate, flavor).unwrap();
            let b = open(
                &second,
                PeerOpenMode::CreateNew { applied_index: 0 },
                flavor,
            )
            .unwrap();
            assert_eq!(
                std::fs::read(&first).unwrap(),
                std::fs::read(&second).unwrap()
            );
            assert_eq!(a.applied_index(), b.applied_index());
        }
    }

    #[test]
    fn nonzero_creation_persists_one_bootstrap_floor_and_recovers_the_later_log() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for flavor in 0..5 {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("peer.wal");
            let mut peer = open(
                &path,
                PeerOpenMode::CreateNew { applied_index: 256 },
                flavor,
            )
            .unwrap();
            assert_eq!(peer.applied_index(), 256);
            assert_eq!(peer.commit_index(), 256);
            assert_eq!(peer.store.first_index().unwrap(), 257);
            assert_eq!(peer.persisted_wal_records().unwrap(), 1);
            assert_eq!(peer.persisted_wal_barriers().unwrap(), 1);
            peer.capture_log_reader().unwrap().verify().unwrap();
            let values = RefCell::new(Vec::new());
            peer.campaign().unwrap();
            settle(&mut peer, &values);
            let id = peer.propose(19u64.to_be_bytes().to_vec()).unwrap();
            assert_eq!(id.index, 258);
            settle(&mut peer, &values);
            assert_eq!(values.borrow().as_slice(), [19]);
            drop(peer);
            assert!(open(&path, PeerOpenMode::RecoverFromCheckpoint, flavor).is_err());
            let mut peer = open(&path, PeerOpenMode::OpenExisting, flavor).unwrap();
            assert_eq!(peer.applied_index(), 256);
            values.borrow_mut().clear();
            settle(&mut peer, &values);
            peer.campaign().unwrap();
            settle(&mut peer, &values);
            assert_eq!(values.borrow().as_slice(), [19]);
        }
    }

    #[test]
    fn interrupted_bootstrap_records_never_reopen_as_zero_index_groups() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("source.wal");
        drop(open(&path, PeerOpenMode::CreateNew { applied_index: 256 }, 2).unwrap());
        let bytes = std::fs::read(&path).unwrap();
        for end in 0..bytes.len() {
            let copy = tempfile::tempdir().unwrap();
            let path = copy.path().join("peer.wal");
            std::fs::write(&path, &bytes[..end]).unwrap();
            assert!(
                open(&path, PeerOpenMode::OpenExisting, 2).is_err(),
                "prefix {end}"
            );
        }
    }

    #[test]
    fn concurrent_creators_publish_only_one_initial_floor() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("peer.wal");
        let gate = Arc::new(std::sync::Barrier::new(2));
        let workers: Vec<_> = [31, 47]
            .into_iter()
            .map(|applied_index| {
                let path = path.clone();
                let gate = gate.clone();
                std::thread::spawn(move || {
                    gate.wait();
                    let result = open(&path, PeerOpenMode::CreateNew { applied_index }, 0);
                    gate.wait();
                    result.is_ok()
                })
            })
            .collect();
        assert_eq!(
            workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .filter(|success| *success)
                .count(),
            1
        );
        let peer = open(&path, PeerOpenMode::OpenExisting, 0).unwrap();
        assert!([31, 47].contains(&peer.applied_index()));
    }

    #[test]
    fn required_checkpoint_rejection_does_not_repair_a_tail_or_accept_a_marker() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for applied_index in [0, 256] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("peer.wal");
            drop(open(&path, PeerOpenMode::CreateNew { applied_index }, 0).unwrap());
            OpenOptions::new()
                .append(true)
                .open(&path)
                .unwrap()
                .write_all(&MAGIC[..2])
                .unwrap();
            let bytes = std::fs::read(&path).unwrap();
            assert!(open(&path, PeerOpenMode::RecoverFromCheckpoint, 0).is_err());
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
        }
    }

    #[test]
    fn a_higher_bootstrap_floor_waits_for_a_real_image_before_remote_quorum_commitment() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let mut peers = BTreeMap::new();
        let values: BTreeMap<_, _> = (1..=3)
            .map(|id| (id, RefCell::new(Vec::<u64>::new())))
            .collect();
        for id in 1..=3 {
            peers.insert(
                id,
                DurablePeer::open_with_tuning(
                    PeerOptions {
                        group_id: 53,
                        node_id: id,
                        voters: vec![1, 2, 3],
                        wal_path: directory.path().join(format!("peer-{id}.wal")),
                    },
                    PeerTuning {
                        open_mode: PeerOpenMode::CreateNew {
                            applied_index: if id == 1 { 256 } else { 0 },
                        },
                        ..Default::default()
                    },
                )
                .unwrap(),
            );
        }
        let pump = |peers: &mut BTreeMap<u64, DurablePeer>| {
            for _ in 0..256 {
                let mut packets = Vec::new();
                for (&id, peer) in peers.iter_mut() {
                    packets.extend(
                        peer.process_ready_with_snapshot(
                            |_, data| {
                                if !data.is_empty() {
                                    values[&id]
                                        .borrow_mut()
                                        .push(u64::from_be_bytes(data.try_into().unwrap()));
                                }
                                Ok(())
                            },
                            |_, data| {
                                assert_eq!(data, b"application-base-256");
                                values[&id].borrow_mut().clear();
                                Ok(())
                            },
                        )
                        .unwrap(),
                    );
                }
                if packets.is_empty() {
                    return;
                }
                for packet in packets {
                    peers
                        .get_mut(&packet.to)
                        .unwrap()
                        .step(&packet.bytes)
                        .unwrap();
                }
            }
            panic!("bootstrap image transport did not settle");
        };
        peers.get_mut(&1).unwrap().campaign().unwrap();
        pump(&mut peers);
        assert!(peers[&1].is_leader());
        assert_eq!(peers[&1].commit_index(), 256);
        assert!(peers[&1].snapshot_wanted());
        assert!(peers[&2].commit_index() < 256);
        assert!(peers[&3].commit_index() < 256);
        peers
            .get_mut(&1)
            .unwrap()
            .checkpoint(b"application-base-256".to_vec())
            .unwrap();
        for _ in 0..20 {
            for peer in peers.values_mut() {
                peer.tick().unwrap();
            }
            pump(&mut peers);
            if peers.values().all(|peer| peer.applied_index() > 256) {
                break;
            }
        }
        assert!(peers.values().all(|peer| peer.applied_index() > 256));
        let position = peers
            .get_mut(&1)
            .unwrap()
            .propose(73u64.to_be_bytes().to_vec())
            .unwrap();
        pump(&mut peers);
        assert!(peers
            .values()
            .all(|peer| peer.applied_index() >= position.index));
        assert!(values
            .values()
            .all(|values| values.borrow().as_slice() == [73]));
    }

    #[test]
    fn checkpoint_recovery_durably_rebases_flush_floors_and_replays_membership_and_values() {
        let _fixture = PROCESS_FIXTURE.read().unwrap();
        for flavor in 0..5 {
            for format in 0..3 {
                let directory = tempfile::tempdir().unwrap();
                let path = directory.path().join("peer.wal");
                let mut peer =
                    open(&path, PeerOpenMode::CreateNew { applied_index: 0 }, flavor).unwrap();
                let values = RefCell::new(Vec::new());
                peer.campaign().unwrap();
                settle(&mut peer, &values);
                let proposal_options = PeerProposalOptions {
                    durable_command: flavor == 3,
                    ..Default::default()
                };
                for value in 1..=2u64 {
                    peer.propose_with_options(proposal_options, value.to_be_bytes().to_vec())
                        .unwrap();
                    settle(&mut peer, &values);
                }
                let mut image = vec![
                    0;
                    match format {
                        0 => 16,
                        1 => 5 * 1024 * 1024,
                        _ => 8192,
                    }
                ];
                image[..8].copy_from_slice(&1u64.to_be_bytes());
                image[8..16].copy_from_slice(&2u64.to_be_bytes());
                if format == 2 {
                    peer.checkpoint_from_reader(
                        &mut std::io::Cursor::new(&image),
                        image.len() as u64,
                    )
                    .unwrap();
                } else {
                    peer.checkpoint(image.clone()).unwrap();
                }
                if matches!(flavor, 1 | 2) {
                    peer.propose_membership(MembershipChange::AddLearner(2))
                        .unwrap();
                    settle(&mut peer, &values);
                }
                for value in 3..=12u64 {
                    peer.propose_with_options(proposal_options, value.to_be_bytes().to_vec())
                        .unwrap();
                    settle(&mut peer, &values);
                }
                let floor = peer.applied_index();
                let membership = peer.membership();
                peer.set_flushed_index(floor).unwrap();
                drop(peer);
                let peer = open(&path, PeerOpenMode::OpenExisting, flavor).unwrap();
                assert_eq!(peer.applied_index(), floor);
                assert_eq!(peer.membership(), membership);
                drop(peer);
                let peer = open(&path, PeerOpenMode::RecoverFromCheckpoint, flavor).unwrap();
                assert_eq!(peer.applied_index(), 0);
                assert_eq!(peer.flushed_index().unwrap(), 0);
                drop(peer);
                // No callback ran, but the reset must already survive an ordinary reopen.
                let mut peer = open(&path, PeerOpenMode::OpenExisting, flavor).unwrap();
                assert_eq!(peer.applied_index(), 0);
                assert_eq!(peer.flushed_index().unwrap(), 0);
                values.borrow_mut().clear();
                let mut restores = 0;
                for _ in 0..256 {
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
                            let mut restored = Vec::new();
                            reader.read_to_end(&mut restored).unwrap();
                            assert_eq!(restored, image);
                            *values.borrow_mut() = vec![1, 2];
                            restores += 1;
                            Ok(())
                        },
                    )
                    .unwrap();
                    if !peer.has_ready() {
                        break;
                    }
                }
                assert_eq!(restores, 1);
                assert_eq!(values.borrow().as_slice(), (1..=12u64).collect::<Vec<_>>());
                assert_eq!(peer.applied_index(), floor);
                assert_eq!(peer.membership(), membership);
                peer.capture_log_reader().unwrap().verify().unwrap();
            }
        }
    }
}
