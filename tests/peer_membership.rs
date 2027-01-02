// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(feature = "peer-runtime")]
use matrixraft::peer_runtime::{DurablePeer, MembershipChange, PeerOptions, PeerTuning};
use prost::Message as _;
use std::{
    cell::RefCell,
    collections::{BTreeMap, BTreeSet},
};

struct Cluster {
    root: tempfile::TempDir,
    bootstrap_voters: Vec<u64>,
    permitted: Vec<u64>,
    peers: BTreeMap<u64, DurablePeer>,
    values: BTreeMap<u64, RefCell<Vec<u64>>>,
    isolated: BTreeSet<u64>,
    cache_target: Option<u64>,
    checkpoint_sends: Option<usize>,
    hold_after: Option<u64>,
    hold_except: Option<u64>,
    hold_append_acks_from: Option<u64>,
    held_acks: Vec<matrixraft::peer_runtime::PeerPacket>,
    uncommitted_limit: u64,
    replica_timeout: Option<usize>,
    receipt_capacity: Option<usize>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct MembershipPacket {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(uint64, tag = "2")]
    group: u64,
    #[prost(bytes = "vec", tag = "3")]
    message: Vec<u8>,
}

#[test]
#[cfg(target_os = "linux")]
fn leases_wait_for_stable_membership_and_ignore_grants_from_the_old_set() {
    use std::time::Duration;

    let mut cluster = Cluster::new();
    let hold = Duration::from_secs(1);
    let requests = cluster
        .peers
        .get_mut(&1)
        .unwrap()
        .begin_read_lease(hold)
        .unwrap();
    let old_request = requests
        .into_iter()
        .find(|request| request.to == 3)
        .unwrap();
    let old_voter = cluster.peers.get_mut(&3).unwrap();
    old_voter.step_owned(old_request.bytes).unwrap();
    let old_reply = old_voter
        .process_ready(|_, _| Ok(()))
        .unwrap()
        .pop()
        .unwrap();
    let leader = cluster.peers.get_mut(&1).unwrap();
    leader.step(&old_reply.bytes).unwrap();
    assert!(leader.read_lease_position().unwrap().is_some());
    assert!(leader
        .propose_membership(MembershipChange::Remove(3))
        .is_err());
    assert!(leader
        .propose_membership_auto(MembershipChange::Remove(3))
        .is_err());

    std::thread::sleep(hold);
    assert!(cluster.peers[&1].read_lease_position().unwrap().is_none());
    cluster.change(1, MembershipChange::Remove(3));
    assert_eq!(
        cluster.peers[&1].membership().outgoing_voters,
        vec![1, 2, 3]
    );
    assert!(cluster
        .peers
        .get_mut(&1)
        .unwrap()
        .begin_read_lease(hold)
        .is_err());
    cluster.change(1, MembershipChange::LeaveJoint);
    assert_eq!(cluster.peers[&1].membership().voters, vec![1, 2]);

    let leader = cluster.peers.get_mut(&1).unwrap();
    let mut requests = leader.begin_read_lease(hold).unwrap();
    assert_eq!(requests.len(), 1);
    leader.step_owned(old_reply.bytes).unwrap();
    assert!(leader.read_lease_position().unwrap().is_none());
    let request = requests.pop().unwrap();
    assert_eq!(request.to, 2);
    cluster
        .peers
        .get_mut(&2)
        .unwrap()
        .step_owned(request.bytes)
        .unwrap();
    cluster.pump();
    assert!(cluster.peers[&1].read_lease_position().unwrap().is_some());
}

#[test]
fn flushed_automatic_joint_membership_finishes_after_all_peers_restart() {
    let mut c = Cluster::new();
    c.add_caught_up_learner();
    for value in 0..8 {
        c.write(1, value);
    }
    let floor = c.hold_automatic_joint();
    let joint = c.peers[&1].membership();
    assert!(joint.auto_leave);
    let durable: BTreeMap<_, _> = (1..=4)
        .map(|id| (id, c.values[&id].borrow().clone()))
        .collect();
    c.pump();
    for id in 1..=4 {
        let peer = c.peers.get_mut(&id).unwrap();
        peer.set_flushed_index(floor).unwrap();
        peer.trim_log_to(floor).unwrap();
    }
    c.peers.clear();
    c.hold_after = None;
    for id in 1..=4 {
        c.open(id);
        *c.values[&id].borrow_mut() = durable[&id].clone();
        assert_eq!(c.peers[&id].membership(), joint);
    }
    c.pump();
    c.peers.get_mut(&1).unwrap().campaign().unwrap();
    c.pump();
    for _ in 0..10 {
        if c.peers[&1].membership().outgoing_voters.is_empty() {
            break;
        }
        c.tick();
    }
    for id in 1..=4 {
        let state = c.peers[&id].membership();
        assert_eq!(state.voters, vec![1, 2, 3, 4]);
        assert!(state.outgoing_voters.is_empty());
        assert!(!state.auto_leave);
    }
    c.write(1, 99);
    assert!(c
        .values
        .values()
        .all(|values| values.borrow().as_slice() == [0, 1, 2, 3, 4, 5, 6, 7, 99]));
}

fn retention_cluster(timeout: usize) -> Cluster {
    let mut c = Cluster::new();
    c.replica_timeout = Some(timeout);
    c.peers.clear();
    for id in 1..=3 {
        c.open(id);
    }
    c.pump();
    c.peers.get_mut(&1).unwrap().campaign().unwrap();
    c.pump();
    c
}

fn receipt_cluster() -> Cluster {
    let mut c = Cluster::new();
    c.receipt_capacity = Some(4);
    c.peers.clear();
    for id in 1..=3 {
        c.open(id);
    }
    c.pump();
    c.peers.get_mut(&1).unwrap().campaign().unwrap();
    c.pump();
    c
}

#[test]
fn membership_receipts_wait_for_the_automatic_joint_exit() {
    use matrixraft::peer_runtime::PeerProposalStatus;
    let mut c = receipt_cluster();
    c.add_caught_up_learner();
    let receipt = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_auto_tracked(MembershipChange::Promote(4), None)
        .unwrap();
    let initial = receipt.position();
    c.hold_after = Some(initial.index);
    c.pump();
    assert_eq!(c.peers[&1].applied_index(), initial.index);
    assert!(c.peers[&1].membership().auto_leave);
    assert!(!c.peers[&1].membership().outgoing_voters.is_empty());
    assert_eq!(receipt.status(), PeerProposalStatus::Pending);
    c.hold_after = None;
    for _ in 0..10 {
        c.tick();
        if receipt.status() == PeerProposalStatus::Applied {
            break;
        }
    }
    assert_eq!(receipt.status(), PeerProposalStatus::Applied);
    assert_eq!(receipt.position(), initial);
    assert!(c.peers[&1].applied_index() > initial.index);
    assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3, 4]);
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    c.write(1, 99);
}

#[test]
fn membership_receipts_acknowledge_manual_phases_and_local_voter_removal() {
    use matrixraft::peer_runtime::PeerProposalStatus;
    let mut c = receipt_cluster();
    let initial = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_tracked(MembershipChange::Remove(1), None)
        .unwrap();
    c.pump();
    assert_eq!(initial.status(), PeerProposalStatus::Applied);
    assert_eq!(c.peers[&1].membership().voters, vec![2, 3]);
    assert_eq!(c.peers[&1].membership().outgoing_voters, vec![1, 2, 3]);
    assert!(c.peers[&1].is_leader());
    let exit = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_tracked(MembershipChange::LeaveJoint, None)
        .unwrap();
    c.pump();
    assert!(!c.peers[&1].is_leader());
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    assert_eq!(
        c.peers.get_mut(&1).unwrap().poll_proposal(&exit).unwrap(),
        PeerProposalStatus::Applied
    );
    c.peers.get_mut(&2).unwrap().force_campaign().unwrap();
    c.pump();
    assert!(c.peers[&2].is_leader());
    c.write(2, 99);
    assert_eq!(exit.status(), PeerProposalStatus::Applied);
}

#[test]
fn membership_receipts_do_not_complete_an_uncommitted_automatic_exit_during_shutdown() {
    use matrixraft::peer_runtime::PeerProposalStatus;
    let mut c = receipt_cluster();
    c.add_caught_up_learner();
    let receipt = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_auto_tracked(MembershipChange::Promote(4), None)
        .unwrap();
    c.hold_after = Some(receipt.position().index);
    c.pump();
    assert_eq!(receipt.status(), PeerProposalStatus::Pending);
    let fence = c.peers.get_mut(&1).unwrap().begin_shutdown().unwrap();
    assert_eq!(fence, receipt.position().index);
    assert!(c.peers.get_mut(&1).unwrap().poll_shutdown().unwrap());
    assert_eq!(receipt.status(), PeerProposalStatus::Stopped);
    c.peers.remove(&1);
    c.hold_after = None;
    c.peers.get_mut(&2).unwrap().force_campaign().unwrap();
    c.pump();
    for _ in 0..6 {
        if c.peers[&2].membership().outgoing_voters.is_empty() {
            break;
        }
        c.tick();
    }
    assert!(c.peers[&2].membership().outgoing_voters.is_empty());
    c.write(2, 99);
    assert_eq!(receipt.status(), PeerProposalStatus::Stopped);
}

#[test]
fn membership_receipts_do_not_resurrect_after_losing_an_unfinished_joint_transition() {
    use matrixraft::peer_runtime::PeerProposalStatus;
    let mut c = receipt_cluster();
    c.add_caught_up_learner();
    let receipt = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_auto_tracked(MembershipChange::Promote(4), None)
        .unwrap();
    c.hold_after = Some(receipt.position().index);
    c.pump();
    assert_eq!(receipt.status(), PeerProposalStatus::Pending);
    c.isolated.insert(1);
    c.hold_after = None;
    c.peers.get_mut(&2).unwrap().force_campaign().unwrap();
    c.pump();
    assert!(c.peers[&2].is_leader());
    for _ in 0..6 {
        if c.peers[&2].membership().outgoing_voters.is_empty() {
            break;
        }
        c.tick();
    }
    assert!(c.peers[&2].membership().outgoing_voters.is_empty());
    c.isolated.remove(&1);
    for _ in 0..6 {
        c.tick();
        if c.peers[&1].membership().outgoing_voters.is_empty() {
            break;
        }
    }
    assert_eq!(receipt.status(), PeerProposalStatus::LeadershipLost);
    assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3, 4]);
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    c.write(2, 99);
    assert_eq!(receipt.status(), PeerProposalStatus::LeadershipLost);
}

#[test]
fn replica_retention_waits_for_silent_voters_then_reclaims_and_restores_them() {
    let mut c = retention_cluster(5);
    let baseline = c.peers[&1].replication_retention_index().unwrap();
    c.isolated.insert(3);
    for value in 0..24 {
        c.write(1, value);
    }
    let applied = c.peers[&1].applied_index();
    c.peers
        .get_mut(&1)
        .unwrap()
        .set_flushed_index(applied)
        .unwrap();
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), baseline);
    assert_eq!(
        c.peers.get_mut(&1).unwrap().trim_flushed_log().unwrap(),
        baseline
    );
    let before = c.peers[&1].persisted_wal_bytes().unwrap();
    for _ in 0..4 {
        c.tick();
    }
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), baseline);
    c.tick();
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), applied);
    assert_eq!(
        c.peers.get_mut(&1).unwrap().trim_flushed_log().unwrap(),
        applied
    );
    assert!(c.peers[&1].persisted_wal_bytes().unwrap() < before);
    c.isolated.remove(&3);
    for _ in 0..6 {
        c.tick();
        if c.peers[&1].snapshot_wanted() {
            break;
        }
    }
    assert!(c.peers[&1].snapshot_wanted());
    c.checkpoint(1);
    for _ in 0..10 {
        c.tick();
        if c.values[&3].borrow().len() == 24 {
            break;
        }
    }
    assert_eq!(*c.values[&3].borrow(), (0..24).collect::<Vec<_>>());
    c.write(1, 99);
}

#[test]
fn replica_retention_keeps_responding_learners_until_real_data_acknowledgment() {
    let mut c = retention_cluster(5);
    c.add_caught_up_learner();
    let baseline = c.peers[&1].replication_retention_index().unwrap();
    c.hold_append_acks_from = Some(4);
    for value in 0..16 {
        c.write(1, value);
    }
    let applied = c.peers[&1].applied_index();
    for _ in 0..20 {
        c.tick();
    }
    assert!(c.peers[&1].is_leader());
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), baseline);
    c.peers
        .get_mut(&1)
        .unwrap()
        .set_flushed_index(applied)
        .unwrap();
    assert_eq!(
        c.peers.get_mut(&1).unwrap().trim_flushed_log().unwrap(),
        baseline
    );
    assert!(!c.held_acks.is_empty());
    c.hold_append_acks_from = None;
    for packet in std::mem::take(&mut c.held_acks) {
        c.peers
            .get_mut(&packet.to)
            .unwrap()
            .step(&packet.bytes)
            .unwrap();
    }
    c.pump();
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), applied);
    assert_eq!(
        c.peers.get_mut(&1).unwrap().trim_flushed_log().unwrap(),
        applied
    );
}

#[test]
fn replica_retention_window_selects_handoff_targets_independently_of_quorum_ticks() {
    let mut c = retention_cluster(20);
    for _ in 0..9 {
        c.tick();
    }
    c.peers.get_mut(&1).unwrap().tick().unwrap();
    assert_eq!(c.peers[&1].closest_follower(), Some(2));
    c.pump();
    c.hold_after = Some(c.peers[&1].applied_index());
    c.hold_except = Some(2);
    for value in 0..8 {
        c.write(1, value);
    }
    assert_eq!(c.peers[&1].closest_follower(), Some(2));
    c.isolated.insert(2);
    for _ in 0..20 {
        c.tick();
    }
    assert!(c.peers[&1].is_leader());
    assert_eq!(c.peers[&1].closest_follower(), Some(3));
    assert_eq!(
        c.peers
            .get_mut(&1)
            .unwrap()
            .transfer_leadership_to_closest()
            .unwrap(),
        3
    );
    c.hold_after = None;
    c.pump();
    for _ in 0..8 {
        if c.peers[&3].is_leader() {
            break;
        }
        c.tick();
    }
    assert!(c.peers[&3].is_leader());
    assert_eq!(c.peers[&3].closest_follower(), Some(1));
    c.write(3, 99);
}

#[test]
fn replica_retention_rejects_stale_epoch_responses_and_malformed_refreshes() {
    let mut c = retention_cluster(5);
    c.peers.get_mut(&1).unwrap().tick().unwrap();
    c.peers.get_mut(&1).unwrap().tick().unwrap();
    for packet in c
        .peers
        .get_mut(&1)
        .unwrap()
        .process_ready(|_, _| Ok(()))
        .unwrap()
    {
        if packet.to == 2 {
            c.peers.get_mut(&2).unwrap().step(&packet.bytes).unwrap();
        }
    }
    let old = c
        .peers
        .get_mut(&2)
        .unwrap()
        .process_ready(|_, _| Ok(()))
        .unwrap()
        .into_iter()
        .find(|packet| {
            let envelope = MembershipPacket::decode(packet.bytes.as_slice()).unwrap();
            raft_core::eraftpb::Message::decode(envelope.message.as_slice())
                .unwrap()
                .get_msg_type()
                == raft_core::eraftpb::MessageType::MsgHeartbeatResponse
        })
        .expect("capture an actual old-epoch heartbeat response");
    c.peers.get_mut(&2).unwrap().force_campaign().unwrap();
    c.pump();
    assert!(c.peers[&2].is_leader());
    c.isolated.insert(2);
    c.peers.get_mut(&1).unwrap().force_campaign().unwrap();
    c.pump();
    assert!(c.peers[&1].is_leader());
    for _ in 0..5 {
        c.tick();
    }
    let applied = c.peers[&1].applied_index();
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), applied);
    c.peers.get_mut(&1).unwrap().step(&old.bytes).unwrap();
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), applied);
    assert_eq!(c.peers[&1].closest_follower(), Some(3));
    let mut malformed = old.bytes;
    malformed.push(0);
    assert!(c.peers.get_mut(&1).unwrap().step(&malformed).is_err());
    assert_eq!(c.peers[&1].replication_retention_index().unwrap(), applied);
}

#[test]
fn flushed_joint_membership_trims_and_recovers_later_changes_with_real_votes() {
    for cache in [None, Some(512)] {
        let mut c = Cluster::new();
        c.cache_target = cache;
        c.peers.clear();
        for id in 1..=3 {
            c.open(id);
        }
        c.pump();
        c.peers.get_mut(&1).unwrap().campaign().unwrap();
        c.pump();
        c.add_caught_up_learner();
        for value in 0..24 {
            c.write(1, value);
        }
        c.change(1, MembershipChange::Promote(4));
        let floor = c.peers[&1].applied_index();
        let joint = c.peers[&1].membership();
        assert!(!joint.outgoing_voters.is_empty());
        let durable: BTreeMap<_, _> = [1, 2, 4]
            .into_iter()
            .map(|id| (id, c.values[&id].borrow().clone()))
            .collect();
        for id in [1, 2, 4] {
            c.peers
                .get_mut(&id)
                .unwrap()
                .set_flushed_index(floor)
                .unwrap();
        }
        c.change(1, MembershipChange::LeaveJoint);
        c.change(1, MembershipChange::Remove(3));
        c.change(1, MembershipChange::LeaveJoint);
        c.write(1, 99);
        let final_state = c.peers[&1].membership();
        for id in [1, 2, 4] {
            let peer = c.peers.get_mut(&id).unwrap();
            peer.trim_log_to(floor).unwrap();
            assert_eq!(peer.membership(), final_state);
        }
        c.peers.clear();
        for id in [1, 2, 4] {
            c.open(id);
            *c.values[&id].borrow_mut() = durable[&id].clone();
            assert_eq!(c.peers[&id].membership(), joint);
        }
        c.pump();
        for id in [1, 2, 4] {
            assert_eq!(c.peers[&id].membership(), final_state);
            assert_eq!(
                *c.values[&id].borrow(),
                (0..24).chain([99]).collect::<Vec<_>>()
            );
        }
        c.peers.get_mut(&2).unwrap().campaign().unwrap();
        c.pump();
        assert!(c.peers[&2].is_leader());
        c.write(2, 100);
        assert!([1, 2, 4]
            .into_iter()
            .all(|id| c.values[&id].borrow().contains(&100)));
    }
}

#[test]
fn a_flushed_membership_floor_beyond_the_trim_restores_automatic_learner_catchup() {
    let mut c = Cluster::new();
    c.isolated.insert(4);
    for value in 0..8 {
        c.write(1, value);
    }
    c.change(1, MembershipChange::AddLearnerAuto(4));
    let trim = c.peers[&1].applied_index();
    c.change(1, MembershipChange::AddLearner(5));
    c.write(1, 8);
    let floor = c.peers[&1].applied_index();
    let durable = c.values[&1].borrow().clone();
    let floor_state = c.peers[&1].membership();
    c.peers
        .get_mut(&1)
        .unwrap()
        .set_flushed_index(floor)
        .unwrap();
    c.change(1, MembershipChange::Remove(5));
    if !c.peers[&1].membership().outgoing_voters.is_empty() {
        c.change(1, MembershipChange::LeaveJoint);
    }
    c.write(1, 9);
    c.peers.get_mut(&1).unwrap().trim_log_to(trim).unwrap();
    c.peers.remove(&1);
    c.open(1);
    *c.values[&1].borrow_mut() = durable;
    assert_eq!(c.peers[&1].membership(), floor_state);
    c.pump();
    assert_eq!(*c.values[&1].borrow(), (0..10).collect::<Vec<_>>());
    assert_eq!(c.peers[&1].membership().learners, vec![4]);
    assert_eq!(c.peers[&1].membership().automatic_learners, vec![4]);
    c.peers.get_mut(&1).unwrap().force_campaign().unwrap();
    c.pump();
    c.open(4);
    c.isolated.remove(&4);
    c.pump();
    for _ in 0..4 {
        c.tick();
    }
    assert!(c.peers[&1].snapshot_wanted());
    c.checkpoint(1);
    for _ in 0..20 {
        c.tick();
        if c.peers[&1].membership().voters.contains(&4)
            && c.peers[&1].membership().outgoing_voters.is_empty()
        {
            break;
        }
    }
    assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3, 4]);
    assert!(c.peers[&1].membership().automatic_learners.is_empty());
    assert_eq!(*c.values[&4].borrow(), (0..10).collect::<Vec<_>>());
    c.write(1, 10);
}

#[test]
fn bounded_membership_recovery_refuses_inputs_until_the_committed_tail_is_applied() {
    let mut cluster = Cluster::new();
    for value in 0..12 {
        cluster.write(1, value);
    }
    cluster.add_caught_up_learner();
    let expected = cluster.peers[&1].membership();
    let options = cluster.options(1);
    cluster.peers.remove(&1);
    let mut peer = DurablePeer::open_with_membership_and_tuning(
        options,
        vec![1, 2, 3, 4, 5],
        PeerTuning {
            max_apply_bytes: Some(1),
            ..PeerTuning::default()
        },
    )
    .unwrap();
    let mut calls = 0;
    while peer.has_ready() {
        assert!(peer.campaign().is_err());
        assert!(peer.tick().is_err());
        peer.process_ready(|_, _| Ok(())).unwrap();
        calls += 1;
        assert!(calls < 100);
    }
    assert!(calls > 12);
    assert_eq!(peer.membership(), expected);
    assert_eq!(peer.applied_index(), peer.commit_index());
    peer.campaign().unwrap();
}

#[test]
fn cached_membership_survives_learner_promotion_joint_changes_and_restart() {
    let mut cluster = Cluster::new();
    cluster.cache_target = Some(512);
    cluster.peers.clear();
    for id in 1..=3 {
        cluster.open(id);
    }
    cluster.pump();
    cluster.peers.get_mut(&1).unwrap().campaign().unwrap();
    cluster.pump();
    cluster.add_caught_up_learner();
    for value in 0..24 {
        cluster.write(1, value);
    }
    cluster.change(1, MembershipChange::Promote(4));
    cluster.change(1, MembershipChange::LeaveJoint);
    cluster.change(1, MembershipChange::Remove(3));
    cluster.change(1, MembershipChange::LeaveJoint);
    cluster.peers.clear();
    for id in [1, 2, 4] {
        cluster.open(id);
    }
    cluster.pump();
    for id in [1, 2, 4] {
        assert_eq!(*cluster.values[&id].borrow(), (0..24).collect::<Vec<_>>());
        assert_eq!(cluster.peers[&id].membership().voters, vec![1, 2, 4]);
    }
    cluster.peers.get_mut(&2).unwrap().campaign().unwrap();
    cluster.pump();
    assert!(cluster.peers[&2].is_leader());
    cluster.write(2, 99);
}

#[test]
fn committed_membership_releases_all_concurrent_read_tokens() {
    let mut cluster = Cluster::new();
    let mut old = Vec::new();
    for _ in 0..4 {
        old.push(cluster.peers.get_mut(&1).unwrap().begin_read().unwrap());
    }
    assert!(cluster.peers.get_mut(&1).unwrap().begin_read().is_err());
    // Discard these read heartbeats so the tokens remain unconfirmed. Applying
    // the configuration must release both local slots and core quorum contexts.
    cluster
        .peers
        .get_mut(&1)
        .unwrap()
        .process_ready(|_, _| Ok(()))
        .unwrap();
    cluster.change(1, MembershipChange::AddLearner(4));
    for token in old {
        assert!(cluster.peers.get_mut(&1).unwrap().poll_read(token).is_err());
    }
    let fresh: Vec<_> = (0..4)
        .map(|_| cluster.peers.get_mut(&1).unwrap().begin_read().unwrap())
        .collect();
    cluster.pump();
    for token in fresh {
        assert!(cluster.peers.get_mut(&1).unwrap().poll_read(token).unwrap());
    }
    cluster.write(1, 99);
}

#[test]
fn removing_a_recipient_releases_its_paused_checkpoint_send() {
    use matrixraft::{ByteQuotaLimiter, RateLimiter};
    use std::sync::{Arc, Mutex};
    let mut cluster = Cluster::new();
    cluster.checkpoint_sends = Some(2);
    cluster.peers.clear();
    for id in 1..=3 {
        cluster.open(id);
    }
    cluster.pump();
    cluster.peers.get_mut(&1).unwrap().campaign().unwrap();
    cluster.pump();
    cluster.add_caught_up_learner();
    cluster.open(5);
    cluster.change(1, MembershipChange::AddLearner(5));
    cluster.isolated.extend([4, 5]);
    for value in 0..32 {
        cluster.write(1, value);
    }
    cluster.checkpoint(1);
    let quota = Arc::new(Mutex::new(ByteQuotaLimiter::with_available(1024 * 1024, 0)));
    cluster
        .peers
        .get_mut(&1)
        .unwrap()
        .set_checkpoint_transfer_limiters(Some(Arc::clone(&quota)), None)
        .unwrap();
    cluster.isolated.clear();
    for _ in 0..4 {
        cluster.tick();
    }
    assert!(cluster.values[&4].borrow().is_empty());
    assert!(cluster.values[&5].borrow().is_empty());
    cluster.change(1, MembershipChange::Remove(5));
    if !cluster.peers[&1].membership().outgoing_voters.is_empty() {
        cluster.change(1, MembershipChange::LeaveJoint);
    }
    quota.lock().unwrap().refill_bytes(1024 * 1024);
    for _ in 0..20 {
        cluster.tick();
        if cluster.values[&4].borrow().len() == 32 {
            break;
        }
    }
    assert_eq!(*cluster.values[&4].borrow(), (0..32).collect::<Vec<_>>());
    assert!(
        cluster.values[&5].borrow().is_empty(),
        "a removed recipient must not receive its old checkpoint after quota refill"
    );
}

#[test]
fn inventory_sized_quorums_promote_nine_voters_and_keep_both_joint_majorities() {
    let mut c = Cluster::with_inventory((1..=7).collect(), (1..=9).collect());
    c.write(1, 11);
    c.open(8);
    c.change(1, MembershipChange::AddLearnerAuto(8));
    finish_learner_promotion(&mut c, 1, &(1..=8).collect::<Vec<_>>());
    c.write(1, 12);
    c.open(9);
    c.change(1, MembershipChange::AddLearner(9));
    for _ in 0..10 {
        if c.peers[&9].applied_index() == c.peers[&1].applied_index() {
            break;
        }
        c.tick();
    }
    assert_eq!(c.peers[&9].applied_index(), c.peers[&1].applied_index());
    c.change(1, MembershipChange::Promote(9));
    assert_eq!(c.peers[&1].membership().voters, (1..=9).collect::<Vec<_>>());
    assert_eq!(
        c.peers[&1].membership().outgoing_voters,
        (1..=8).collect::<Vec<_>>()
    );
    c.checkpoint(1);
    c.reopen_all();
    c.peers.get_mut(&1).unwrap().campaign().unwrap();
    c.pump();
    assert!(c.peers[&1].is_leader());
    assert_eq!(c.peers[&1].membership().outgoing_voters.len(), 8);
    c.isolated.extend(5..=8);
    let exit = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership(MembershipChange::LeaveJoint)
        .unwrap();
    c.pump();
    for _ in 0..2 {
        c.tick();
    }
    assert!(
        c.peers[&1].commit_index() < exit.index,
        "five incoming votes cannot replace five outgoing votes"
    );
    assert_eq!(c.peers[&1].membership().outgoing_voters.len(), 8);
    c.isolated.remove(&5);
    for _ in 0..6 {
        c.tick();
        if c.peers[&1].membership().outgoing_voters.is_empty() {
            break;
        }
    }
    assert!(c.peers[&1].applied_index() >= exit.index);
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    c.isolated.clear();
    for _ in 0..4 {
        c.tick();
    }
    c.write(1, 13);
    c.reopen_all();
    for id in 1..=9 {
        assert_eq!(*c.values[&id].borrow(), vec![11, 12, 13]);
        assert_eq!(
            c.peers[&id].membership().voters,
            (1..=9).collect::<Vec<_>>()
        );
        assert!(c.peers[&id].membership().outgoing_voters.is_empty());
    }
}

#[test]
fn inventory_sized_quorums_commit_and_recover_at_the_full_inventory_bound() {
    let ids: Vec<_> = (1..=64).collect();
    let mut c = Cluster::with_inventory(ids.clone(), ids.clone());
    c.write(1, 32);
    c.checkpoint(1);
    c.reopen_all();
    c.peers.get_mut(&1).unwrap().campaign().unwrap();
    c.pump();
    assert!(c.peers[&1].is_leader());
    let before = c.peers[&1].persisted_wal_bytes().unwrap();
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership(MembershipChange::AddLearner(65))
        .is_err());
    assert_eq!(c.peers[&1].persisted_wal_bytes().unwrap(), before);
    c.write(1, 33);
    for id in ids {
        assert_eq!(*c.values[&id].borrow(), vec![32, 33]);
        assert_eq!(c.peers[&id].membership().voters.len(), 64);
    }
}

#[test]
fn inventory_sized_quorums_reject_excess_inventory_before_creating_storage() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("peer.wal");
    assert!(DurablePeer::open_with_membership(
        PeerOptions {
            group_id: 71,
            node_id: 1,
            voters: (1..=65).collect(),
            wal_path: path.clone()
        },
        (1..=65).collect(),
    )
    .is_err());
    assert!(!path.exists());
    assert!(!path.with_extension("runtime.lock").exists());
}

impl Cluster {
    fn new() -> Self {
        Self::with_inventory(vec![1, 2, 3], vec![1, 2, 3, 4, 5])
    }
    fn with_inventory(bootstrap_voters: Vec<u64>, permitted: Vec<u64>) -> Self {
        let first = bootstrap_voters[0];
        let mut result = Self {
            root: tempfile::tempdir().unwrap(),
            bootstrap_voters,
            permitted,
            peers: BTreeMap::new(),
            values: BTreeMap::new(),
            isolated: BTreeSet::new(),
            cache_target: None,
            checkpoint_sends: None,
            hold_after: None,
            hold_except: None,
            hold_append_acks_from: None,
            held_acks: Vec::new(),
            uncommitted_limit: PeerTuning::default().max_uncommitted_size,
            replica_timeout: None,
            receipt_capacity: None,
        };
        for id in result.bootstrap_voters.clone() {
            result.open(id);
        }
        result.pump();
        result.peers.get_mut(&first).unwrap().campaign().unwrap();
        result.pump();
        assert!(result.peers[&first].is_leader());
        result
    }
    fn options(&self, id: u64) -> PeerOptions {
        PeerOptions {
            group_id: 71,
            node_id: id,
            voters: self.bootstrap_voters.clone(),
            wal_path: self.root.path().join(format!("peer-{id}.wal")),
        }
    }
    fn open(&mut self, id: u64) {
        let peer = DurablePeer::open_with_membership_and_tuning(
            self.options(id),
            self.permitted.clone(),
            PeerTuning {
                max_uncommitted_size: self.uncommitted_limit,
                max_size_per_msg: self
                    .uncommitted_limit
                    .min(PeerTuning::default().max_size_per_msg),
                max_log_cache_bytes: self.cache_target,
                max_pending_reads: 4,
                replica_inactivity_tick: self.replica_timeout,
                max_pending_proposal_receipts: self.receipt_capacity,
                max_checkpoint_sends: self.checkpoint_sends,
                ..Default::default()
            },
        )
        .unwrap();
        self.peers.insert(id, peer);
        self.values.insert(id, RefCell::new(Vec::new()));
    }
    fn pump(&mut self) {
        for _ in 0..1000 {
            let mut packets = Vec::new();
            for (id, peer) in &mut self.peers {
                let values = &self.values[id];
                let outgoing = peer
                    .process_ready_with_snapshot(
                        |_, payload| {
                            if !payload.is_empty() {
                                assert_eq!(payload.len(), 8);
                                values
                                    .borrow_mut()
                                    .push(u64::from_be_bytes(payload.try_into().unwrap()));
                            }
                            Ok(())
                        },
                        |_, payload| {
                            assert_eq!(payload.len() % 8, 0);
                            *values.borrow_mut() = payload
                                .as_chunks::<8>()
                                .0
                                .iter()
                                .map(|bytes| u64::from_be_bytes(*bytes))
                                .collect();
                            Ok(())
                        },
                    )
                    .unwrap();
                if !self.isolated.contains(id) {
                    for packet in outgoing {
                        if self.isolated.contains(&packet.to) {
                            continue;
                        }
                        if self.hold_append_acks_from == Some(*id) {
                            let envelope =
                                MembershipPacket::decode(packet.bytes.as_slice()).unwrap();
                            if envelope.version == 1 {
                                let message = raft_core::eraftpb::Message::decode(
                                    envelope.message.as_slice(),
                                )
                                .unwrap();
                                if message.get_msg_type()
                                    == raft_core::eraftpb::MessageType::MsgAppendResponse
                                    && !message.reject
                                {
                                    self.held_acks.push(packet);
                                    continue;
                                }
                            }
                        }
                        packets.push(packet);
                    }
                }
            }
            if packets.is_empty() {
                return;
            }
            for packet in packets {
                if let Some(limit) = self
                    .hold_after
                    .filter(|_| self.hold_except != Some(packet.to))
                {
                    let envelope = MembershipPacket::decode(packet.bytes.as_slice()).unwrap();
                    if envelope.version == 1 {
                        let message =
                            raft_core::eraftpb::Message::decode(envelope.message.as_slice())
                                .unwrap();
                        if message.entries.iter().any(|entry| entry.index > limit) {
                            continue;
                        }
                    }
                }
                if let Some(peer) = self.peers.get_mut(&packet.to) {
                    if let Err(error) = peer.step(&packet.bytes) {
                        // An in-flight response can outlive removal from the tracker.
                        assert!(
                            error.to_string().contains("cannot step as peer not found"),
                            "{error}"
                        );
                    }
                }
            }
        }
        panic!("membership packet exchange did not settle");
    }
    fn tick(&mut self) {
        for peer in self.peers.values_mut() {
            peer.tick().unwrap();
        }
        self.pump();
    }
    fn change(&mut self, leader: u64, change: MembershipChange) {
        self.pump();
        let log = self
            .peers
            .get_mut(&leader)
            .unwrap()
            .propose_membership(change)
            .unwrap();
        self.pump();
        assert!(self.peers[&leader].applied_index() >= log.index);
    }
    fn write(&mut self, leader: u64, value: u64) {
        self.peers
            .get_mut(&leader)
            .unwrap()
            .propose(value.to_be_bytes().to_vec())
            .unwrap();
        self.pump();
        assert!(self.values[&leader].borrow().contains(&value));
    }
    fn automatic_change(&mut self, leader: u64, change: MembershipChange) -> u64 {
        self.pump();
        let position = self
            .peers
            .get_mut(&leader)
            .unwrap()
            .propose_membership_auto(change)
            .unwrap();
        self.pump();
        for _ in 0..10 {
            if self.peers[&leader].applied_index() >= position.index
                && self.peers[&leader].membership().outgoing_voters.is_empty()
            {
                return position.index;
            }
            self.tick();
        }
        panic!("automatic membership change did not finish with both majorities available");
    }
    fn hold_automatic_joint(&mut self) -> u64 {
        self.pump();
        let position = self
            .peers
            .get_mut(&1)
            .unwrap()
            .propose_membership_auto(MembershipChange::Promote(4))
            .unwrap();
        self.hold_after = Some(position.index);
        for _ in 0..10 {
            self.pump();
            if self
                .peers
                .iter()
                .filter(|(id, _)| !self.isolated.contains(id))
                .all(|(_, peer)| peer.membership().auto_leave)
            {
                assert_eq!(self.peers[&1].commit_index(), position.index);
                return position.index;
            }
            self.tick();
        }
        panic!("automatic joint configuration did not apply before its held exit");
    }
    fn checkpoint(&mut self, id: u64) {
        self.pump();
        let bytes = self.values[&id]
            .borrow()
            .iter()
            .flat_map(|value| value.to_be_bytes())
            .collect();
        self.peers.get_mut(&id).unwrap().checkpoint(bytes).unwrap();
    }
    fn add_caught_up_learner(&mut self) {
        self.open(4);
        self.change(1, MembershipChange::AddLearner(4));
        for _ in 0..100 {
            if self.values[&4].borrow().as_slice() == self.values[&1].borrow().as_slice()
                && self.peers[&4].applied_index() == self.peers[&1].applied_index()
            {
                break;
            }
            self.tick();
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(*self.values[&4].borrow(), *self.values[&1].borrow());
        assert_eq!(self.peers[&1].membership().learners, vec![4]);
    }
    fn reopen_all(&mut self) {
        let ids: Vec<_> = self.peers.keys().copied().collect();
        self.peers.clear();
        for id in ids {
            self.open(id);
        }
        self.pump();
    }
}

fn finish_learner_promotion(c: &mut Cluster, leader: u64, voters: &[u64]) {
    for _ in 0..100 {
        c.pump();
        if c.peers[&leader].membership().voters == voters
            && c.peers[&leader].membership().outgoing_voters.is_empty()
            && c.peers[&leader].membership().automatic_learners.is_empty()
        {
            return;
        }
        c.tick();
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("automatic learner promotion did not finish");
}

#[test]
fn automatic_learners_wait_for_catch_up_and_complete_joint_consensus() {
    for cache in [None, Some(512)] {
        let mut c = Cluster::new();
        c.cache_target = cache;
        c.reopen_all();
        c.peers.get_mut(&1).unwrap().campaign().unwrap();
        c.pump();
        c.write(1, 7);
        c.open(4);
        c.isolated.insert(4);
        c.change(1, MembershipChange::AddLearnerAuto(4));
        for id in 1..=3 {
            assert_eq!(c.peers[&id].membership().automatic_learners, vec![4]);
            assert_eq!(c.peers[&id].membership().voters, vec![1, 2, 3]);
        }
        for _ in 0..3 {
            c.tick();
        }
        assert_eq!(c.peers[&1].membership().learners, vec![4]);
        c.isolated.clear();
        finish_learner_promotion(&mut c, 1, &[1, 2, 3, 4]);
        c.write(1, 8);
        assert_eq!(*c.values[&4].borrow(), vec![7, 8]);
        c.reopen_all();
        for peer in c.peers.values() {
            assert_eq!(peer.membership().voters, vec![1, 2, 3, 4]);
            assert!(peer.membership().automatic_learners.is_empty());
        }
    }
}

#[test]
fn automatic_learner_intent_survives_restart_and_a_different_leader() {
    let mut c = Cluster::new();
    c.open(4);
    c.isolated.insert(4);
    c.change(1, MembershipChange::AddLearnerAuto(4));
    c.write(1, 42);
    c.reopen_all();
    for id in 1..=3 {
        assert_eq!(c.peers[&id].membership().automatic_learners, vec![4]);
    }
    c.peers.get_mut(&2).unwrap().campaign().unwrap();
    c.pump();
    assert!(c.peers[&2].is_leader());
    c.isolated.clear();
    finish_learner_promotion(&mut c, 2, &[1, 2, 3, 4]);
    c.write(2, 43);
    assert_eq!(*c.values[&4].borrow(), vec![42, 43]);
}

#[test]
fn automatic_learner_checkpoints_keep_intent_through_all_transport_formats() {
    for format in 0..3 {
        let mut c = Cluster::new();
        c.checkpoint_sends = (format == 1).then_some(2);
        c.reopen_all();
        c.peers.get_mut(&1).unwrap().campaign().unwrap();
        c.pump();
        c.open(4);
        c.isolated.insert(4);
        c.change(1, MembershipChange::AddLearnerAuto(4));
        for value in 0..5 {
            c.write(1, value);
        }
        let bytes: Vec<_> = (0..5u64).flat_map(u64::to_be_bytes).collect();
        if format == 2 {
            c.peers
                .get_mut(&1)
                .unwrap()
                .checkpoint_from_reader(&mut std::io::Cursor::new(&bytes), bytes.len() as u64)
                .unwrap();
        } else {
            c.checkpoint(1);
        }
        let cut = c.peers[&1].applied_index();
        c.peers.remove(&1);
        c.open(1);
        c.pump();
        assert_eq!(c.peers[&1].membership().automatic_learners, vec![4]);
        c.peers.get_mut(&1).unwrap().force_campaign().unwrap();
        c.pump();
        assert!(c.peers[&1].is_leader());
        c.hold_after = Some(cut + 1); // Admit the new leader's no-op, not its promotion.
        c.isolated.clear();
        for _ in 0..100 {
            c.tick();
            if c.peers[&4].applied_index() >= cut {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert!(c.peers[&4].applied_index() >= cut);
        assert_eq!(c.peers[&4].membership().automatic_learners, vec![4]);
        assert_eq!(*c.values[&4].borrow(), (0..5).collect::<Vec<_>>());
        c.hold_after = None;
        finish_learner_promotion(&mut c, 1, &[1, 2, 3, 4]);
        c.write(1, 99);
        assert_eq!(c.values[&4].borrow().last(), Some(&99));
    }
}

#[test]
fn snapshot_confirmation_sends_promotion_without_an_empty_append() {
    use raft_core::eraftpb::{EntryType, Message, MessageType};

    let mut c = Cluster::new();
    c.write(1, 7);
    c.open(4);
    c.isolated.insert(4);
    c.change(1, MembershipChange::AddLearnerAuto(4));
    let leader = c.peers.get_mut(&1).unwrap();
    let cut = leader.applied_index();
    leader
        .checkpoint_from_reader(&mut 7u64.to_be_bytes().as_slice(), 8)
        .unwrap();

    c.hold_append_acks_from = Some(4);
    c.isolated.clear();
    for _ in 0..100 {
        c.tick();
        if !c.held_acks.is_empty() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    // A following append can be acknowledged in the same pump round. Only
    // deliver the checkpoint confirmation, which carries no commit watermark.
    let ack = c
        .held_acks
        .iter()
        .find(|packet| {
            let envelope = MembershipPacket::decode(packet.bytes.as_slice()).unwrap();
            let message = Message::decode(envelope.message.as_slice()).unwrap();
            message.index == cut && message.commit == 0
        })
        .expect("expected a durable checkpoint acknowledgment");
    let leader = c.peers.get_mut(&1).unwrap();
    leader.step(&ack.bytes).unwrap();
    let packets = leader.process_ready(|_, _| Ok(())).unwrap();
    let appends: Vec<_> = packets
        .iter()
        .filter(|packet| packet.to == 4)
        .map(|packet| MembershipPacket::decode(packet.bytes.as_slice()).unwrap())
        .filter(|packet| packet.version == 1)
        .map(|packet| Message::decode(packet.message.as_slice()).unwrap())
        .filter(|message| message.get_msg_type() == MessageType::MsgAppend)
        .collect();
    let [append] = appends.as_slice() else {
        panic!("expected one append to the caught-up learner");
    };
    assert_eq!(append.index, cut);
    assert_eq!(append.commit, cut);
    assert_eq!(append.entries.len(), 1);
    assert_eq!(
        append.entries[0].get_entry_type(),
        EntryType::EntryConfChangeV2
    );
    assert_eq!(leader.membership().voters, vec![1, 2, 3]);
    assert_eq!(leader.commit_index(), cut);
}

#[test]
fn staged_learner_policies_replay_later_intents_and_cancellations() {
    for (before, cancel) in [(true, false), (false, false), (false, true)] {
        let mut c = Cluster::new();
        c.write(1, 7);
        c.open(4);
        c.isolated.insert(4);
        let old = before.then(|| c.peers[&1].prepare_checkpoint().unwrap());
        c.change(1, MembershipChange::AddLearnerAuto(4));
        let ticket = old.unwrap_or_else(|| c.peers[&1].prepare_checkpoint().unwrap());
        let prepared = ticket
            .capture(&mut std::io::Cursor::new(7u64.to_be_bytes()), 8)
            .unwrap();
        c.write(1, 8);
        if cancel {
            c.change(1, MembershipChange::Remove(4));
        }
        assert!(c
            .peers
            .get_mut(&1)
            .unwrap()
            .install_checkpoint(&prepared)
            .unwrap());
        drop(prepared);
        c.peers.remove(&1);
        c.open(1);
        c.pump();
        assert_eq!(
            c.peers[&1].membership().automatic_learners,
            if cancel { vec![] } else { vec![4] }
        );
        assert_eq!(*c.values[&1].borrow(), vec![7, 8]);
        c.peers.get_mut(&1).unwrap().force_campaign().unwrap();
        c.pump();
        if !cancel {
            if c.peers[&1].membership_checkpoint_needed() {
                c.checkpoint(1);
            }
            c.isolated.clear();
            finish_learner_promotion(&mut c, 1, &[1, 2, 3, 4]);
        } else {
            c.isolated.clear();
            for _ in 0..3 {
                c.tick();
            }
            assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3]);
            assert!(c.peers[&1].membership().automatic_learners.is_empty());
        }
    }
}

#[test]
fn automatic_learners_are_serialized_and_cannot_replace_an_old_majority() {
    let mut c = Cluster::new();
    for id in [4, 5] {
        c.open(id);
        c.isolated.insert(id);
    }
    c.change(1, MembershipChange::AddLearnerAuto(4));
    c.change(1, MembershipChange::AddLearnerAuto(5));
    let committed = c.peers[&1].commit_index();
    c.isolated = BTreeSet::from([2, 3]);
    for _ in 0..3 {
        c.tick();
    }
    assert_eq!(c.peers[&1].commit_index(), committed);
    assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3]);
    assert_eq!(c.peers[&1].membership().automatic_learners, vec![4, 5]);
    c.isolated.clear();
    finish_learner_promotion(&mut c, 1, &[1, 2, 3, 4, 5]);
    c.write(1, 99);
    for id in [4, 5] {
        assert_eq!(*c.values[&id].borrow(), vec![99]);
    }
}

#[test]
fn automatic_learner_promotion_waits_for_the_uncommitted_byte_budget() {
    let mut c = Cluster::new();
    c.uncommitted_limit = 8;
    c.reopen_all();
    c.peers.get_mut(&1).unwrap().campaign().unwrap();
    c.pump();
    c.open(4);
    c.hold_append_acks_from = Some(4);
    c.change(1, MembershipChange::AddLearnerAuto(4));
    for _ in 0..3 {
        c.tick();
    }
    assert!(!c.held_acks.is_empty());
    let committed = c.peers[&1].commit_index();
    for _ in 0..20 {
        for packet in std::mem::take(&mut c.held_acks) {
            let envelope = MembershipPacket::decode(packet.bytes.as_slice()).unwrap();
            let message = raft_core::eraftpb::Message::decode(envelope.message.as_slice()).unwrap();
            if message.index < committed {
                c.peers
                    .get_mut(&packet.to)
                    .unwrap()
                    .step(&packet.bytes)
                    .unwrap();
            } else {
                c.held_acks.push(packet);
            }
        }
        c.pump();
        if c.held_acks.iter().any(|packet| {
            let envelope = MembershipPacket::decode(packet.bytes.as_slice()).unwrap();
            raft_core::eraftpb::Message::decode(envelope.message.as_slice())
                .unwrap()
                .index
                == committed
        }) {
            break;
        }
    }
    assert!(c.held_acks.iter().any(|packet| {
        let envelope = MembershipPacket::decode(packet.bytes.as_slice()).unwrap();
        raft_core::eraftpb::Message::decode(envelope.message.as_slice())
            .unwrap()
            .index
            == committed
    }));
    c.isolated = BTreeSet::from([2, 3]);
    c.peers
        .get_mut(&1)
        .unwrap()
        .propose(99u64.to_be_bytes().to_vec())
        .unwrap();
    for packet in std::mem::take(&mut c.held_acks) {
        c.peers
            .get_mut(&packet.to)
            .unwrap()
            .step(&packet.bytes)
            .unwrap();
    }
    c.pump();
    assert!(c.peers[&1].is_leader());
    assert!(c.peers[&1].persisted_wal_bytes().is_ok());
    assert_eq!(c.peers[&1].commit_index(), committed);
    assert_eq!(c.peers[&1].membership().automatic_learners, vec![4]);
    assert!(!c.held_acks.is_empty());
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose(100u64.to_be_bytes().to_vec())
        .is_err());
    c.hold_append_acks_from = None;
    c.isolated.clear();
    for packet in std::mem::take(&mut c.held_acks) {
        c.peers
            .get_mut(&packet.to)
            .unwrap()
            .step(&packet.bytes)
            .unwrap();
    }
    finish_learner_promotion(&mut c, 1, &[1, 2, 3, 4]);
    assert_eq!(*c.values[&4].borrow(), vec![99]);
}

#[test]
fn learner_promotion_and_removal_replay_from_committed_history() {
    let mut c = Cluster::new();
    c.write(1, 11);
    c.add_caught_up_learner();
    assert!(c.peers.get_mut(&4).unwrap().propose(vec![1]).is_err());
    c.change(1, MembershipChange::Promote(4));
    assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3, 4]);
    assert_eq!(c.peers[&1].membership().outgoing_voters, vec![1, 2, 3]);
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership(MembershipChange::Remove(3))
        .is_err());
    c.change(1, MembershipChange::LeaveJoint);
    c.change(1, MembershipChange::Remove(3));
    assert_eq!(c.peers[&1].membership().outgoing_voters, vec![1, 2, 3, 4]);
    c.change(1, MembershipChange::LeaveJoint);
    c.write(1, 22);
    // The removed node need not learn the exit that no longer requires its vote.
    c.peers.remove(&3);
    c.reopen_all();
    for id in [1, 2, 4] {
        assert_eq!(c.peers[&id].membership().voters, vec![1, 2, 4]);
        assert!(c.peers[&id].membership().outgoing_voters.is_empty());
        assert_eq!(*c.values[&id].borrow(), vec![11, 22]);
    }
    c.peers.get_mut(&4).unwrap().campaign().unwrap();
    c.pump();
    assert!(c.peers[&4].is_leader());
    c.write(4, 33);
}

#[test]
fn automatic_changes_complete_promotion_and_removal_without_a_second_request() {
    for cache in [None, Some(512)] {
        let mut c = Cluster::new();
        c.cache_target = cache;
        c.reopen_all();
        c.peers.get_mut(&1).unwrap().force_campaign().unwrap();
        c.pump();
        c.write(1, 11);
        c.add_caught_up_learner();
        let position = c.automatic_change(1, MembershipChange::Promote(4));
        assert!(c.peers[&1].applied_index() > position);
        assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3, 4]);
        assert!(c.peers[&1].membership().outgoing_voters.is_empty());
        assert!(!c.peers[&1].membership().auto_leave);
        assert!(c
            .peers
            .get_mut(&1)
            .unwrap()
            .propose_membership_auto(MembershipChange::LeaveJoint)
            .is_err());
        c.automatic_change(1, MembershipChange::Remove(3));
        c.write(1, 22);
        c.peers.remove(&3);
        c.reopen_all();
        for id in [1, 2, 4] {
            assert_eq!(c.peers[&id].membership().voters, vec![1, 2, 4]);
            assert!(c.peers[&id].membership().outgoing_voters.is_empty());
            assert!(!c.peers[&id].membership().auto_leave);
            assert_eq!(*c.values[&id].borrow(), vec![11, 22]);
        }
    }
}

#[test]
fn automatic_learner_changes_remain_single_entries_and_keep_catchup_checks() {
    let mut c = Cluster::new();
    assert!(c
        .peers
        .get_mut(&2)
        .unwrap()
        .propose_membership_auto(MembershipChange::AddLearner(4))
        .is_err());
    let position = c.automatic_change(1, MembershipChange::AddLearner(4));
    assert_eq!(c.peers[&1].applied_index(), position);
    assert_eq!(c.peers[&1].membership().learners, vec![4]);
    assert!(!c.peers[&1].membership().auto_leave);
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_auto(MembershipChange::Promote(4))
        .is_err());
    let position = c.automatic_change(1, MembershipChange::Remove(4));
    assert_eq!(c.peers[&1].applied_index(), position);
    assert!(c.peers[&1].membership().learners.is_empty());
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
}

#[test]
fn automatic_completion_runs_with_bounded_application_batches() {
    let mut c = Cluster::new();
    c.peers.remove(&1);
    let peer = DurablePeer::open_with_membership_and_tuning(
        c.options(1),
        vec![1, 2, 3, 4, 5],
        PeerTuning {
            max_apply_bytes: Some(1),
            max_log_cache_bytes: Some(512),
            ..Default::default()
        },
    )
    .unwrap();
    c.peers.insert(1, peer);
    c.pump();
    c.peers.get_mut(&1).unwrap().force_campaign().unwrap();
    c.pump();
    c.write(1, 11);
    c.add_caught_up_learner();
    let position = c.automatic_change(1, MembershipChange::Promote(4));
    assert!(c.peers[&1].applied_index() > position);
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    assert!(!c.peers[&1].membership().auto_leave);
    c.write(1, 22);
    c.automatic_change(1, MembershipChange::Remove(1));
    assert!(!c.peers[&1].is_leader());
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    assert_eq!(*c.values[&1].borrow(), vec![11, 22]);
}

#[test]
fn automatic_exit_waits_for_both_majorities_in_each_direction() {
    let mut c = Cluster::new();
    c.add_caught_up_learner();
    let joint = c.hold_automatic_joint();
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_auto(MembershipChange::Remove(3))
        .is_err());
    c.isolated = [3, 4].into_iter().collect();
    c.hold_after = None;
    for _ in 0..6 {
        c.peers.get_mut(&1).unwrap().tick().unwrap();
        c.pump();
    }
    assert_eq!(c.peers[&1].commit_index(), joint);
    assert!(c.peers[&1].membership().auto_leave);
    c.isolated.clear();
    for _ in 0..3 {
        c.tick();
    }
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    // Two of the four old voters form a new three-voter majority, but not an old one.
    let remove = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_auto(MembershipChange::Remove(4))
        .unwrap();
    c.hold_after = Some(remove.index);
    for _ in 0..3 {
        c.tick();
    }
    assert!(c.peers[&1].membership().auto_leave);
    assert_eq!(c.peers[&1].commit_index(), remove.index);
    c.isolated = [3, 4].into_iter().collect();
    c.hold_after = None;
    for _ in 0..6 {
        c.peers.get_mut(&1).unwrap().tick().unwrap();
        c.pump();
    }
    assert_eq!(c.peers[&1].commit_index(), remove.index);
    c.isolated.clear();
    for _ in 0..3 {
        c.tick();
    }
    assert_eq!(c.peers[&1].membership().voters, vec![1, 2, 3]);
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    c.write(1, 99);
}

#[test]
fn automatic_joint_checkpoints_resume_on_a_new_leader_after_restart() {
    for file in [false, true] {
        let mut c = Cluster::new();
        c.cache_target = Some(512);
        c.reopen_all();
        c.peers.get_mut(&1).unwrap().force_campaign().unwrap();
        c.pump();
        c.write(1, 11);
        c.add_caught_up_learner();
        let joint = c.hold_automatic_joint();
        if file {
            let bytes = 11u64.to_be_bytes();
            c.peers
                .get_mut(&2)
                .unwrap()
                .checkpoint_from_reader(&mut std::io::Cursor::new(bytes), 8)
                .unwrap();
        } else {
            c.checkpoint(2);
        }
        c.reopen_all();
        for peer in c.peers.values() {
            assert!(peer.membership().auto_leave);
            assert_eq!(peer.applied_index(), joint);
        }
        c.isolated.insert(1);
        c.hold_after = None;
        c.peers.get_mut(&2).unwrap().force_campaign().unwrap();
        c.pump();
        for _ in 0..3 {
            c.tick();
        }
        assert!(c.peers[&2].is_leader());
        assert!(c.peers[&2].membership().outgoing_voters.is_empty());
        assert!(!c.peers[&2].membership().auto_leave);
        c.write(2, 22);
        c.isolated.clear();
        for _ in 0..3 {
            c.tick();
        }
        c.reopen_all();
        for id in 1..=4 {
            assert_eq!(c.peers[&id].membership().voters, vec![1, 2, 3, 4]);
            assert!(c.peers[&id].membership().outgoing_voters.is_empty());
            assert!(!c.peers[&id].membership().auto_leave);
            assert_eq!(*c.values[&id].borrow(), vec![11, 22]);
        }
    }
}

#[test]
fn staged_automatic_joint_capture_replays_the_completed_exit() {
    let mut c = Cluster::new();
    c.write(1, 11);
    c.add_caught_up_learner();
    c.hold_automatic_joint();
    let ticket = c.peers[&2].prepare_checkpoint().unwrap();
    let bytes = 11u64.to_be_bytes();
    let prepared = ticket.capture(&mut std::io::Cursor::new(bytes), 8).unwrap();
    c.hold_after = None;
    for _ in 0..3 {
        c.tick();
    }
    c.write(1, 22);
    assert!(c
        .peers
        .get_mut(&2)
        .unwrap()
        .install_checkpoint(&prepared)
        .unwrap());
    assert!(c.peers[&2].membership_checkpoint_needed());
    drop(prepared);
    c.reopen_all();
    assert!(!c.peers[&2].membership().auto_leave);
    assert!(c.peers[&2].membership().outgoing_voters.is_empty());
    assert_eq!(*c.values[&2].borrow(), vec![11, 22]);
}

#[test]
fn automatic_joint_checkpoint_transfers_to_a_fresh_learner() {
    for file in [false, true] {
        let mut c = Cluster::new();
        c.write(1, 11);
        c.add_caught_up_learner();
        c.open(5);
        c.isolated.insert(5);
        c.change(1, MembershipChange::AddLearner(5));
        let joint = c.hold_automatic_joint();
        if file {
            let bytes = 11u64.to_be_bytes();
            c.peers
                .get_mut(&2)
                .unwrap()
                .checkpoint_from_reader(&mut std::io::Cursor::new(bytes), 8)
                .unwrap();
        } else {
            c.checkpoint(2);
        }
        c.isolated.insert(1);
        c.peers.get_mut(&2).unwrap().force_campaign().unwrap();
        c.pump();
        assert!(c.peers[&2].is_leader());
        assert!(c.peers[&2].membership().auto_leave);
        assert!(c.values[&5].borrow().is_empty());
        c.hold_except = Some(5);
        c.isolated.remove(&5);
        c.peers.get_mut(&2).unwrap().report_unreachable(5).unwrap();
        for _ in 0..100 {
            c.tick();
            if c.values[&5].borrow().as_slice() == [11] {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        assert_eq!(*c.values[&5].borrow(), vec![11]);
        assert_eq!(c.peers[&5].applied_index(), joint);
        assert!(c.peers[&5].membership().auto_leave);
        assert_eq!(c.peers[&5].membership().learners, vec![5]);
        assert!(c.peers.get_mut(&5).unwrap().campaign().is_err());
        c.hold_after = None;
        c.isolated.clear();
        for _ in 0..3 {
            c.tick();
        }
        c.write(2, 22);
        c.reopen_all();
        for id in 1..=5 {
            assert!(!c.peers[&id].membership().auto_leave);
            assert!(c.peers[&id].membership().outgoing_voters.is_empty());
            assert_eq!(*c.values[&id].borrow(), vec![11, 22]);
        }
    }
}

#[test]
fn automatic_self_removal_steps_down_only_after_the_exit_commits() {
    let mut c = Cluster::new();
    c.write(1, 11);
    c.add_caught_up_learner();
    c.automatic_change(1, MembershipChange::Promote(4));
    let removal = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership_auto(MembershipChange::Remove(1))
        .unwrap();
    c.hold_after = Some(removal.index);
    for _ in 0..3 {
        c.tick();
    }
    assert!(c.peers[&1].is_leader());
    assert_eq!(c.peers[&1].membership().voters, vec![2, 3, 4]);
    assert_eq!(c.peers[&1].membership().outgoing_voters, vec![1, 2, 3, 4]);
    assert!(c.peers[&1].membership().auto_leave);
    assert_eq!(c.peers[&1].commit_index(), removal.index);
    c.hold_after = None;
    for _ in 0..3 {
        c.tick();
    }
    assert!(!c.peers[&1].is_leader());
    assert!(c.peers[&1].membership().outgoing_voters.is_empty());
    assert!(c.peers.get_mut(&1).unwrap().propose(vec![1]).is_err());
    assert!(c.peers.get_mut(&1).unwrap().force_campaign().is_err());
    c.peers.remove(&1);
    c.peers.get_mut(&2).unwrap().force_campaign().unwrap();
    c.pump();
    assert!(c.peers[&2].is_leader());
    c.write(2, 22);
    c.reopen_all();
    for id in [2, 3, 4] {
        assert_eq!(c.peers[&id].membership().voters, vec![2, 3, 4]);
        assert!(!c.peers[&id].membership().auto_leave);
        assert_eq!(*c.values[&id].borrow(), vec![11, 22]);
    }
}

#[test]
fn a_caught_up_learner_is_not_a_leadership_transfer_target() {
    let mut cluster = Cluster::new();
    cluster.add_caught_up_learner();
    assert!(cluster.peers.get_mut(&4).unwrap().force_campaign().is_err());
    assert!(cluster
        .peers
        .get_mut(&1)
        .unwrap()
        .transfer_leadership(4)
        .is_err());
    assert!(cluster.peers.get(&1).unwrap().is_leader());
}

#[test]
fn transport_failure_reports_accept_committed_learners() {
    let mut cluster = Cluster::new();
    cluster.add_caught_up_learner();
    let committed = cluster.peers.get(&1).unwrap().commit_index();
    cluster
        .peers
        .get_mut(&1)
        .unwrap()
        .report_unreachable(4)
        .unwrap();
    assert_eq!(cluster.peers.get(&1).unwrap().commit_index(), committed);
    assert!(cluster.peers.get(&1).unwrap().is_leader());
    cluster
        .peers
        .get_mut(&4)
        .unwrap()
        .report_unreachable(1)
        .unwrap();
    assert!(!cluster.peers.get(&4).unwrap().is_leader());
}

#[test]
fn joint_configuration_requires_both_majorities() {
    let mut c = Cluster::new();
    c.write(1, 1);
    c.add_caught_up_learner();
    c.change(1, MembershipChange::Promote(4));
    c.isolated = [3, 4].into_iter().collect();
    let pending = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose(2u64.to_be_bytes().to_vec())
        .unwrap();
    c.pump();
    assert!(c.peers[&1].commit_index() < pending.index);
    assert!(!c.values[&1].borrow().contains(&2));
    c.isolated.clear();
    for _ in 0..3 {
        c.tick();
    }
    assert!(c.values[&1].borrow().contains(&2));
    c.change(1, MembershipChange::LeaveJoint);
    c.change(1, MembershipChange::Remove(3));
    c.isolated = [2, 3].into_iter().collect();
    let pending = c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose(3u64.to_be_bytes().to_vec())
        .unwrap();
    c.pump();
    assert!(c.peers[&1].commit_index() < pending.index);
    c.isolated.clear();
    for _ in 0..3 {
        c.tick();
    }
    assert!(c.values[&1].borrow().contains(&3));
}

#[test]
fn learner_catches_up_from_checkpoint_before_promotion() {
    let mut c = Cluster::new();
    for value in 1..=8 {
        c.write(1, value);
    }
    c.checkpoint(1);
    c.change(1, MembershipChange::AddLearner(4));
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership(MembershipChange::Promote(4))
        .is_err());
    // A compacted bootstrap image must include the newly committed learner.
    assert!(c.peers[&1].membership_checkpoint_needed());
    c.checkpoint(1);
    assert!(!c.peers[&1].membership_checkpoint_needed());
    c.open(4);
    c.pump();
    for _ in 0..100 {
        c.tick();
        if c.values[&4].borrow().len() == 8 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(*c.values[&4].borrow(), (1..=8).collect::<Vec<_>>());
    for _ in 0..3 {
        c.tick();
    }
    c.change(1, MembershipChange::Promote(4));
    c.checkpoint(1);
    c.reopen_all();
    assert_eq!(c.peers[&1].membership().outgoing_voters, vec![1, 2, 3]);
    assert_eq!(*c.values[&1].borrow(), (1..=8).collect::<Vec<_>>());
    c.peers.get_mut(&1).unwrap().campaign().unwrap();
    c.pump();
    c.change(1, MembershipChange::LeaveJoint);
    c.write(1, 9);
}

#[test]
fn inventory_and_mode_are_durable_and_uncommitted_changes_do_not_apply() {
    let mut c = Cluster::new();
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose_membership(MembershipChange::AddLearner(9))
        .is_err());
    c.isolated = [2, 3].into_iter().collect();
    c.peers
        .get_mut(&1)
        .unwrap()
        .propose_membership(MembershipChange::AddLearner(4))
        .unwrap();
    c.pump();
    assert!(c.peers[&1].membership().learners.is_empty());
    c.peers.remove(&1);
    assert!(DurablePeer::open(c.options(1)).is_err());
    assert!(DurablePeer::open_with_membership(c.options(1), vec![1, 2, 3, 4]).is_err());
    c.open(1);
    c.pump();
    assert!(c.peers[&1].membership().learners.is_empty());
}

#[test]
fn staged_checkpoint_retains_its_configuration_and_replays_later_changes() {
    let mut c = Cluster::new();
    c.write(1, 11);
    let ticket = c.peers[&1].prepare_checkpoint().unwrap();
    let frozen = 11u64.to_be_bytes();
    c.add_caught_up_learner();
    c.change(1, MembershipChange::Promote(4));
    c.change(1, MembershipChange::LeaveJoint);
    c.write(1, 22);
    let prepared = ticket
        .capture(&mut frozen.as_slice(), frozen.len() as u64)
        .unwrap();
    let expected = c.peers[&1].membership();
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .install_checkpoint(&prepared)
        .unwrap());
    assert_eq!(c.peers[&1].membership(), expected);
    assert!(c.peers[&1].membership_checkpoint_needed());
    drop(prepared);
    c.reopen_all();
    for id in 1..=4 {
        assert_eq!(c.peers[&id].membership(), expected);
        assert_eq!(*c.values[&id].borrow(), vec![11, 22]);
    }
}

#[test]
fn joint_membership_survives_leader_loss_and_all_peer_restart() {
    let mut c = Cluster::new();
    c.write(1, 11);
    c.add_caught_up_learner();
    c.change(1, MembershipChange::Promote(4));
    c.reopen_all();
    c.isolated.insert(1);
    c.peers.get_mut(&2).unwrap().campaign().unwrap();
    c.pump();
    assert!(c.peers[&2].is_leader());
    assert_eq!(c.peers[&2].membership().outgoing_voters, vec![1, 2, 3]);
    c.change(2, MembershipChange::LeaveJoint);
    c.write(2, 22);
    c.isolated.clear();
    for _ in 0..3 {
        c.tick();
    }
    c.reopen_all();
    for id in 1..=4 {
        assert!(c.peers[&id].membership().outgoing_voters.is_empty());
        assert_eq!(*c.values[&id].borrow(), vec![11, 22]);
    }
}

#[test]
fn removed_leader_cannot_resume_writes_or_elect_itself() {
    let mut c = Cluster::new();
    c.write(1, 11);
    c.add_caught_up_learner();
    c.change(1, MembershipChange::Promote(4));
    c.change(1, MembershipChange::LeaveJoint);
    c.change(1, MembershipChange::Remove(1));
    c.change(1, MembershipChange::LeaveJoint);
    for _ in 0..3 {
        c.tick();
    }
    assert!(c
        .peers
        .get_mut(&1)
        .unwrap()
        .propose(99u64.to_be_bytes().to_vec())
        .is_err());
    assert!(c.peers.get_mut(&1).unwrap().campaign().is_err());
    c.pump();
    assert!(!c.peers[&1].is_leader());
    let mut leader = None;
    for _ in 0..100 {
        c.tick();
        leader = [2, 3, 4].into_iter().find(|id| c.peers[id].is_leader());
        if leader.is_some() {
            break;
        }
    }
    c.write(leader.expect("remaining voters elect a leader"), 22);
    assert!(!c.values[&1].borrow().contains(&99));
}

#[test]
fn a_removed_leader_hands_off_without_waiting_for_an_election_timeout() {
    let mut c = Cluster::new();
    c.write(1, 11);
    c.add_caught_up_learner();
    c.change(1, MembershipChange::Promote(4));
    c.change(1, MembershipChange::LeaveJoint);
    c.change(1, MembershipChange::Remove(1));
    c.change(1, MembershipChange::LeaveJoint);
    // Delivery only: no peer's election clock advances.
    c.pump();
    assert!(!c.peers[&1].is_leader());
    let leader = [2, 3, 4]
        .into_iter()
        .find(|id| c.peers[id].is_leader())
        .expect("a remaining voter took over");
    c.write(leader, 22);
}

#[test]
fn committed_membership_invalidates_previous_read_confirmation() {
    let mut c = Cluster::new();
    c.write(1, 11);
    let token = c.peers.get_mut(&1).unwrap().begin_read().unwrap();
    c.pump();
    c.change(1, MembershipChange::AddLearner(4));
    assert!(c.peers.get_mut(&1).unwrap().poll_read(token).is_err());
    let token = c.peers.get_mut(&1).unwrap().begin_read().unwrap();
    c.pump();
    assert!(c.peers.get_mut(&1).unwrap().poll_read(token).unwrap());
}

#[test]
fn every_complete_wal_prefix_recovers_only_committed_membership() {
    let mut c = Cluster::new();
    let mut states = vec![(0, c.peers[&1].membership())];
    c.write(1, 11);
    c.add_caught_up_learner();
    states.push((c.peers[&1].applied_index(), c.peers[&1].membership()));
    for change in [
        MembershipChange::Promote(4),
        MembershipChange::LeaveJoint,
        MembershipChange::Remove(3),
        MembershipChange::LeaveJoint,
    ] {
        c.change(1, change);
        states.push((c.peers[&1].applied_index(), c.peers[&1].membership()));
    }
    c.peers.remove(&1);
    let options = c.options(1);
    let bytes = std::fs::read(&options.wal_path).unwrap();
    let mut end = 0;
    let mut prefixes = 0;
    while end < bytes.len() {
        let length = u32::from_be_bytes(bytes[end + 4..end + 8].try_into().unwrap()) as usize;
        end += 24 + length;
        assert!(end <= bytes.len());
        std::fs::write(&options.wal_path, &bytes[..end]).unwrap();
        let mut peer =
            DurablePeer::open_with_membership(options.clone(), vec![1, 2, 3, 4, 5]).unwrap();
        let expected = &states
            .iter()
            .rev()
            .find(|(index, _)| *index <= peer.commit_index())
            .unwrap()
            .1;
        peer.process_ready(|_, _| Ok(())).unwrap();
        assert_eq!(&peer.membership(), expected);
        drop(peer);
        prefixes += 1;
    }
    assert!(prefixes > states.len());
    std::fs::write(&options.wal_path, bytes).unwrap();
}

#[test]
fn reopened_peer_replays_membership_before_processing_inputs() {
    let mut c = Cluster::new();
    c.write(1, 11);
    c.add_caught_up_learner();
    c.change(1, MembershipChange::Promote(4));
    c.change(1, MembershipChange::LeaveJoint);
    c.change(1, MembershipChange::Remove(1));
    c.change(1, MembershipChange::LeaveJoint);
    c.peers.remove(&1);
    let mut peer = DurablePeer::open_with_membership(c.options(1), vec![1, 2, 3, 4, 5]).unwrap();
    assert!(peer.campaign().is_err());
    assert!(peer.tick().is_err());
    assert!(peer
        .step(&[])
        .unwrap_err()
        .to_string()
        .contains("recover membership"));
    peer.process_ready(|_, _| Ok(())).unwrap();
    assert!(!peer.membership().voters.contains(&1));
    assert!(peer.campaign().is_err());
    peer.tick().unwrap();
}

#[test]
fn file_checkpoint_seeds_new_learner_and_survives_restart() {
    let mut c = Cluster::new();
    for value in 1..=16 {
        c.write(1, value);
    }
    c.change(1, MembershipChange::AddLearner(4));
    let bytes: Vec<u8> = c.values[&1]
        .borrow()
        .iter()
        .flat_map(|v| v.to_be_bytes())
        .collect();
    c.peers
        .get_mut(&1)
        .unwrap()
        .checkpoint_from_reader(&mut std::io::Cursor::new(&bytes), bytes.len() as u64)
        .unwrap();
    c.open(4);
    c.pump();
    for _ in 0..1000 {
        if *c.values[&4].borrow() == *c.values[&1].borrow() {
            break;
        }
        c.tick();
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert_eq!(*c.values[&4].borrow(), *c.values[&1].borrow());
    assert_eq!(c.peers[&4].membership().learners, vec![4]);
    c.change(1, MembershipChange::Promote(4));
    c.change(1, MembershipChange::LeaveJoint);
    c.write(1, 17);
    c.reopen_all();
    for peer in c.peers.values() {
        assert_eq!(peer.membership().voters, vec![1, 2, 3, 4]);
    }
    for values in c.values.values() {
        assert_eq!(*values.borrow(), (1..=17).collect::<Vec<_>>());
    }
}
