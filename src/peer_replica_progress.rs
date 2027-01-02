// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::*;

/// How the leader is currently sending to a replica.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerReplicaState {
    /// Looking for the last position both logs agree on.
    Probing,
    /// Sending entries as they arrive.
    Replicating,
    /// Waiting for the replica to receive a checkpoint.
    Snapshot,
}

/// The leader's view of one other member.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PeerReplicaProgress {
    pub node_id: u64,
    pub learner: bool,
    pub witness: bool,
    pub state: PeerReplicaState,
    /// Highest log position this replica is known to hold.
    pub matched: u64,
    /// Log entries the leader holds beyond `matched`.
    pub lag: u64,
    /// Whether the replica has answered within the configured inactivity window,
    /// or, without one, since the last leader quorum check.
    pub recently_active: bool,
}

impl DurablePeer {
    /// Progress of every other member, ordered by node id. Empty unless this peer
    /// leads: only the leader tracks it.
    pub fn replica_progress(&self) -> Result<Vec<PeerReplicaProgress>, RaftError> {
        self.healthy()?;
        if !self.is_leader() {
            return Ok(Vec::new());
        }
        let last = self.raw.raft.raft_log.last_index();
        let membership = self.membership();
        let mut replicas: Vec<_> = self
            .raw
            .raft
            .prs()
            .iter()
            .filter(|(&id, _)| id != self.node_id())
            .map(|(&id, progress)| PeerReplicaProgress {
                node_id: id,
                learner: membership.learners.contains(&id),
                witness: self.witness_node(id),
                state: match progress.state {
                    raft_core::ProgressState::Probe => PeerReplicaState::Probing,
                    raft_core::ProgressState::Replicate => PeerReplicaState::Replicating,
                    raft_core::ProgressState::Snapshot => PeerReplicaState::Snapshot,
                },
                matched: progress.matched,
                lag: last.saturating_sub(progress.matched),
                recently_active: self.replica_recent(id, true, progress.recent_active),
            })
            .collect();
        replicas.sort_unstable_by_key(|replica| replica.node_id);
        Ok(replicas)
    }
}
