// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
#![cfg(feature = "peer-runtime")]
//! A full admission budget is a retryable refusal, distinct from a malformed
//! request. Hosts retry the first and report the second.
use matrixraft::{
    peer_runtime::{DurablePeer, PeerOptions, PeerTuning},
    RaftError,
};

fn leader(tuning: PeerTuning) -> (tempfile::TempDir, DurablePeer) {
    let directory = tempfile::tempdir().unwrap();
    let options = PeerOptions {
        group_id: 5,
        node_id: 1,
        voters: vec![1],
        wal_path: directory.path().join("peer.wal"),
    };
    let mut peer = DurablePeer::open_with_tuning(options, tuning).unwrap();
    peer.campaign().unwrap();
    peer.process_ready(|_, _| Ok(())).unwrap();
    assert!(peer.is_leader());
    (directory, peer)
}

#[test]
fn a_full_read_budget_is_busy_not_invalid() {
    let (_directory, mut peer) = leader(PeerTuning::default());
    let _held = peer.begin_read().unwrap();
    assert!(matches!(peer.begin_read(), Err(RaftError::Busy(_))));
}

#[test]
fn a_full_receipt_budget_is_busy_not_invalid() {
    let (_directory, mut peer) = leader(PeerTuning {
        max_pending_proposal_receipts: Some(1),
        ..PeerTuning::default()
    });
    let _first = peer.propose_tracked(vec![1], None).unwrap();
    let second = peer.propose_tracked(vec![2], None);
    assert!(matches!(second, Err(RaftError::Busy(_))), "{second:?}");
}

#[test]
fn a_malformed_proposal_is_still_invalid() {
    let (_directory, mut peer) = leader(PeerTuning::default());
    assert!(matches!(
        peer.propose(Vec::new()),
        Err(RaftError::InvalidRequest(_))
    ));
}

#[test]
fn a_full_uncommitted_budget_is_busy_until_entries_commit() {
    let (_directory, mut peer) = leader(PeerTuning::default());
    let payload = vec![7u8; 3 * 1024 * 1024];
    peer.propose(payload.clone()).unwrap();
    let second = peer.propose(payload.clone());
    assert!(matches!(second, Err(RaftError::Busy(_))), "{second:?}");
    peer.process_ready(|_, _| Ok(())).unwrap();
    peer.propose(payload).unwrap();
}
