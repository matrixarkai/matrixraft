// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use std::time::Duration;

const MAX_GRANT: Duration = Duration::from_secs(1);
/// Voters start their grants when the request arrives, so theirs end slightly after
/// the leader's own. A handoff waits this long past the local grant.
const VOTER_EXPIRY_MARGIN: Duration = Duration::from_millis(250);
pub(super) const PACKET_VERSION: u32 = 9;

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Grant {
    #[prost(uint64, tag = "1")]
    from: u64,
    #[prost(uint64, tag = "2")]
    to: u64,
    #[prost(uint64, tag = "3")]
    term: u64,
    #[prost(uint64, tag = "4")]
    nonce: u64,
    #[prost(uint64, tag = "5")]
    hold_nanos: u64,
    #[prost(bool, tag = "6")]
    acknowledgment: bool,
    #[prost(uint64, repeated, tag = "7")]
    voters: Vec<u64>,
}

impl Grant {
    fn packet(&self, group: u64) -> PeerPacket {
        PeerPacket {
            to: self.to,
            bytes: Packet {
                version: PACKET_VERSION,
                group,
                message: self.encode_to_vec().into(),
            }
            .encode_to_vec(),
        }
    }
}

struct Acquisition {
    term: u64,
    nonce: u64,
    hold_nanos: u64,
    deadline: Duration,
    grants: BTreeSet<u64>,
    voters: Vec<u64>,
}

struct ConfirmedLease {
    term: u64,
    deadline: Duration,
}

pub(super) struct Fence {
    deadline: Option<Duration>,
    owner: Option<(u64, u64)>,
    marker_synced: bool,
    nonce: u64,
    acquisition: Option<Acquisition>,
    confirmed: Option<ConfirmedLease>,
    reply: Option<PeerPacket>,
    last_granted: Option<(u64, u64, u64)>,
    /// When the newest grant made or recovered here ends.
    grant_end: Option<Duration>,
    /// No new acquisition starts before this, so that a refused change can proceed.
    renewals_paused_until: Option<Duration>,
}

impl Fence {
    pub(super) fn recover(wal: &Path) -> Result<Self, RaftError> {
        let deadline = match std::fs::symlink_metadata(wal.with_extension("read-lease.grant")) {
            Ok(marker) if marker.is_file() => Some(
                boot_elapsed()?
                    .checked_add(MAX_GRANT)
                    .ok_or_else(|| invalid("read lease restart deadline exceeds clock bounds"))?,
            ),
            Ok(_) => return Err(invalid("read lease marker is not a regular file")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => return Err(storage_error(error)),
        };
        Ok(Self {
            deadline,
            grant_end: deadline,
            renewals_paused_until: None,
            owner: None,
            marker_synced: false,
            nonce: 0,
            acquisition: None,
            confirmed: None,
            reply: None,
            last_granted: None,
        })
    }

    pub(super) fn active(&mut self) -> Result<bool, RaftError> {
        if let Some(deadline) = self.deadline {
            if boot_elapsed()? < deadline {
                return Ok(true);
            }
            self.deadline = None;
        }
        Ok(false)
    }

    fn grant(&mut self, wal: &Path, owner: (u64, u64), hold: Duration) -> Result<bool, RaftError> {
        let active = self.active()?;
        if active && self.owner != Some(owner) {
            return Ok(false);
        }
        if !self.marker_synced {
            boot_elapsed()?;
            let marker = wal.with_extension("read-lease.grant");
            let file = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(false)
                .open(&marker)
                .map_err(storage_error)?;
            file.sync_all().map_err(storage_error)?;
            let directory = marker
                .parent()
                .filter(|path| !path.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            File::open(directory)
                .and_then(|file| file.sync_all())
                .map_err(storage_error)?;
            self.marker_synced = true;
        }
        let deadline = boot_elapsed()?
            .checked_add(hold)
            .ok_or_else(|| invalid("read lease grant exceeds clock bounds"))?;
        self.deadline = Some(if active {
            self.deadline.unwrap().max(deadline)
        } else {
            deadline
        });
        self.grant_end = self.deadline;
        self.owner = Some(owner);
        Ok(true)
    }

    pub(super) fn has_reply(&self) -> bool {
        self.reply.is_some()
    }

    pub(super) fn take_reply(&mut self) -> Option<PeerPacket> {
        self.reply.take()
    }

    pub(super) fn blocks_membership_change(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| boot_elapsed().map_or(true, |now| now < deadline))
    }

    /// Whether a voter may still hold a grant that would make it ignore a handoff.
    pub(super) fn blocks_handoff(&self) -> Result<bool, RaftError> {
        let Some(end) = self.grant_end else {
            return Ok(false);
        };
        Ok(boot_elapsed()? < end.saturating_add(VOTER_EXPIRY_MARGIN))
    }

    /// Stop renewing so that the outstanding grants run out. The confirmed lease
    /// keeps serving reads until its own deadline, which the grants still cover.
    /// The pause outlasts the grant long enough for the caller to try again.
    pub(super) fn pause_renewals(&mut self) {
        self.acquisition = None;
        self.renewals_paused_until = self.grant_end.map(|end| end.saturating_add(MAX_GRANT));
    }

    pub(super) fn resume_renewals(&mut self) {
        self.renewals_paused_until = None;
    }

    fn renewals_paused(&self) -> Result<bool, RaftError> {
        let Some(until) = self.renewals_paused_until else {
            return Ok(false);
        };
        Ok(boot_elapsed()? < until)
    }

    pub(super) fn invalidate_acquisition(&mut self) {
        self.acquisition = None;
        self.confirmed = None;
    }

    fn confirm_acquisition(&mut self, now: Duration) {
        let Some(pending) = &self.acquisition else {
            return;
        };
        if now >= pending.deadline || pending.grants.len() <= pending.voters.len() / 2 {
            return;
        }
        let pending = self.acquisition.take().unwrap();
        let deadline = self
            .confirmed
            .as_ref()
            .filter(|lease| lease.term == pending.term)
            .map_or(pending.deadline, |lease| {
                lease.deadline.max(pending.deadline)
            });
        self.confirmed = Some(ConfirmedLease {
            term: pending.term,
            deadline,
        });
    }
}

impl DurablePeer {
    fn stable_read_lease_voters(&self) -> Result<Option<Vec<u64>>, RaftError> {
        let conf = self
            .store
            .initial_state()
            .map_err(storage_error)?
            .conf_state;
        if !conf.voters_outgoing.is_empty()
            || self.raw.raft.pending_conf_index > self.applied_index()
        {
            return Ok(None);
        }
        let mut voters = conf.voters;
        voters.sort_unstable();
        Ok(Some(voters))
    }

    /// Start a lease acquisition and return the grant requests to send to peers.
    /// Only enable this on hosts with suspend-aware elapsed clocks whose rates
    /// stay within one quarter of real time, including across VM pauses.
    pub fn begin_read_lease(&mut self, hold: Duration) -> Result<Vec<PeerPacket>, RaftError> {
        self.healthy()?;
        self.membership_recovered()?;
        let voters = self
            .stable_read_lease_voters()?
            .ok_or_else(|| invalid("read lease requires a stable voter configuration"))?;
        if !self.is_leader()
            || self.local_witness()
            || self.raw.raft.lead_transferee.is_some()
            || self.drain_through.is_some()
            || !self.raw.raft.commit_to_current_term()
            || self.applied_index() < self.commit_index()
        {
            return Err(invalid(
                "read lease requires stable current-term leadership",
            ));
        }
        if hold < Duration::from_millis(1) || hold > MAX_GRANT {
            return Err(invalid("read lease hold exceeds supported bounds"));
        }
        if self.read_lease_fence.renewals_paused()? {
            return Err(busy(
                "read lease renewal is paused for a leadership transfer or membership change",
            ));
        }
        let term = self.term();
        let node = self.options.node_id;
        if !voters.contains(&node) {
            return Err(invalid("read lease leader must be a voter"));
        }
        let elapsed = boot_elapsed()?;
        let fence = &mut self.read_lease_fence;
        let nonce = fence
            .nonce
            .checked_add(1)
            .ok_or_else(|| invalid("read lease sequence exhausted"))?;
        if !fence.grant(&self.options.wal_path, (term, node), hold)? {
            return Err(invalid("local voter is fenced for another leader"));
        }
        fence.nonce = nonce;
        let hold_nanos = hold.as_nanos() as u64;
        fence.acquisition = Some(Acquisition {
            term,
            nonce,
            hold_nanos,
            deadline: elapsed
                .checked_add(hold / 2)
                .ok_or_else(|| invalid("read lease deadline exceeds clock bounds"))?,
            grants: BTreeSet::from([node]),
            voters: voters.clone(),
        });
        fence.confirm_acquisition(boot_elapsed()?);
        let mut packets: Vec<_> = voters
            .iter()
            .copied()
            .filter(|&to| to != node)
            .map(|to| {
                Grant {
                    from: node,
                    to,
                    term,
                    nonce,
                    hold_nanos,
                    acknowledgment: false,
                    voters: voters.clone(),
                }
                .packet(self.options.group_id)
            })
            .collect();
        self.wrap_witness_packets(&mut packets)?;
        Ok(packets)
    }

    /// Return the current applied read fence if the lease still covers this term.
    pub fn read_lease_position(&self) -> Result<Option<LogId>, RaftError> {
        self.healthy()?;
        let Some(lease) = &self.read_lease_fence.confirmed else {
            return Ok(None);
        };
        let term = self.term();
        let index = self.commit_index();
        if !self.is_leader()
            || self.raw.raft.lead_transferee.is_some()
            || self.drain_through.is_some()
            || lease.term != term
            || boot_elapsed()? >= lease.deadline
            || self.applied_index() < index
        {
            return Ok(None);
        }
        Ok(Some(LogId { term, index }))
    }

    pub(super) fn step_read_lease(&mut self, bytes: &[u8]) -> Result<(), RaftError> {
        if bytes.len() > LIMIT {
            return Err(invalid("read lease packet exceeds size limit"));
        }
        let message = Grant::decode(bytes).map_err(invalid)?;
        if message.to != self.options.node_id
            || message.from == message.to
            || message.nonce == 0
            || message.hold_nanos < 1_000_000
            || u128::from(message.hold_nanos) > MAX_GRANT.as_nanos()
        {
            return Err(invalid("invalid read lease packet"));
        }
        if message.term != self.term() {
            return Ok(());
        }
        if message.acknowledgment {
            if self.is_leader() {
                let now = boot_elapsed()?;
                if let Some(lease) = &mut self.read_lease_fence.acquisition {
                    if lease.term == message.term
                        && lease.nonce == message.nonce
                        && lease.hold_nanos == message.hold_nanos
                        && lease.voters == message.voters
                        && lease.voters.contains(&message.from)
                        && now < lease.deadline
                    {
                        lease.grants.insert(message.from);
                        self.read_lease_fence.confirm_acquisition(now);
                    }
                }
            }
        } else if self.raw.raft.state == StateRole::Follower
            && self.leader_id() == Some(message.from)
            && !self.witness_node(message.from)
            && self.drain_through.is_none()
            && self.stable_read_lease_voters()?.is_some_and(|voters| {
                voters == message.voters
                    && voters.contains(&message.from)
                    && voters.contains(&message.to)
            })
            && !self
                .read_lease_fence
                .last_granted
                .is_some_and(|(term, from, nonce)| {
                    (term, from) == (message.term, message.from) && nonce >= message.nonce
                })
            && self.read_lease_fence.grant(
                &self.options.wal_path,
                (message.term, message.from),
                Duration::from_nanos(message.hold_nanos),
            )?
        {
            self.read_lease_fence.last_granted = Some((message.term, message.from, message.nonce));
            let mut reply = Grant {
                from: message.to,
                to: message.from,
                acknowledgment: true,
                ..message
            }
            .packet(self.options.group_id);
            self.wrap_witness_packets(std::slice::from_mut(&mut reply))?;
            self.read_lease_fence.reply = Some(reply);
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn boot_elapsed() -> Result<Duration, RaftError> {
    use rustix::time::{clock_gettime, ClockId};
    let now = clock_gettime(ClockId::Boottime);
    let seconds = u64::try_from(now.tv_sec).map_err(storage_error)?;
    let nanos = u32::try_from(now.tv_nsec).map_err(storage_error)?;
    if nanos >= 1_000_000_000 {
        return Err(invalid("invalid elapsed read lease clock"));
    }
    Ok(Duration::new(seconds, nanos))
}

#[cfg(not(target_os = "linux"))]
fn boot_elapsed() -> Result<Duration, RaftError> {
    Err(invalid(
        "read lease recovery requires a suspend-aware clock",
    ))
}
