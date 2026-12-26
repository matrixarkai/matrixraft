// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

// in-process cluster runtime and consensus behavior.
// Split from src/lib.rs to keep the crate facade small and focused.

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RaftError {
    #[error("configuration error: {0}")]
    Config(String),
    #[error("node {0} not found")]
    NodeNotFound(NodeId),
    #[error("no leader is available")]
    NoLeader,
    #[error("node {0} is not the leader")]
    NotLeader(NodeId),
    #[error("invalid request: {0}")]
    InvalidRequest(String),
    /// The request was well formed but a bounded resource is full. Retrying
    /// after the peer makes progress can succeed; it does not change the log.
    #[error("busy: {0}")]
    Busy(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("storage error: {0}")]
    Storage(String),
}

impl From<ConfigError> for RaftError {
    fn from(error: ConfigError) -> Self {
        Self::Config(error.to_string())
    }
}

const INLINE_QUORUM_CANDIDATES: usize = 16;
const NODE_ID_CHUNK: usize = 16;
type NonZeroLogIndex = std::num::NonZeroU64;

/// A map that costs one pointer while empty and retains the ordinary map wire
/// shape. Most clusters never enter snapshot installation, reorder buffering,
/// or an election response round, so their transient maps should not occupy
/// inline space for the lifetime of every hosted group.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SparseMap<K, V> {
    // The box is deliberate: Option<BTreeMap<_, _>> is still 24 bytes because
    // the map has no spare niche, while an optional box is one pointer.
    #[allow(clippy::box_collection)]
    inner: Option<Box<BTreeMap<K, V>>>,
}

impl<K, V> Default for SparseMap<K, V> {
    fn default() -> Self {
        Self { inner: None }
    }
}

impl<K: Ord, V> SparseMap<K, V> {
    fn clear(&mut self) {
        self.inner = None;
    }

    fn get(&self, key: &K) -> Option<&V> {
        self.inner.as_deref()?.get(key)
    }

    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.inner.as_deref_mut()?.get_mut(key)
    }

    fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.inner
            .get_or_insert_with(|| Box::new(BTreeMap::new()))
            .insert(key, value)
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        let map = self.inner.as_deref_mut()?;
        let removed = map.remove(key);
        if map.is_empty() {
            self.inner = None;
        }
        removed
    }

    fn entry(&mut self, key: K) -> std::collections::btree_map::Entry<'_, K, V> {
        self.inner
            .get_or_insert_with(|| Box::new(BTreeMap::new()))
            .entry(key)
    }

    fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.inner.iter().flat_map(|map| map.iter())
    }

    fn values(&self) -> impl Iterator<Item = &V> {
        self.inner.iter().flat_map(|map| map.values())
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.inner.iter_mut().flat_map(|map| map.values_mut())
    }
}

impl<K, V> Serialize for SparseMap<K, V>
where
    K: Ord + Serialize,
    V: Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self.inner.as_deref() {
            Some(map) => map.serialize(serializer),
            None => BTreeMap::<K, V>::new().serialize(serializer),
        }
    }
}

impl<'de, K, V> Deserialize<'de> for SparseMap<K, V>
where
    K: Ord + Deserialize<'de>,
    V: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let map = BTreeMap::deserialize(deserializer)?;
        Ok(Self {
            inner: (!map.is_empty()).then(|| Box::new(map)),
        })
    }
}

/// A sorted map for small, always-populated directories.
///
/// Replication groups normally have only a handful of peers. A tree node
/// reserves room for several entries even when a group has one, while this
/// representation retains exactly one key and value per peer. Point access
/// remains logarithmic and iteration remains ordered.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CompactMap<K, V> {
    entries: Vec<(K, V)>,
}

impl<K, V> Default for CompactMap<K, V> {
    fn default() -> Self {
        Self {
            entries: Vec::new(),
        }
    }
}

impl<K: Ord, V> CompactMap<K, V> {
    fn from_sorted_iter(iter: impl IntoIterator<Item = (K, V)>) -> Self {
        let entries: Vec<_> = iter.into_iter().collect();
        debug_assert!(entries.windows(2).all(|pair| pair[0].0 < pair[1].0));
        Self { entries }
    }

    fn position(&self, key: &K) -> Result<usize, usize> {
        self.entries
            .binary_search_by(|(candidate, _)| candidate.cmp(key))
    }

    fn get(&self, key: &K) -> Option<&V> {
        self.position(key)
            .ok()
            .map(|index| &self.entries[index].1)
    }

    fn contains_key(&self, key: &K) -> bool {
        self.position(key).is_ok()
    }

    fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        self.position(key)
            .ok()
            .map(|index| &mut self.entries[index].1)
    }

    fn insert(&mut self, key: K, value: V) -> Option<V> {
        match self.position(&key) {
            Ok(index) => Some(std::mem::replace(&mut self.entries[index].1, value)),
            Err(index) => {
                self.entries.insert(index, (key, value));
                None
            }
        }
    }

    fn remove(&mut self, key: &K) -> Option<V> {
        self.position(key)
            .ok()
            .map(|index| self.entries.remove(index).1)
    }

    fn get_or_insert_with(&mut self, key: K, create: impl FnOnce() -> V) -> &mut V {
        let index = match self.position(&key) {
            Ok(index) => index,
            Err(index) => {
                self.entries.insert(index, (key, create()));
                index
            }
        };
        &mut self.entries[index].1
    }

    fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.entries.iter().map(|(key, value)| (key, value))
    }

    fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries.iter().map(|(key, _)| key)
    }

    fn values(&self) -> impl Iterator<Item = &V> {
        self.entries.iter().map(|(_, value)| value)
    }

    fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut V)> {
        self.entries
            .iter_mut()
            .map(|(key, value)| (&*key, value))
    }

    fn range(
        &self,
        bounds: (std::ops::Bound<K>, std::ops::Bound<K>),
    ) -> impl Iterator<Item = (&K, &V)> {
        let start = match &bounds.0 {
            std::ops::Bound::Included(start) =>
                self.entries.partition_point(|(key, _)| key < start),
            std::ops::Bound::Excluded(start) =>
                self.entries.partition_point(|(key, _)| key <= start),
            std::ops::Bound::Unbounded => 0,
        };
        let end = match &bounds.1 {
            std::ops::Bound::Included(end) =>
                self.entries.partition_point(|(key, _)| key <= end),
            std::ops::Bound::Excluded(end) =>
                self.entries.partition_point(|(key, _)| key < end),
            std::ops::Bound::Unbounded => self.entries.len(),
        };
        self.entries[start.min(end)..end]
            .iter()
            .map(|(key, value)| (key, value))
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.entries.iter_mut().map(|(_, value)| value)
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

impl<K: Ord, V> std::ops::Index<&K> for CompactMap<K, V> {
    type Output = V;

    fn index(&self, key: &K) -> &Self::Output {
        self.get(key).expect("compact map key is absent")
    }
}

impl<K, V> Serialize for CompactMap<K, V>
where
    K: Serialize,
    V: Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use serde::ser::SerializeMap;

        let mut map = serializer.serialize_map(Some(self.entries.len()))?;
        for (key, value) in &self.entries {
            map.serialize_entry(key, value)?;
        }
        map.end()
    }
}

impl<'de, K, V> Deserialize<'de> for CompactMap<K, V>
where
    K: Ord + Deserialize<'de>,
    V: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let map = BTreeMap::deserialize(deserializer)?;
        Ok(Self {
            entries: map.into_iter().collect(),
        })
    }
}

/// A vector that keeps the ordinary sequence wire shape while empty state costs
/// one pointer. Runtime histories are usually never populated, so retaining a
/// three-word `Vec` in every group is avoidable steady-state width.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SparseVec<T> {
    #[allow(clippy::box_collection)]
    inner: Option<Box<Vec<T>>>,
}

impl<T> Default for SparseVec<T> {
    fn default() -> Self {
        Self { inner: None }
    }
}

impl<T> SparseVec<T> {
    fn push(&mut self, value: T) {
        self.inner
            .get_or_insert_with(|| Box::new(Vec::new()))
            .push(value);
    }

    fn push_bounded(&mut self, value: T, limit: usize) {
        let retained = self.inner.get_or_insert_with(|| Box::new(Vec::new()));
        if retained.len() >= limit {
            retained.remove(0);
        }
        retained.push(value);
    }

    fn last_mut(&mut self) -> Option<&mut T> {
        self.inner.as_deref_mut()?.last_mut()
    }

    fn as_slice(&self) -> &[T] {
        self.inner.as_deref().map_or(&[], Vec::as_slice)
    }
}

impl<T> std::ops::Deref for SparseVec<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl<T: Serialize> Serialize for SparseVec<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.as_slice().serialize(serializer)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for SparseVec<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let values = Vec::deserialize(deserializer)?;
        Ok(Self {
            inner: (!values.is_empty()).then(|| Box::new(values)),
        })
    }
}

/// The set counterpart to [`SparseVec`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct SparseSet<T> {
    #[allow(clippy::box_collection)]
    inner: Option<Box<BTreeSet<T>>>,
}

impl<T> Default for SparseSet<T> {
    fn default() -> Self {
        Self { inner: None }
    }
}

impl<T: Ord> SparseSet<T> {
    fn insert(&mut self, value: T) -> bool {
        self.inner
            .get_or_insert_with(|| Box::new(BTreeSet::new()))
            .insert(value)
    }

    fn retain(&mut self, keep: impl FnMut(&T) -> bool) {
        let Some(values) = self.inner.as_deref_mut() else {
            return;
        };
        values.retain(keep);
        if values.is_empty() {
            self.inner = None;
        }
    }

    fn iter(&self) -> impl DoubleEndedIterator<Item = &T> {
        self.inner.iter().flat_map(|values| values.iter())
    }
}

impl<T> Serialize for SparseSet<T>
where
    T: Ord + Serialize,
{
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self.inner.as_deref() {
            Some(values) => values.serialize(serializer),
            None => BTreeSet::<T>::new().serialize(serializer),
        }
    }
}

impl<'de, T> Deserialize<'de> for SparseSet<T>
where
    T: Ord + Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let values = BTreeSet::deserialize(deserializer)?;
        Ok(Self {
            inner: (!values.is_empty()).then(|| Box::new(values)),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct Node {
    replica_role: ReplicaRole,
    raft_role: StateRole,
    hard_state: HardState,
    /// Entries are shared, not copied per node.
    ///
    /// A `RaftCluster` models every node of a group in one object, so a
    /// proposal used to clone the whole entry -- payload included -- into each
    /// node's log. Memory then grew with the group: measured at exactly 7x the
    /// logical data for a seven-node group. An entry is immutable once
    /// appended (conflict handling truncates, it never edits), so the nodes can
    /// share one allocation behind an `Arc`.
    log: Vec<Arc<LogEntry>>,
    // Running total of `log` payload bytes. Maintained by every log mutation so
    // that the admission checks on the propose path do not sum the log.
    #[serde(default)]
    retained_log_bytes: u64,
    /// Snapshot metadata is absent until this replica installs or publishes a
    /// snapshot. Keep the cold 96-byte value behind one pointer so a fresh
    /// replica does not retain its full width.
    #[serde(default, with = "installed_snapshot_metadata")]
    installed_snapshot: Option<Box<SnapshotTriggerState>>,
    commit_index: LogIndex,
    applied_index: LogIndex,
    safety_applied_index: LogIndex,
    // A rejection asks for the next log position, so zero is never a value.
    // Keep the optional recovery floor in one word through the nonzero niche.
    rejected_apply_index: Option<std::num::NonZeroU64>,
    witness_ack_index: LogIndex,
    healthy: bool,
    liveness_elapsed_ms: u64,
    auto_promote: bool,
    auto_promote_state: LearnerAutoPromoteState,
}

#[cfg(target_pointer_width = "64")]
const _: () = {
    assert!(std::mem::size_of::<SnapshotMetadata>() <= 96);
    assert!(std::mem::size_of::<Node>() <= 144);
};

impl Node {
    fn new(replica_role: ReplicaRole, auto_promote: bool) -> Self {
        Self {
            replica_role,
            raft_role: if replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            },
            hard_state: HardState {
                current_term: 0,
                voted_for: None,
                committed: None,
            },
            log: Vec::new(),
            retained_log_bytes: 0,
            installed_snapshot: None,
            commit_index: 0,
            applied_index: 0,
            safety_applied_index: 0,
            rejected_apply_index: None,
            witness_ack_index: 0,
            healthy: true,
            liveness_elapsed_ms: 0,
            auto_promote: replica_role == ReplicaRole::Learner && auto_promote,
            auto_promote_state: LearnerAutoPromoteState::Stop,
        }
    }

    fn match_index(&self) -> LogIndex {
        if self.replica_role == ReplicaRole::Witness {
            return self.witness_ack_index;
        }
        let log_index = self
            .log
            .last()
            .map(|entry| entry.log_id.index)
            .unwrap_or_default();
        let snapshot_index = self
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_log_id.index)
            .unwrap_or_default();
        log_index.max(snapshot_index)
    }

    /// Slot holding `log_index`, or `None` when the index is outside the
    /// retained log.
    ///
    /// `log` is ordered by index, so a contiguous log answers by subtracting
    /// the first retained index. The binary search only runs if a gap ever puts
    /// the entry somewhere other than its arithmetic slot.
    fn log_position(&self, log_index: LogIndex) -> Option<usize> {
        let first_index = self.log.first()?.log_id.index;
        let offset = log_index.checked_sub(first_index)? as usize;
        if self.log.get(offset).map(|entry| entry.log_id.index) == Some(log_index) {
            return Some(offset);
        }
        self.log
            .binary_search_by(|entry| entry.log_id.index.cmp(&log_index))
            .ok()
    }

    /// Slot of the first entry at or after `log_index`, or `None` when every
    /// retained entry is below it.
    fn log_position_at_or_after(&self, log_index: LogIndex) -> Option<usize> {
        if self
            .log
            .last()
            .is_none_or(|last| last.log_id.index < log_index)
        {
            return None;
        }
        Some(
            self.log
                .partition_point(|entry| entry.log_id.index < log_index),
        )
    }

    fn truncate_log_at(&mut self, position: usize) {
        let released: u64 = self.log[position..]
            .iter()
            .map(|entry| entry.payload.len() as u64)
            .sum();
        self.retained_log_bytes = self.retained_log_bytes.saturating_sub(released);
        self.log.truncate(position);
    }

    /// Drops every retained entry at or below `log_index` and reports how many
    /// went away.
    fn discard_log_through(&mut self, log_index: LogIndex) -> usize {
        let cut = self
            .log
            .partition_point(|entry| entry.log_id.index <= log_index);
        if cut == 0 {
            return 0;
        }
        let released: u64 = self.log[..cut]
            .iter()
            .map(|entry| entry.payload.len() as u64)
            .sum();
        self.retained_log_bytes = self.retained_log_bytes.saturating_sub(released);
        self.log.drain(..cut);
        cut
    }

    fn set_log(&mut self, log: Vec<LogEntry>) {
        self.retained_log_bytes = log.iter().map(|entry| entry.payload.len() as u64).sum();
        self.log = log.into_iter().map(Arc::new).collect();
    }

    /// The log as owned entries, for callers that hand it to something outside
    /// the cluster. This copies every payload, so it is for record-building and
    /// RPC construction rather than anything on the propose path.
    fn log_entries(&self) -> Vec<LogEntry> {
        self.log.iter().map(|entry| (**entry).clone()).collect()
    }

    fn log_entries_from(&self, position: usize) -> Vec<LogEntry> {
        self.log[position..]
            .iter()
            .map(|entry| (**entry).clone())
            .collect()
    }

    fn log_term_at(&self, log_index: LogIndex) -> Option<Term> {
        if log_index == 0 {
            return Some(0);
        }
        if let Some(snapshot) = &self.installed_snapshot {
            if snapshot.last_log_id.index == log_index {
                return Some(snapshot.last_log_id.term);
            }
        }
        self.log_position(log_index)
            .map(|position| self.log[position].log_id.term)
    }

    fn is_fresh_candidate_log(&self, candidate_last_log_id: Option<&LogId>) -> bool {
        let candidate = candidate_last_log_id
            .cloned()
            .unwrap_or(LogId { term: 0, index: 0 });
        let local_index = self.match_index();
        let local_term = self.log_term_at(local_index).unwrap_or_default();
        candidate.term > local_term
            || (candidate.term == local_term && candidate.index >= local_index)
    }

    /// Appends a shared entry. Callers appending the same entry to several
    /// nodes should build one `Arc` and hand each node a clone of the handle.
    fn append_entry(&mut self, entry: Arc<LogEntry>) {
        // An entry past the tail cannot collide with a retained index, so the
        // steady-state append never looks at the rest of the log.
        let extends_tail = self
            .log
            .last()
            .is_none_or(|last| last.log_id.index < entry.log_id.index);
        if !extends_tail {
            if let Some(position) = self.log_position(entry.log_id.index) {
                // An entry already present with the SAME term IS that entry, so a duplicate or
                // reordered append is a no-op. Truncating on the bare index collision would drop
                // every entry after it, which for a committed suffix is data loss.
                if self.log[position].log_id.term == entry.log_id.term {
                    return;
                }
                // A DIFFERENT term at or below the commit point would overwrite an entry the
                // group has committed, which Raft forbids. The conflict index a follower answers
                // a mismatching append with is already floored at the commit point; this refuses
                // the same thing at the site that would do the damage, so a producer that does
                // not go through that path -- a reordered replay, a peer with a stale next index
                // -- cannot reach past the floor either.
                if entry.log_id.index <= self.commit_index {
                    return;
                }
                self.truncate_log_at(position);
            }
        }
        self.retained_log_bytes = self
            .retained_log_bytes
            .saturating_add(entry.payload.len() as u64);
        self.log.push(entry);
    }

    fn truncate_log_from(&mut self, log_index: LogIndex) {
        // Never cut at or below the commit point. Committed entries are not the caller's to
        // remove, and none of `commit_index`, `applied_index` or `safety_applied_index` is rewound
        // here -- so a cut below them would leave this node reporting as applied an index whose
        // entry it no longer holds. Wholesale replacement after a snapshot goes through `set_log`,
        // which resets those cursors with the log.
        if log_index <= self.commit_index {
            return;
        }
        if let Some(position) = self.log_position_at_or_after(log_index) {
            self.truncate_log_at(position);
        }
    }

    fn conflict_next_index(&self, prev_index: LogIndex) -> LogIndex {
        let local_last_index = self.match_index();
        if prev_index > local_last_index {
            return local_last_index.saturating_add(1);
        }
        let Some(conflict_term) = self.log_term_at(prev_index) else {
            return local_last_index.saturating_add(1);
        };
        let mut index = prev_index;
        while index > self.commit_index {
            if self.log_term_at(index) != Some(conflict_term) {
                return index.saturating_add(1);
            }
            index = index.saturating_sub(1);
        }
        self.commit_index.saturating_add(1)
    }

    fn acknowledge_witness_index(&mut self, log_index: LogIndex) {
        if self.replica_role == ReplicaRole::Witness {
            self.witness_ack_index = self.witness_ack_index.max(log_index);
        }
    }

    /// A witness stores a rewritten entry -- `is_command` cleared, and the
    /// payload dropped unless preserved -- so it cannot share the caller's
    /// allocation and gets its own.
    fn append_witness_entry(&mut self, entry: &LogEntry, preserve_payload: bool) {
        self.acknowledge_witness_index(entry.log_id.index);
        let stored = LogEntry {
            log_id: entry.log_id.clone(),
            payload: if preserve_payload {
                entry.payload.clone()
            } else {
                Vec::new()
            },
            is_command: false,
        };
        self.append_entry(Arc::new(stored));
    }

    fn advance_commit(&mut self, commit_index: LogIndex) {
        self.commit_index = self.commit_index.max(commit_index.min(self.match_index()));
        if (self.replica_role.can_serve_data() || self.replica_role == ReplicaRole::Witness)
            && self.rejected_apply_index.is_none()
        {
            let has_inflight_apply = self.safety_applied_index < self.applied_index;
            self.applied_index = self.applied_index.max(self.commit_index);
            if !has_inflight_apply {
                self.safety_applied_index = self.safety_applied_index.max(self.applied_index);
            }
        }
        let committed_term = self
            .log_term_at(self.commit_index)
            .unwrap_or(self.hard_state.current_term);
        self.hard_state.committed = (self.commit_index > 0).then_some(LogId {
            term: committed_term,
            index: self.commit_index,
        });
    }

    fn rejected_apply_index(&self) -> Option<LogIndex> {
        self.rejected_apply_index
            .map(std::num::NonZeroU64::get)
    }

    fn install_snapshot(&mut self, snapshot: RaftSnapshot) {
        let snapshot_index = snapshot.meta.last_log_id.index;
        let snapshot_log_id = snapshot.meta.last_log_id.clone();
        self.installed_snapshot = Some(stored_snapshot_metadata(snapshot.meta));
        self.discard_log_through(snapshot_index);
        if self.replica_role == ReplicaRole::Witness {
            self.witness_ack_index = self.witness_ack_index.max(snapshot_index);
        }
        self.commit_index = self.commit_index.max(snapshot_index);
        if self
            .rejected_apply_index
            .is_some_and(|required| required.get() <= snapshot_index)
        {
            self.rejected_apply_index = None;
        }
        if self.replica_role.can_serve_data() {
            self.applied_index = self.applied_index.max(snapshot_index);
            self.safety_applied_index = self.safety_applied_index.max(snapshot_index);
        }
        self.hard_state.committed = Some(snapshot_log_id);
    }

    fn compact_log_through(&mut self, log_index: LogIndex) -> u64 {
        let safe_compaction_index = if self.replica_role.can_serve_data() {
            self.safety_applied_index
        } else {
            self.commit_index
        };
        let log_index = log_index.min(safe_compaction_index);
        self.discard_log_through(log_index) as u64
    }

    fn retained_log_bytes(&self) -> u64 {
        self.retained_log_bytes
    }

    /// Payload bytes at or below the applied frontier that remain in the log.
    ///
    /// The running total covers the whole log. Subtracting the unapplied tail
    /// makes the fully applied steady state O(1), while a node with work in
    /// flight pays only for that bounded tail.
    fn retained_applied_log_bytes(&self) -> u64 {
        let first_unapplied = self
            .log
            .partition_point(|entry| entry.log_id.index <= self.applied_index);
        let unapplied_bytes = self.log[first_unapplied..]
            .iter()
            .map(|entry| entry.payload.len() as u64)
            .fold(0_u64, u64::saturating_add);
        self.retained_log_bytes.saturating_sub(unapplied_bytes)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotTriggerState {
    pub meta: SnapshotMetadata,
    pub elapsed_ticks: u64,
    pub timeout_ticks: u64,
    pub timed_out: bool,
}

impl std::ops::Deref for SnapshotTriggerState {
    type Target = SnapshotMetadata;

    fn deref(&self) -> &Self::Target {
        &self.meta
    }
}

fn stored_snapshot_metadata(meta: SnapshotMetadata) -> Box<SnapshotTriggerState> {
    Box::new(SnapshotTriggerState {
        meta,
        elapsed_ticks: 0,
        timeout_ticks: 0,
        timed_out: false,
    })
}

mod nodes_with_ids {
    use super::{CompactMap, Node, NodeId};
    use serde::de::Error as _;
    use serde::ser::SerializeMap;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    #[derive(Serialize)]
    struct NodeWithId<'a> {
        id: NodeId,
        #[serde(flatten)]
        node: &'a Node,
    }

    #[derive(Deserialize)]
    struct OwnedNodeWithId {
        id: NodeId,
        #[serde(flatten)]
        node: Node,
    }

    pub fn serialize<S>(
        nodes: &CompactMap<NodeId, Box<Node>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut map = serializer.serialize_map(Some(nodes.len()))?;
        for (node_id, node) in nodes.iter() {
            map.serialize_entry(
                node_id,
                &NodeWithId {
                    id: *node_id,
                    node: node.as_ref(),
                },
            )?;
        }
        map.end()
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<CompactMap<NodeId, Box<Node>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let encoded = BTreeMap::<NodeId, OwnedNodeWithId>::deserialize(deserializer)?;
        let mut nodes = CompactMap::default();
        for (node_id, encoded_node) in encoded {
            if encoded_node.id != node_id {
                return Err(D::Error::custom(format!(
                    "node id {} does not match directory key {node_id}",
                    encoded_node.id
                )));
            }
            nodes.insert(node_id, Box::new(encoded_node.node));
        }
        Ok(nodes)
    }
}

mod installed_snapshot_metadata {
    use super::{stored_snapshot_metadata, SnapshotMetadata, SnapshotTriggerState};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S>(
        value: &Option<Box<SnapshotTriggerState>>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        value
            .as_ref()
            .map(|snapshot| &snapshot.meta)
            .serialize(serializer)
    }

    pub fn deserialize<'de, D>(
        deserializer: D,
    ) -> Result<Option<Box<SnapshotTriggerState>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        Option::<SnapshotMetadata>::deserialize(deserializer)
            .map(|snapshot| snapshot.map(stored_snapshot_metadata))
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotTriggerStatus {
    pub in_progress: bool,
    pub snapshot_id: Option<SnapshotId>,
    pub last_log_id: Option<LogId>,
    pub elapsed_ticks: u64,
    pub timeout_ticks: u64,
    pub timed_out: bool,
    pub duplicate_requests: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct LeaderLeaseConfirmation {
    role: ReplicaRole,
    epoch: u64,
    confirmation_epoch: u64,
    #[serde(default)]
    duration_ms: u64,
    #[serde(default)]
    elapsed_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct ReorderedAppend {
    request: AppendEntriesRequest,
    membership_change_indexes: Vec<LogIndex>,
}

fn reordered_append_heap_bytes(reordered: &ReorderedAppend) -> u64 {
    let entry_storage = reordered
        .request
        .entries
        .capacity()
        .saturating_mul(std::mem::size_of::<LogEntry>());
    let membership_storage = reordered
        .membership_change_indexes
        .capacity()
        .saturating_mul(std::mem::size_of::<LogIndex>());
    reordered.request.entries.iter().fold(
        u64::try_from(entry_storage.saturating_add(membership_storage)).unwrap_or(u64::MAX),
        |bytes, entry| {
            bytes.saturating_add(u64::try_from(entry.payload.capacity()).unwrap_or(u64::MAX))
        },
    )
}

/// Whole rejected append requests retained for one follower.
///
/// The byte total lives beside the allocated map rather than in `RaftCluster`,
/// so an idle group pays nothing for it. Custom serde keeps the existing map on
/// the wire and rebuilds the derived total when a cluster is restored.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct ReorderQueue {
    entries: BTreeMap<LogIndex, ReorderedAppend>,
    heap_bytes: u64,
}

impl ReorderQueue {
    fn insert(&mut self, index: LogIndex, reordered: ReorderedAppend) {
        let added_bytes = reordered_append_heap_bytes(&reordered);
        if let Some(replaced) = self.entries.insert(index, reordered) {
            self.heap_bytes = self
                .heap_bytes
                .saturating_sub(reordered_append_heap_bytes(&replaced));
        }
        self.heap_bytes = self.heap_bytes.saturating_add(added_bytes);
    }

    fn remove(&mut self, index: &LogIndex) -> Option<ReorderedAppend> {
        let removed = self.entries.remove(index)?;
        self.heap_bytes = self
            .heap_bytes
            .saturating_sub(reordered_append_heap_bytes(&removed));
        Some(removed)
    }

    fn retain_nearest(
        &mut self,
        index: LogIndex,
        reordered: ReorderedAppend,
        max_entries: usize,
        max_heap_bytes: u64,
    ) {
        // A retransmission for the same position supersedes the older request.
        // Remove it before applying the bounds so stale entries cannot survive
        // merely because the replacement is larger.
        self.remove(&index);
        let candidate_bytes = reordered_append_heap_bytes(&reordered);
        if candidate_bytes > max_heap_bytes {
            return;
        }
        while self.entries.len() >= max_entries
            || self.heap_bytes.saturating_add(candidate_bytes) > max_heap_bytes
        {
            let Some((&farthest_index, _)) = self.entries.last_key_value() else {
                return;
            };
            if farthest_index <= index {
                return;
            }
            self.remove(&farthest_index)
                .expect("the farthest queued append exists");
        }
        self.insert(index, reordered);
    }

    fn next_at_or_before(&self, index: LogIndex) -> Option<LogIndex> {
        self.entries.range(..=index).next().map(|(key, _)| *key)
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Serialize for ReorderQueue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        self.entries.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for ReorderQueue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let entries = BTreeMap::<LogIndex, ReorderedAppend>::deserialize(deserializer)?;
        let heap_bytes = entries.values().fold(0_u64, |bytes, reordered| {
            bytes.saturating_add(reordered_append_heap_bytes(reordered))
        });
        Ok(Self {
            entries,
            heap_bytes,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
struct PendingSnapshotInstall {
    snapshot: RaftSnapshot,
    fence: ApplySnapshotFence,
}

/// What happened to a membership proposal.
///
/// Raft allows only one configuration change to be pending at a time, and this
/// cluster **downgrades** a second one to an ordinary entry rather than
/// refusing it. That is a real outcome a caller needs to be able to see: the
/// entry is appended and replicated either way, and only one of the two moves
/// the membership.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum MembershipProposalOutcome {
    /// Registered as a membership change, now pending at this index.
    Accepted { index: LogIndex },
    /// Appended as an ordinary entry, because the change at `pending_at` has
    /// not been applied yet. **The membership will not move for this entry.**
    Downgraded {
        index: LogIndex,
        pending_at: LogIndex,
    },
}

impl MembershipProposalOutcome {
    /// The index the entry was appended at, whichever happened.
    pub fn index(&self) -> LogIndex {
        match self {
            Self::Accepted { index } | Self::Downgraded { index, .. } => *index,
        }
    }

    pub fn is_accepted(&self) -> bool {
        matches!(self, Self::Accepted { .. })
    }
}

/// How far a node may apply right now, and what stopped it going further.
///
/// A **command** entry may not be applied until the committed index that
/// covers it is durable. See
/// [`RaftCluster::apply_eligible_through`] for why.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct RetainedLogRange {
    /// The lowest index still in this node's log, or zero when it holds none.
    pub first_log_index: LogIndex,
    /// The highest index still in this node's log, or zero when it holds none.
    pub last_log_index: LogIndex,
    /// The snapshot floor. An index at or below this can only be served by a
    /// snapshot, whatever the log holds.
    pub installed_snapshot_index: LogIndex,
}

impl RetainedLogRange {
    /// Whether `log_index` can be served from the log rather than a snapshot.
    ///
    /// An empty log serves nothing, which is why the emptiness check is not
    /// folded into the comparison: `first_log_index` and `last_log_index` are
    /// both zero then, and index zero is not a real entry.
    pub fn serves(&self, log_index: LogIndex) -> bool {
        self.first_log_index > 0
            && log_index >= self.first_log_index
            && log_index <= self.last_log_index
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApplyEligibility {
    /// The highest index the host may apply now. Equal to `commit_index` when
    /// nothing is held back.
    pub eligible_through: LogIndex,
    /// The command entry that stopped it, when something did.
    pub held_back_at: Option<LogIndex>,
    pub commit_index: LogIndex,
    /// What the caller said is durable.
    pub durable_commit_index: LogIndex,
}

impl ApplyEligibility {
    /// Whether a command entry is waiting for the committed index to catch up.
    pub fn is_held_back(&self) -> bool {
        self.held_back_at.is_some()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RaftCluster {
    pub group_id: GroupId,
    pub config: Config,
    /// Keep each large node independently owned while the directory retains
    /// exactly one key and pointer per member. Small groups otherwise reserve
    /// most of a tree leaf around their one node. Both layers are transparent
    /// to serde and preserve key ordering.
    #[serde(with = "nodes_with_ids")]
    nodes: CompactMap<NodeId, Box<Node>>,
    /// Box the large values so the compact directory stores one key and pointer
    /// per peer. Keeping a pipeline inline in a tree leaf retained about 7 KiB
    /// of unused capacity per group; boxing removed that, and replacing the
    /// remaining one-entry tree with a sorted vector removes its reserved slots.
    /// Both layers are transparent to serde and preserve key ordering.
    peer_pipelines: CompactMap<NodeId, Box<ReplicationPipeline>>,
    #[serde(default)]
    snapshot_installers: SparseMap<NodeId, SnapshotInstallState>,
    #[serde(default)]
    pending_snapshots: SparseMap<NodeId, PendingSnapshotInstall>,
    leader_id: Option<NodeId>,
    current_term: Term,
    commit_index: LogIndex,
    applied_index: LogIndex,
    last_log_index: LogIndex,
    last_index_before_current_term: LogIndex,
    pending_membership_change_index: Option<NonZeroLogIndex>,
    #[serde(default)]
    membership_change_indexes: SparseSet<LogIndex>,
    #[serde(default)]
    saving_membership_change_index: Option<NonZeroLogIndex>,
    #[serde(default)]
    stabled_membership_change_index: LogIndex,
    running: bool,
    leader_lease_valid: bool,
    /// Set by [`RaftCluster::expire_leader_lease`], cleared by the next probe.
    ///
    /// Expiry needs a state of its own because `leader_lease_valid` is
    /// recomputed from scratch on every tick and confirmation, so setting it
    /// false does not stick. It used to be expressed by pinning
    /// `leader_lease_elapsed_ms` to the full duration -- which made that field
    /// mean both "how long ago the probe went out" and "expired", and a
    /// confirmation dated from it after an expiry was born already elapsed.
    ///
    /// Dropping the confirmations is not enough on its own: in a single-voter
    /// group the leader is its own quorum, so it would count itself and the
    /// lease would survive its own expiry.
    ///
    /// Cleared by an epoch reset and by a renewal round -- the two events that
    /// mean a probe has gone out -- and by an accepted confirmation, which is a
    /// fresh promise.
    ///
    /// The renewal round's clearing and the confirmation's are the ones with
    /// tests; the epoch reset's has none, and deliberately. A lone leader's
    /// lease is not held by a tick alone, so the reset's clearing cannot be
    /// observed without a renewal round, and the renewal round clears this
    /// itself -- so the reset's clearing is worth at most one heartbeat of
    /// lease reads after a leadership change. It stays because it is correct,
    /// not because anything depends on it.
    #[serde(default)]
    leader_lease_expired: bool,
    #[serde(default)]
    leader_lease_elapsed_ms: u64,
    follower_lease_valid: bool,
    follower_lease_elapsed_ms: u64,
    #[serde(default)]
    follower_lease_duration_ms: u64,
    follower_lease_epoch: u64,
    leader_lease_epoch: u64,
    leader_lease_confirmations: SparseMap<NodeId, LeaderLeaseConfirmation>,
    leader_lease_confirmation_epochs: SparseMap<NodeId, u64>,
    #[serde(default)]
    /// **Not the capped reorder queue.** `ReplicationPipeline` keeps one too, and
    /// that one is gated by `enable_reorder_queue`, held to `reorder_window_size`
    /// (default 1024) with a counter for what it turns away, dropped on
    /// `reorder_timeout_us`, and published as `reorder_queue_depth`. This queue
    /// stores whole `AppendEntriesRequest`s rather than a set of indexes, so it
    /// is bounded by both `reorder_window_size` and
    /// `max_memory_replicate_log_bytes`. When full, it keeps the requests nearest
    /// the follower's current match index because those are the ones a filled
    /// hole can release first.
    ///
    /// Everything that carries the name reads the *other* queue.
    /// `expire_peer_reorder_queue` and `AdminCommand::ExpirePeerReorderQueue` go to
    /// `peer_pipelines`; the `reorder_queue_pressure` hint filters
    /// `input.peer_pipeline`; `rustraft_peer_reorder_queue_depth` is only ever
    /// assigned from `ReplicationPipeline::reorder_queue.len()`. This field is read
    /// nowhere outside this file, so draining it is not something an operator can
    /// ask for.
    ///
    /// An append past `match_index` is still answered with
    /// `rejection_hint: Some(match_index + 1)`, so a leader that honours the hint
    /// caches nothing at all. The bound protects a follower from a driver that
    /// keeps pipelining past that rejection. See `tests/reorder_queue_window.rs`.
    reorder_queues: SparseMap<NodeId, ReorderQueue>,
    ignore_witness: bool,
    count_witness_in_commit_quorum: bool,
    prohibits_election: bool,
    /// Boxed because it is `None` in the steady state and 64 bytes when it is
    /// not. Inline it was 64 bytes of every group's `RaftCluster`, which a shard
    /// walks past on the way to the next group it ticks.
    leader_transfer: Option<Box<LeaderTransferState>>,
    leader_transfer_timeout_ticks: u64,
    aborted_leader_transfers: u64,
    duplicate_leader_transfer_requests: u64,
    /// Boxed for the same reason as `leader_transfer`, and it is the larger of
    /// the two: 112 bytes, most of it the `SnapshotMetadata` with its id string
    /// and two member vectors.
    snapshot_trigger: Option<Box<SnapshotTriggerState>>,
    duplicate_snapshot_trigger_requests: u64,
    vote_responses: SparseMap<NodeId, bool>,
    pre_vote_responses: SparseMap<NodeId, bool>,
    /// The term the accumulated grants above were given for.
    ///
    /// A grant counts toward a quorum only in its own term. Eight paths used
    /// to clear the accumulator and two did not -- `vote_to` taking a higher
    /// term from a vote request, and the append-entries higher-term branch --
    /// so a candidate could reach a quorum in term N+1 on grants given for N,
    /// while the nodes that gave them were free to have voted for someone else
    /// in N+1. Two leaders in one term.
    ///
    /// Holding the term here makes that structural instead of a thing every
    /// assignment to `current_term` has to remember: a ninth path to a higher
    /// term cannot reintroduce it.
    #[serde(default)]
    election_responses_term: Term,
}

/// An election timeout in `[base_ms, 2 * base_ms)`, varying by node and term.
///
/// Raft requires election timeouts to be chosen from a random interval, and to
/// be re-chosen each round. Without it, every node sharing a config reaches
/// `election_timeout_ms` on the same tick -- they were all reset by the same
/// heartbeat -- so they campaign together, each votes for itself, no one wins a
/// majority, the term moves, and the same split repeats. The comparable engine
/// randomises over `election_cycle_tick * 2` and has two tests for it; nothing
/// here varied the timeout at all.
///
/// **Derived from a hash rather than a random source, on purpose.** The crate
/// has no rng dependency and `unsafe_code` is forbidden, but more usefully a
/// hash of `(node_id, term)` is *reproducible*: the same node in the same term
/// always waits the same time, so a split is broken by the nodes differing
/// from each other rather than by a sequence nothing can replay. `DefaultHasher`
/// is already the idiom here -- `driver.rs` and `heartbeat_merge.rs` both pick
/// a shard with it.
///
/// Re-chosen per **term**, which is what makes a repeated split terminate: the
/// term moves on every failed round, so the next round deals a different hand.
pub fn matrixraft_randomised_election_timeout_ms(
    base_ms: u64,
    node_id: NodeId,
    term: Term,
) -> u64 {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};

    let base = base_ms.max(1);
    let mut hasher = DefaultHasher::new();
    node_id.hash(&mut hasher);
    term.hash(&mut hasher);
    base.saturating_add(hasher.finish() % base)
}

impl RaftCluster {
    pub fn new(
        group_id: GroupId,
        config: Config,
        peers: Vec<Peer>,
    ) -> Result<Self, RaftError> {
        config.validate()?;
        if peers.is_empty() {
            return Err(RaftError::InvalidRequest(
                "raft cluster requires at least one peer".to_string(),
            ));
        }

        let mut nodes = CompactMap::default();
        for peer in peers {
            if nodes
                .insert(
                    peer.node_id,
                    Box::new(Node::new(peer.role, peer.auto_promote)),
                )
                .is_some()
            {
                return Err(RaftError::InvalidRequest(format!(
                    "duplicate raft node id {}",
                    peer.node_id
                )));
            }
        }
        if !nodes.values().any(|node| node.replica_role.can_be_leader()) {
            return Err(RaftError::InvalidRequest(
                "raft cluster requires at least one voter".to_string(),
            ));
        }

        let pipeline_limits = ReplicationPipeline::limit_handle(config.pipeline_limits());
        let peer_pipelines = CompactMap::from_sorted_iter(nodes.keys().copied().map(|node_id| {
                (
                    node_id,
                    Box::new(ReplicationPipeline::new_with_limit_handle(
                        node_id,
                        1,
                        pipeline_limits.clone(),
                    )),
                )
            }));

        let last_follower_lease_ms = if config.enable_lease_read && config.assume_lease_when_start {
            if config.last_follower_lease_ms == 0 {
                config.leader_lease_ms
            } else {
                config.last_follower_lease_ms
            }
        } else {
            0
        };
        let follower_lease_valid = last_follower_lease_ms > 0;

        Ok(Self {
            group_id,
            leader_transfer_timeout_ticks: Self::resolve_leader_transfer_timeout_ticks(
                &config,
            ),
            config,
            nodes,
            peer_pipelines,
            snapshot_installers: SparseMap::default(),
            pending_snapshots: SparseMap::default(),
            leader_id: None,
            current_term: 0,
            commit_index: 0,
            applied_index: 0,
            last_log_index: 0,
            last_index_before_current_term: 0,
            pending_membership_change_index: None,
            membership_change_indexes: SparseSet::default(),
            saving_membership_change_index: None,
            stabled_membership_change_index: 0,
            running: false,
            leader_lease_valid: false,
            leader_lease_expired: false,
            leader_lease_elapsed_ms: 0,
            follower_lease_valid,
            follower_lease_elapsed_ms: 0,
            follower_lease_duration_ms: last_follower_lease_ms,
            follower_lease_epoch: 0,
            leader_lease_epoch: 0,
            leader_lease_confirmations: SparseMap::default(),
            leader_lease_confirmation_epochs: SparseMap::default(),
            reorder_queues: SparseMap::default(),
            ignore_witness: false,
            count_witness_in_commit_quorum: false,
            prohibits_election: false,
            leader_transfer: None,
            aborted_leader_transfers: 0,
            duplicate_leader_transfer_requests: 0,
            snapshot_trigger: None,
            duplicate_snapshot_trigger_requests: 0,
            vote_responses: SparseMap::default(),
            pre_vote_responses: SparseMap::default(),
            election_responses_term: 0,
        })
    }

    pub fn start(&mut self) -> Result<(), RaftError> {
        self.running = true;
        if self.leader_id.is_none() {
            let leader = self
                .nodes
                .iter()
                .find(|(_, node)| node.replica_role.can_be_leader() && node.healthy)
                .map(|(node_id, _)| *node_id)
                .ok_or_else(|| RaftError::InvalidRequest("no healthy voter".to_string()))?;
            self.campaign(leader, true)?;
        }
        Ok(())
    }

    pub fn stop(&mut self) -> Result<(), RaftError> {
        self.running = false;
        self.invalidate_leader_lease();
        Ok(())
    }

    /// Refuses a client-initiated operation on a cluster that is not running.
    ///
    /// `stop` sets a flag, and for most of this type's life **almost nothing
    /// read it**: of 121 public operations, `propose` and `campaign` were the
    /// only two that refused. So a host that stopped a group could still add a
    /// peer to it, transfer its leadership or trigger a snapshot, and the
    /// operation would be carried out on a cluster whose lease had already
    /// been invalidated.
    ///
    /// The comparable engine gates this at the node, with a pass every
    /// client-facing call takes and `Stop` shutting the gate -- it answers
    /// "raft node is not started" rather than serving. This is the same
    /// refusal; see the module's own test for exactly which operations take
    /// the gate and which deliberately do not.
    ///
    /// **Inbound message handling is deliberately not gated.** `step` and the
    /// response handlers are how a host drains what is already in flight, and
    /// refusing those would strand messages rather than settle them. Nor is
    /// inspection: a stopped cluster is exactly when a host wants to read its
    /// status.
    fn require_running(&self, operation: &str) -> Result<(), RaftError> {
        if self.running {
            return Ok(());
        }
        Err(RaftError::InvalidRequest(format!(
            "cannot {operation} while cluster is stopped"
        )))
    }

    pub fn leader_id(&self) -> Option<NodeId> {
        self.leader_id
    }

    pub fn set_node_healthy(
        &mut self,
        node_id: NodeId,
        healthy: bool,
    ) -> Result<(), RaftError> {
        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        node.healthy = healthy;
        node.liveness_elapsed_ms = 0;
        if healthy {
            if let Some(pipeline) = self.peer_pipelines.get_mut(&node_id) {
                pipeline.record_peer_active();
            }
        }
        if self.leader_id == Some(node_id) && !healthy {
            self.invalidate_leader_lease();
        }
        Ok(())
    }

    pub fn partition_peer(&mut self, node_id: NodeId) -> Result<(), RaftError> {
        self.set_node_healthy(node_id, false)
    }

    pub fn heal_peer(
        &mut self,
        node_id: NodeId,
    ) -> Result<LearnerCatchUpLoopReport, RaftError> {
        self.set_node_healthy(node_id, true)?;
        self.catch_up_peer_with_reason(node_id, "healed_peer")
    }

    fn mark_peer_active(&mut self, node_id: NodeId) -> Result<(), RaftError> {
        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        node.healthy = true;
        node.liveness_elapsed_ms = 0;
        if let Some(pipeline) = self.peer_pipelines.get_mut(&node_id) {
            pipeline.record_peer_active();
        }
        Ok(())
    }

    fn peer_response_is_active(&self, node_id: NodeId) -> Result<bool, RaftError> {
        self.nodes
            .get(&node_id)
            .map(|node| node.healthy)
            .ok_or(RaftError::NodeNotFound(node_id))
    }

    /// How long a peer may go unheard before the leader marks it offline.
    ///
    /// `peer_offline_timeout_ticks` of zero means the election timeout, which
    /// is what this was unconditionally until the setting that names it
    /// reached the engine. This is the only place the tick count becomes a
    /// duration.
    pub fn peer_offline_timeout_ms(&self) -> u64 {
        if self.config.peer_offline_timeout_ticks == 0 {
            return self.config.election_timeout_ms.max(1);
        }
        u64::from(self.config.peer_offline_timeout_ticks)
            .saturating_mul(self.config.heartbeat_interval_ms.max(1))
            .max(1)
    }

    /// The configured leader-transfer timeout in ticks, or the derived one.
    ///
    /// Taken at construction because that is where the cluster's own
    /// `leader_transfer_timeout_ticks` is set; a transfer in flight keeps the
    /// timeout it was admitted with.
    fn resolve_leader_transfer_timeout_ticks(config: &Config) -> u64 {
        if config.leader_transfer_timeout_ticks > 0 {
            return u64::from(config.leader_transfer_timeout_ticks);
        }
        config
            .election_timeout_ms
            .saturating_div(config.heartbeat_interval_ms.max(1))
            .max(1)
    }

    /// Ticks a triggered snapshot gets, configured or derived.
    ///
    /// Resolved from `self.config` when a snapshot is triggered rather than
    /// held as a field: `RaftCluster`'s width is guarded at 520 bytes by
    /// `tests/cluster_footprint.rs`, every group pays it, and a trigger is not
    /// frequent enough to be worth 8 bytes a group.
    ///
    /// The derived value is a **snapshot** timescale. See
    /// [`Config::snapshot_trigger_timeout_ticks`] for what using the leader
    /// transfer's did.
    fn resolve_snapshot_trigger_timeout_ticks(&self) -> u64 {
        if self.config.snapshot_trigger_timeout_ticks > 0 {
            return u64::from(self.config.snapshot_trigger_timeout_ticks);
        }
        const SNAPSHOT_TIMESCALE_MS: u64 = 60_000;
        SNAPSHOT_TIMESCALE_MS
            .saturating_div(self.config.heartbeat_interval_ms.max(1))
            .max(1)
    }

    pub fn tick_peer_liveness(&mut self, elapsed_ms: u64) -> Vec<NodeId> {
        let Some(leader_id) = self.leader_id else {
            return Vec::new();
        };
        let timeout_ms = self.peer_offline_timeout_ms();
        let mut timed_out = Vec::new();
        for (node_id, node) in self.nodes.iter_mut() {
            if *node_id == leader_id {
                if node.healthy {
                    node.liveness_elapsed_ms = 0;
                    if let Some(pipeline) = self.peer_pipelines.get_mut(node_id) {
                        pipeline.record_peer_active();
                    }
                }
                continue;
            }
            if !node.healthy {
                continue;
            }
            node.liveness_elapsed_ms = node.liveness_elapsed_ms.saturating_add(elapsed_ms);
            if node.liveness_elapsed_ms > timeout_ms {
                node.healthy = false;
                timed_out.push(*node_id);
                if let Some(pipeline) = self.peer_pipelines.get_mut(node_id) {
                    pipeline.record_offline_timeout();
                }
            }
        }
        timed_out
    }

    /// Ages every peer's reorder queue by `elapsed_us` and reports how many
    /// out-of-order appends were dropped for having waited longer than
    /// `reorder_timeout_us`.
    ///
    /// The leader's own pipeline is ticked too: a reorder queue belongs to the
    /// peer it replicates to, and skipping the leader would mean a peer that
    /// becomes leader stops ageing what it had already queued.
    /// [`RaftCluster::tick_reorder_queues`] for a heartbeat interval, which a
    /// driver has in **milliseconds** while the queue's timeout is in
    /// microseconds.
    ///
    /// The conversion lives here rather than at the call site because a unit
    /// mismatch is the thing most likely to go wrong about it and a call site
    /// in a driver loop is the hardest place to test. A plant that dropped the
    /// factor of a thousand from the loop survived the suite; here it does not.
    pub fn tick_reorder_queues_for_heartbeat(&mut self, heartbeat_interval_ms: u64) -> u64 {
        self.tick_reorder_queues(heartbeat_interval_ms.saturating_mul(1_000))
    }

    pub fn tick_reorder_queues(&mut self, elapsed_us: u64) -> u64 {
        let mut dropped = 0_u64;
        for pipeline in self.peer_pipelines.values_mut() {
            dropped = dropped.saturating_add(pipeline.tick_reorder_queue(elapsed_us));
        }
        dropped
    }

    pub fn broadcast_heartbeat(&mut self) -> Result<u64, RaftError> {
        let Some(leader_id) = self.leader_id else {
            return Ok(0);
        };
        if !self
            .nodes
            .get(&leader_id)
            .map(|node| node.healthy)
            .unwrap_or(false)
        {
            return Ok(0);
        }
        self.mark_peer_active(leader_id)?;
        if self.nodes.len() == 1 {
            return Ok(0);
        }
        let mut sent = 0_u64;
        let mut after = std::ops::Bound::Unbounded;
        loop {
            // Copy a bounded run of ids to the stack, then release the map
            // borrow before routing them. The response path mutates the
            // cluster, so iterating the map directly would hold a borrow
            // across those calls. Chunking keeps arbitrary membership sizes
            // allocation-free without widening every `RaftCluster`.
            let mut peer_ids = [0; NODE_ID_CHUNK];
            let mut peer_count = 0;
            for (&peer_id, _) in self.nodes.range((after, std::ops::Bound::Unbounded)) {
                if peer_id == leader_id {
                    continue;
                }
                peer_ids[peer_count] = peer_id;
                peer_count += 1;
                if peer_count == peer_ids.len() {
                    break;
                }
            }
            if peer_count == 0 {
                break;
            }
            after = std::ops::Bound::Excluded(peer_ids[peer_count - 1]);
            for &peer_id in &peer_ids[..peer_count] {
                let peer_healthy = self
                    .nodes
                    .get(&peer_id)
                    .map(|node| node.healthy)
                    .unwrap_or(false);
                let liveness_timed_out = self
                    .peer_pipelines
                    .get(&peer_id)
                    .map(|pipeline| pipeline.status().offline_timeout_reached)
                    .unwrap_or(false);
                if !peer_healthy && !liveness_timed_out {
                    continue;
                }
                if self
                    .peer_pipelines
                    .get(&peer_id)
                    .map(|pipeline| {
                        let status = pipeline.status();
                        status.snapshot_sending || status.snapshot_installing
                    })
                    .unwrap_or(false)
                {
                    continue;
                }
                let peer_match_index = self
                    .nodes
                    .get(&peer_id)
                    .map(|node| node.match_index())
                    .unwrap_or_default();
                let request = AppendEntriesRequest {
                    group_id: self.group_id,
                    term: self.current_term,
                    leader_id,
                    prev_log_id: None,
                    entries: Vec::new(),
                    leader_commit: self.commit_index.min(peer_match_index),
                    lease_epoch: self.leader_lease_epoch,
                };
                let response = self.append_entries_to(peer_id, request)?;
                // Deferred, exactly as the propose path defers it. The public
                // handler recomputes both group-wide aggregates per response,
                // and `refresh_commit_index` used to collect and sort over every
                // quorum node, so a round of N responses allocated N vectors of
                // N. The selection is allocation-free now, but recomputing both
                // aggregates per response would still repeat group-wide work
                // whose result depends only on the final state.
                self.handle_append_entries_response_inner(
                    leader_id, peer_id, response, false, true,
                )?;
                if let Some(pipeline) = self.peer_pipelines.get_mut(&peer_id) {
                    pipeline.record_heartbeat_response();
                }
                sent = sent.saturating_add(1);

                let should_probe_tail = self
                    .peer_pipelines
                    .get(&peer_id)
                    .map(|pipeline| {
                        let status = pipeline.status();
                        status.match_index < self.last_log_index
                            && status.next_index == self.last_log_index.saturating_add(1)
                    })
                    .unwrap_or(false);
                if should_probe_tail {
                    let _ = self.catch_up_peer_with_reason(
                        peer_id, "heartbeat_tail_probe",
                    )?;
                }
            }
        }
        // The two group-wide aggregates, once for the round instead of once
        // per response. Guarded on having sent something so a round that
        // reached nobody changes nothing, which is what the per-response form
        // did: with no responses there was no recompute.
        if sent > 0 {
            self.refresh_commit_index();
            self.leader_lease_valid = self.leader_lease_quorum_reached();
        }
        Ok(sent)
    }

    pub fn set_leader_lease_valid(&mut self, valid: bool) {
        if valid {
            self.renew_leader_lease_from_live_quorum();
        } else {
            self.invalidate_leader_lease();
        }
    }

    pub fn set_follower_lease_valid(&mut self, valid: bool) {
        if valid {
            self.renew_follower_lease();
        } else {
            self.invalidate_follower_lease();
        }
    }

    pub fn is_follower_lease_valid(&self) -> bool {
        self.config.enable_lease_read && self.follower_lease_valid
    }

    pub fn tick_follower_lease(&mut self, elapsed_ms: u64) -> bool {
        if !self.is_follower_lease_valid() {
            return false;
        }
        self.follower_lease_elapsed_ms = self.follower_lease_elapsed_ms.saturating_add(elapsed_ms);
        if self.follower_lease_elapsed_ms >= self.follower_lease_duration_ms {
            self.expire_follower_lease();
            return true;
        }
        false
    }

    pub fn receive_follower_lease_item(&mut self, epoch: u64) -> bool {
        if epoch <= self.follower_lease_epoch {
            return false;
        }
        self.follower_lease_epoch = epoch;
        self.follower_lease_valid = self.config.enable_lease_read;
        self.follower_lease_elapsed_ms = 0;
        self.follower_lease_duration_ms = self.config.leader_lease_ms;
        self.is_follower_lease_valid()
    }

    fn renew_follower_lease(&mut self) {
        let next_epoch = self.follower_lease_epoch.saturating_add(1);
        let _ = self.receive_follower_lease_item(next_epoch);
    }

    fn renew_follower_lease_from_append_entries(&mut self, lease_epoch: u64) {
        if lease_epoch > 0 {
            let _ = self.receive_follower_lease_item(lease_epoch);
        } else {
            self.renew_follower_lease();
        }
    }

    fn invalidate_follower_lease(&mut self) {
        self.follower_lease_valid = false;
        self.follower_lease_elapsed_ms = 0;
        self.follower_lease_duration_ms = 0;
        self.follower_lease_epoch = 0;
    }

    fn expire_follower_lease(&mut self) {
        self.follower_lease_valid = false;
        self.follower_lease_elapsed_ms = 0;
        self.follower_lease_duration_ms = 0;
    }

    pub fn renew_leader_lease_from_live_quorum(&mut self) -> bool {
        let Some(leader_id) = self.leader_id else {
            self.invalidate_leader_lease();
            return false;
        };
        if !self
            .nodes
            .get(&leader_id)
            .map(|node| node.healthy && node.replica_role.can_be_leader())
            .unwrap_or(false)
        {
            self.invalidate_leader_lease();
            return false;
        }
        if !self.begin_leader_lease_renewal() {
            return false;
        }
        let mut after = std::ops::Bound::Unbounded;
        loop {
            let mut node_ids = [0; NODE_ID_CHUNK];
            let mut node_count = 0;
            for (&node_id, node) in self.nodes.range((after, std::ops::Bound::Unbounded)) {
                if !node.healthy
                    || !node.replica_role.participates_in_quorum()
                    || (self.ignore_witness && node.replica_role == ReplicaRole::Witness)
                {
                    continue;
                }
                node_ids[node_count] = node_id;
                node_count += 1;
                if node_count == node_ids.len() {
                    break;
                }
            }
            if node_count == 0 {
                break;
            }
            after = std::ops::Bound::Excluded(node_ids[node_count - 1]);
            for &node_id in &node_ids[..node_count] {
                self.record_leader_lease_confirmation_inner(node_id, false);
            }
        }
        self.finish_leader_lease_renewal()
    }

    fn invalidate_leader_lease(&mut self) {
        self.leader_lease_valid = false;
        self.leader_lease_elapsed_ms = 0;
        self.leader_lease_confirmations.clear();
        // `leader_lease_confirmation_epochs` is deliberately kept. It is the
        // per-node monotonic counter that refuses a confirmation no newer than
        // one already seen, and that refusal does not depend on the epoch: a
        // promise already counted must not be counted again, whatever has
        // happened to the lease since. Clearing it let the same confirmation be
        // replayed across a leadership change and extend the lease on a promise
        // that was already spent.
    }

    /// Declare the lease over.
    ///
    /// Expiry is an epoch bump with the confirmations dropped, which is the
    /// same shape as a new probe: nothing is confirmed for the new epoch, so
    /// `leader_lease_quorum_reached` cannot hold, and the next confirmation to
    /// arrive is dated from this moment.
    ///
    /// It used to pin `leader_lease_elapsed_ms` to the full duration instead.
    /// That made the field mean two things -- how long ago the probe went out,
    /// and "expired" -- and a confirmation dated from it after an expiry was
    /// born already elapsed.
    ///
    /// `leader_lease_confirmation_epochs` is **not** cleared: it is the
    /// per-node monotonic counter that refuses a confirmation older than one
    /// already seen, and that refusal has to survive an expiry. This is why it
    /// does not simply call `reset_leader_lease_epoch`, which does clear it.
    pub fn expire_leader_lease(&mut self) {
        self.leader_lease_valid = false;
        self.leader_lease_expired = true;
        self.leader_lease_confirmations.clear();
    }

    pub fn tick_leader_lease(&mut self, elapsed_ms: u64) -> bool {
        if !self.config.enable_lease_read {
            let was_valid = self.leader_lease_valid;
            self.expire_leader_lease();
            return was_valid;
        }
        self.leader_lease_elapsed_ms = self.leader_lease_elapsed_ms.saturating_add(elapsed_ms);
        for confirmation in self.leader_lease_confirmations.values_mut() {
            confirmation.elapsed_ms = confirmation.elapsed_ms.saturating_add(elapsed_ms);
        }
        let was_valid = self.leader_lease_valid;
        self.leader_lease_valid = self.leader_lease_quorum_reached();
        self.refresh_witness_commit_quorum_policy();
        was_valid && !self.leader_lease_valid
    }

    fn reset_leader_lease_epoch(&mut self) {
        self.leader_lease_epoch = self.leader_lease_epoch.saturating_add(1);
        self.leader_lease_expired = false;
        self.leader_lease_elapsed_ms = 0;
        self.leader_lease_confirmations.clear();
        // Kept, for the reason in `invalidate_leader_lease`: the counter
        // refuses a confirmation already seen, and a new epoch does not make an
        // old promise fresh.
        self.leader_lease_valid = false;
    }

    pub fn receive_leader_lease_confirmation(
        &mut self,
        node_id: NodeId,
        confirmation_epoch: u64,
    ) -> bool {
        self.receive_leader_lease_confirmation_with_duration(
            node_id,
            confirmation_epoch,
            self.config.leader_lease_ms,
        )
    }

    pub fn receive_leader_lease_confirmation_with_duration(
        &mut self,
        node_id: NodeId,
        confirmation_epoch: u64,
        duration_ms: u64,
    ) -> bool {
        self.receive_leader_lease_confirmation_inner(node_id, confirmation_epoch, duration_ms, true)
    }

    /// `recompute_quorum` lets a caller recording a whole round of
    /// confirmations evaluate the lease quorum once at the end rather than
    /// after each one.
    ///
    /// `leader_lease_quorum_reached` walks every confirmation and looks up its
    /// node, so recomputing per confirmation makes a round of N cost O(N^2).
    /// The result depends only on the final set, so the intermediate passes
    /// cannot change it.
    fn receive_leader_lease_confirmation_inner(
        &mut self,
        node_id: NodeId,
        confirmation_epoch: u64,
        duration_ms: u64,
        recompute_quorum: bool,
    ) -> bool {
        if self.leader_id == Some(node_id) {
            return false;
        }
        if duration_ms == 0 {
            return false;
        }
        let Some(node) = self.nodes.get(&node_id) else {
            return false;
        };
        if !node.replica_role.participates_in_quorum()
            || (self.ignore_witness && node.replica_role == ReplicaRole::Witness)
        {
            return false;
        }
        if confirmation_epoch
            <= self
                .leader_lease_confirmation_epochs
                .get(&node_id)
                .copied()
                .unwrap_or_default()
        {
            return false;
        }
        self.leader_lease_confirmation_epochs
            .insert(node_id, confirmation_epoch);

        if let Some(existing) = self.leader_lease_confirmations.get_mut(&node_id) {
            let existing_remaining_ms = existing.duration_ms.saturating_sub(existing.elapsed_ms);
            if existing.epoch == self.leader_lease_epoch
                && existing.role == node.replica_role
                && existing_remaining_ms >= duration_ms
            {
                existing.confirmation_epoch = confirmation_epoch;
                if recompute_quorum {
                    self.leader_lease_valid = self.leader_lease_quorum_reached();
                }
                return true;
            }
        }

        // Dated from when this epoch's probe went out, not from now.
        //
        // A follower promises not to campaign for `duration_ms` from the moment
        // it SAW the probe. Starting the clock here instead gives the leader
        // `duration_ms` from the REPLY -- one round trip longer than was
        // promised, and in that window a lease read is served against a promise
        // that has already lapsed. Measured before this changed: a 120ms round
        // trip against a 500ms lease held the lease for 620ms after the probe.
        //
        // `leader_lease_elapsed_ms` is the age of the current epoch, because
        // the only things that zero it are the epoch bump and the start of a
        // renewal round -- the two moments a probe goes out. The renewal path
        // is unaffected: it zeroes this a few lines before recording the
        // round's confirmations.
        // An accepted confirmation is a fresh promise, so it lifts an expiry.
        self.leader_lease_expired = false;
        let probe_age_ms = self.leader_lease_elapsed_ms;
        self.leader_lease_confirmations.insert(
            node_id,
            LeaderLeaseConfirmation {
                role: node.replica_role,
                epoch: self.leader_lease_epoch,
                confirmation_epoch,
                duration_ms,
                elapsed_ms: probe_age_ms,
            },
        );
        if recompute_quorum {
            self.leader_lease_valid = self.leader_lease_quorum_reached();
        }
        true
    }

    /// Record a self-generated confirmation for `node_id`.
    ///
    /// `recompute_quorum` is false when the caller records a round of these and
    /// evaluates the quorum once afterwards.
    fn record_leader_lease_confirmation_inner(&mut self, node_id: NodeId, recompute_quorum: bool) {
        let confirmation_epoch = self
            .leader_lease_confirmation_epochs
            .get(&node_id)
            .copied()
            .unwrap_or_default()
            .saturating_add(1);
        let _ = self.receive_leader_lease_confirmation_inner(
            node_id,
            confirmation_epoch,
            self.config.leader_lease_ms,
            recompute_quorum,
        );
    }

    fn begin_leader_lease_renewal(&mut self) -> bool {
        if self.leader_id.is_none() {
            self.invalidate_leader_lease();
            return false;
        }
        self.leader_lease_epoch = self.leader_lease_epoch.saturating_add(1);
        self.leader_lease_expired = false;
        self.leader_lease_elapsed_ms = 0;
        // The confirmations are **not** cleared, and the epoch bump above is
        // why they do not need to be: `leader_lease_quorum_reached` counts a
        // confirmation only when `confirmation.epoch == self.leader_lease_epoch`,
        // so every entry left here is already inert, and the insert below
        // overwrites the entry for each node that does acknowledge.
        //
        // `clear()` on a `BTreeMap` frees its nodes. With five voters this map
        // is one node, 544 bytes for `(NodeId, LeaderLeaseConfirmation)` -- so
        // clearing it and refilling it allocated a fresh node **on every
        // proposal**, which was 544 of the 1,130 bytes a proposal allocated.
        // Keeping the keys keeps the node.
        //
        // The entries that linger are bounded by the node count, and a
        // departed node's cannot be counted either: the quorum loop walks
        // `self.nodes` and looks the confirmation up by id, so an id that is
        // no longer a member is never asked about.
        true
    }

    fn finish_leader_lease_renewal(&mut self) -> bool {
        self.leader_lease_valid = self.leader_lease_quorum_reached();
        self.leader_lease_valid
    }

    fn leader_lease_quorum_reached(&self) -> bool {
        if self.leader_lease_expired {
            return false;
        }
        let Some(leader_id) = self.leader_id else {
            return false;
        };
        if !self
            .nodes
            .get(&leader_id)
            .map(|node| {
                node.healthy
                    && node.replica_role.can_be_leader()
                    && self.leader_lease_elapsed_ms < self.config.leader_lease_ms
            })
            .unwrap_or(false)
        {
            return false;
        }
        // One pass over the nodes, counting. This used to collect the
        // acknowledgements into a `Vec` and then build a whole `Membership` to
        // look them up in, which was the last two of the three allocations a
        // leader-lease tick made -- 1.64 million a second at 8192 groups on a
        // 10ms interval, to decide that an unchanged lease is still held.
        //
        // The two filter terms that are gone were already implied. The
        // acknowledgement filter asked `participates_in_quorum()` and excluded
        // witnesses under `ignore_witness`; this loop only counts voters, and
        // witnesses when they are not ignored, which is the same set. The
        // reference implementation in the tests below is the version this
        // replaced, and they are asserted to agree across the role, health and
        // confirmation states.
        let mut voters = 0usize;
        let mut witnesses = 0usize;
        let mut votes = 0usize;
        for (node_id, node) in self.nodes.iter() {
            let counts_towards_quorum = match node.replica_role {
                ReplicaRole::Voter => {
                    voters += 1;
                    true
                }
                ReplicaRole::Witness => {
                    witnesses += 1;
                    !self.ignore_witness
                }
                _ => false,
            };
            if !counts_towards_quorum {
                continue;
            }
            let acknowledged = *node_id == leader_id
                || self
                    .leader_lease_confirmations
                    .get(node_id)
                    .map(|confirmation| {
                        confirmation.epoch == self.leader_lease_epoch
                            && confirmation.role == node.replica_role
                            && confirmation.elapsed_ms < confirmation.duration_ms
                    })
                    .unwrap_or(false);
            votes += usize::from(acknowledged);
        }
        votes >= matrixraft_quorum_size(voters, witnesses, self.ignore_witness)
    }

    pub fn set_ignore_witness(&mut self, ignore_witness: bool) {
        if self.ignore_witness == ignore_witness {
            return;
        }
        self.ignore_witness = ignore_witness;
        if ignore_witness {
            self.count_witness_in_commit_quorum = false;
            let witnesses = self.membership().witnesses;
            for witness_id in witnesses {
                self.remove_election_response_from(witness_id);
            }
        }
        self.leader_lease_valid = self.leader_lease_quorum_reached();
        self.refresh_commit_index();
    }

    pub fn ignore_witness(&self) -> bool {
        self.ignore_witness
    }

    pub fn count_witness_in_commit_quorum(&self) -> bool {
        self.count_witness_in_commit_quorum
    }

    pub fn refresh_witness_commit_quorum_policy(&mut self) -> bool {
        // Counted straight off the node map. This built a whole `Membership` --
        // three collected `Vec`s, of which it read two -- to count roles that are
        // already on the nodes, and it runs on every leader-lease tick of every
        // group: one of the three allocations a tick used to make, which at 8192
        // groups on a 10ms interval is 819,200 of them a second.
        //
        // The ids were only ever used to look the same nodes back up, so walking
        // the nodes once and counting by role is the same question asked without
        // the detour. `matrixraft_quorum_size` is where the arithmetic lives, so
        // this does not carry a second copy of what a quorum is.
        let mut voters = 0usize;
        let mut live_voters = 0usize;
        let mut witnesses = 0usize;
        let mut live_witnesses = 0usize;
        for node in self.nodes.values() {
            match node.replica_role {
                ReplicaRole::Voter => {
                    voters += 1;
                    live_voters += usize::from(node.healthy);
                }
                ReplicaRole::Witness => {
                    witnesses += 1;
                    live_witnesses += usize::from(node.healthy);
                }
                _ => {}
            }
        }
        let normal_voter_quorum = matrixraft_quorum_size(voters, witnesses, true);
        let should_count_witness = if self.ignore_witness || live_voters >= normal_voter_quorum {
            false
        } else {
            live_voters + live_witnesses >= matrixraft_quorum_size(voters, witnesses, false)
        };
        let changed = self.count_witness_in_commit_quorum != should_count_witness;
        self.count_witness_in_commit_quorum = should_count_witness;
        if changed {
            self.refresh_commit_index();
        }
        changed
    }

    pub fn step_down_leader_if_lost_quorum(&mut self) -> bool {
        if self.leader_id.is_none() || self.has_live_quorum() || self.leader_lease_valid {
            return false;
        }
        self.leader_id = None;
        self.invalidate_leader_lease();
        self.abort_leader_transfer("lost_quorum");
        for node in self.nodes.values_mut() {
            if node.raft_role == StateRole::Leader {
                node.raft_role = StateRole::Follower;
            }
        }
        true
    }

    pub fn pending_membership_change_index(&self) -> Option<LogIndex> {
        self.pending_membership_change_index
            .map(NonZeroLogIndex::get)
    }

    pub fn saving_membership_change_index(&self) -> Option<LogIndex> {
        self.saving_membership_change_index
            .map(NonZeroLogIndex::get)
    }

    pub fn stabled_membership_change_index(&self) -> LogIndex {
        self.stabled_membership_change_index
    }

    /// Whether a membership change is in flight, in either of two senses: it is
    /// in the log and not applied everywhere, or it is being persisted and not
    /// yet durable.
    ///
    /// Read by the two learner auto-promotion sites and nothing else, so what it
    /// gates is whether a caught-up learner is promoted now or parked in
    /// `Promoting` until the change settles.
    ///
    /// **Armed from two places, neither of which a server reaches.**
    /// `propose_with_options` arms it when `ProposeOptions::is_membership_change`
    /// is set, and the `begin_pending`/`begin_saving` pair arms it when called
    /// directly. The public `MatrixRaftProposeOptions` has no such field and its
    /// `From` conversion hardcodes `false`; no shipped layer calls the `begin_*`
    /// pair; and `append_entries_to` sends an empty index slice, so a follower
    /// never marks one either. On every path a server takes this is therefore
    /// always false and the deferral never fires -- it is a mechanism for an
    /// embedder driving `RaftCluster` itself, and for the tests.
    ///
    /// `tests/membership_fence_reach.rs` pins that, with a control proving the
    /// mechanism works rather than merely being unreachable. Note the three
    /// tests of "is a change in flight" do not agree on what applied means: this
    /// one uses `self.applied_index`, which `refresh_cluster_indexes` computes as
    /// the *minimum* across data-serving nodes; `propose_with_options` uses the
    /// leader's own `safety_applied_index`; and the receiving side uses the
    /// receiving node's. This one is the strictest of the three.
    fn membership_change_fence_active(&self) -> bool {
        self.pending_membership_change_index()
            .is_some_and(|pending| pending > self.applied_index)
            || self
                .saving_membership_change_index()
                .is_some_and(|saving| saving > self.stabled_membership_change_index)
    }

    pub fn begin_pending_membership_change(
        &mut self,
        log_index: LogIndex,
    ) -> Result<(), RaftError> {
        if log_index == 0 {
            return Err(RaftError::InvalidRequest(
                "membership change log index must be non-zero".to_string(),
            ));
        }
        if let Some(saving_index) = self.saving_membership_change_index() {
            if saving_index > self.stabled_membership_change_index {
                return Err(RaftError::InvalidRequest(format!(
                    "saving_membership_change_index:{saving_index}"
                )));
            }
        }
        if let Some(pending_index) = self.pending_membership_change_index() {
            if pending_index > self.applied_index {
                return Err(RaftError::InvalidRequest(format!(
                    "pending_membership_change_index:{pending_index}"
                )));
            }
        }
        self.pending_membership_change_index = NonZeroLogIndex::new(log_index);
        self.membership_change_indexes.insert(log_index);
        Ok(())
    }

    pub fn begin_saving_membership_change(
        &mut self,
        log_index: LogIndex,
    ) -> Result<(), RaftError> {
        if log_index == 0 {
            return Err(RaftError::InvalidRequest(
                "membership change log index must be non-zero".to_string(),
            ));
        }
        if let Some(saving_index) = self.saving_membership_change_index() {
            if saving_index > self.stabled_membership_change_index {
                return Err(RaftError::InvalidRequest(format!(
                    "saving_membership_change_index:{saving_index}"
                )));
            }
        }
        if let Some(pending_index) = self.pending_membership_change_index() {
            if pending_index != log_index && pending_index > self.applied_index {
                return Err(RaftError::InvalidRequest(format!(
                    "pending_membership_change_index:{pending_index}"
                )));
            }
        }
        self.pending_membership_change_index = NonZeroLogIndex::new(log_index);
        self.membership_change_indexes.insert(log_index);
        self.saving_membership_change_index = NonZeroLogIndex::new(log_index);
        Ok(())
    }

    pub fn mark_membership_change_stabled(&mut self, log_index: LogIndex) {
        self.stabled_membership_change_index = self.stabled_membership_change_index.max(log_index);
        if self
            .saving_membership_change_index()
            .is_some_and(|saving| saving <= self.stabled_membership_change_index)
        {
            self.saving_membership_change_index = None;
        }
        if self.applied_index >= log_index {
            self.mark_membership_change_applied(log_index);
        }
    }

    pub fn submit_stabled_result(
        &mut self,
        first_index: Option<LogIndex>,
        last_index: Option<LogIndex>,
        stabled_membership_change_index: LogIndex,
    ) -> Result<bool, RaftError> {
        match (first_index, last_index) {
            (Some(first), Some(last)) if first == 0 || last == 0 || first > last => {
                return Err(RaftError::InvalidRequest(format!(
                    "invalid stabled result range: {first:?}..={last:?}"
                )));
            }
            (Some(_), None) | (None, Some(_)) => {
                return Err(RaftError::InvalidRequest(
                    "stabled result range must include both first_index and last_index".to_string(),
                ));
            }
            _ => {}
        }
        if stabled_membership_change_index > 0 {
            self.mark_membership_change_stabled(stabled_membership_change_index);
        }
        if let (Some(_first), Some(_last)) = (first_index, last_index) {
            self.refresh_commit_index();
            return Ok(true);
        }
        Ok(false)
    }

    pub fn mark_membership_change_applied(&mut self, log_index: LogIndex) {
        self.applied_index = self.applied_index.max(log_index);
        if self
            .pending_membership_change_index()
            .is_some_and(|pending| pending <= log_index)
            && !self
                .saving_membership_change_index()
                .is_some_and(|saving| saving <= log_index)
        {
            self.pending_membership_change_index = None;
        }
    }

    pub fn mark_snapshot_membership_floor_applied(&mut self, snapshot_index: LogIndex) {
        self.applied_index = self.applied_index.max(snapshot_index);
        self.membership_change_indexes
            .retain(|index| *index > snapshot_index);
        if self
            .saving_membership_change_index()
            .is_some_and(|saving| saving <= snapshot_index)
        {
            self.saving_membership_change_index = None;
            self.stabled_membership_change_index =
                self.stabled_membership_change_index.max(snapshot_index);
        }
        self.pending_membership_change_index = self
            .membership_change_indexes
            .iter()
            .next_back()
            .copied()
            .and_then(NonZeroLogIndex::new);
    }

    pub fn reset_pending_membership_change_after_truncation(
        &mut self,
        last_retained_log_index: LogIndex,
        committed_index: LogIndex,
    ) {
        self.membership_change_indexes
            .retain(|index| *index <= last_retained_log_index);
        if self
            .saving_membership_change_index()
            .is_some_and(|saving| saving > last_retained_log_index)
        {
            self.saving_membership_change_index = None;
        }
        self.pending_membership_change_index = self
            .membership_change_indexes
            .iter()
            .rev()
            .copied()
            .find(|index| *index > committed_index)
            .and_then(NonZeroLogIndex::new);
    }

    pub fn rejected_apply_index(
        &self,
        node_id: NodeId,
    ) -> Result<Option<LogIndex>, RaftError> {
        Ok(self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?
            .rejected_apply_index())
    }

    pub fn safety_applied_index(
        &self,
        node_id: NodeId,
    ) -> Result<LogIndex, RaftError> {
        Ok(self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?
            .safety_applied_index)
    }

    /// What `node_id`'s log still holds, and the snapshot floor beneath it.
    ///
    /// The decision this answers is whether a lagging peer can be caught up
    /// from the log or has to be sent a snapshot -- see
    /// [`RaftCluster::peer_can_catch_up_from_log`]. Compaction removes from the
    /// front, so the last index alone does not answer it.
    pub fn retained_log_range(
        &self,
        node_id: NodeId,
    ) -> Result<RetainedLogRange, RaftError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        Ok(RetainedLogRange {
            first_log_index: node
                .log
                .first()
                .map(|entry| entry.log_id.index)
                .unwrap_or_default(),
            last_log_index: node
                .log
                .last()
                .map(|entry| entry.log_id.index)
                .unwrap_or_default(),
            installed_snapshot_index: node
                .installed_snapshot
                .as_ref()
                .map(|snapshot| snapshot.last_log_id.index)
                .unwrap_or_default(),
        })
    }

    /// Whether `peer_id`'s next entry is still in the leader's log.
    ///
    /// False means a snapshot: the entry the peer needs has been compacted
    /// away, which is what the second tier of
    /// [`RaftCluster::release_memory`] does deliberately under memory
    /// pressure. Asked of the leader's log, because that is what serves a
    /// follower.
    ///
    /// Note what this does **not** let anyone check: that
    /// [`RaftCluster::release_memory`]'s pressure tier floors at
    /// `safety_applied_index` rather than `applied_index`. Those two coincide
    /// in every reachable state -- `submit_apply_result` refuses a value below
    /// the safety index, so the confirmed frontier cannot be held behind the
    /// eligible one -- which makes the two equivalent there, not merely
    /// indistinguishable. #186 recorded that as "no observable"; the range is
    /// the observable, and the quantities are still the same number.
    pub fn peer_can_catch_up_from_log(&self, peer_id: NodeId) -> Result<bool, RaftError> {
        let Some(leader_id) = self.leader_id else {
            return Ok(false);
        };
        let peer = self
            .nodes
            .get(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?;
        let next_index = peer.match_index().saturating_add(1);
        let range = self.retained_log_range(leader_id)?;
        // A peer that needs nothing is trivially catchable. Without this the
        // answer for a peer at the frontier is false -- its next index is one
        // past the end -- which reads as "send it a snapshot" when there is
        // nothing to send.
        if next_index > range.last_log_index {
            return Ok(true);
        }
        Ok(range.serves(next_index))
    }

    /// The lowest index any member still needs, counting members that are
    /// currently unreachable.
    ///
    /// [`RaftCluster::min_replicated_index`] skips unhealthy peers, which is
    /// right for deciding what is replicated *now* and wrong for deciding what
    /// may be discarded: an unreachable follower comes back, and if its entries
    /// are gone it has to be sent a snapshot. When
    /// `can_trigger_snapshot` is false no snapshot can be produced, so those
    /// entries are the only way to serve it and the floor has to include it.
    fn min_index_any_member_needs(&self, leader_id: NodeId) -> Result<LogIndex, RaftError> {
        let leader = self
            .nodes
            .get(&leader_id)
            .ok_or(RaftError::NodeNotFound(leader_id))?;
        let mut lowest = leader.safety_applied_index;
        if leader.raft_role == StateRole::Leader {
            for (peer_id, peer) in self.nodes.iter() {
                if *peer_id != leader_id && peer.replica_role.can_serve_data() {
                    lowest = lowest.min(peer.match_index());
                }
            }
        }
        Ok(lowest)
    }

    pub fn min_replicated_index(
        &self,
        node_id: NodeId,
    ) -> Result<LogIndex, RaftError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        let mut replicated_index = node.safety_applied_index;
        if node.raft_role == StateRole::Leader {
            for (peer_id, peer) in self.nodes.iter() {
                if *peer_id != node_id && peer.healthy {
                    replicated_index = replicated_index.min(peer.match_index());
                }
            }
        }
        Ok(replicated_index)
    }

    /// How far this node may apply, given what the host has made durable.
    ///
    /// Every committed entry is eligible **except** that a command entry --
    /// one with `is_command` set -- may not be applied until
    /// `durable_commit_index` covers it. Entries before it stay eligible, so
    /// this holds back the command and everything after it rather than
    /// stalling the whole apply.
    ///
    /// **Why a command is different.** A command entry is the shape a host
    /// uses for an operation it has to be able to replay on restart -- a split
    /// or a merge, say. Replay is driven by the committed index, so if a
    /// command is applied and the node dies before that index is durable, the
    /// node restarts with a lower committed index and **applies the command a
    /// second time**. For a non-idempotent command that is a corruption, and
    /// no amount of care in the state machine can see it coming.
    ///
    /// The comparable engine reaches the same conclusion the same way: a
    /// committed command entry sets both `should_delay_apply` and
    /// `should_flush_meta`, which holds the apply task until the committed
    /// index has been written.
    ///
    /// This is a **query, not an enforcement** -- the host owns its durability
    /// and has to say what is durable. Pass the result to
    /// [`RaftCluster::mark_apply_task_inflight_with_fence`] to have it
    /// enforced, or compare it yourself.
    ///
    /// A host that never writes command entries gets `commit_index` every
    /// time and can ignore all of this.
    pub fn apply_eligible_through(
        &self,
        node_id: NodeId,
        durable_commit_index: LogIndex,
    ) -> Result<ApplyEligibility, RaftError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        let commit_index = node.commit_index;
        let mut eligible_through = commit_index;
        let mut held_back_at = None;

        // Scanned from just past the durable point, NOT from the engines own
        // applied index. The caller is asking about ITS durability: this model
        // advances  to  on its own, so anchoring
        // the scan there left the window empty and nothing was ever held back.
        if commit_index > durable_commit_index {
            let from = durable_commit_index.saturating_add(1);
            if let Some(start) = node.log_position_at_or_after(from) {
                for entry in &node.log[start..] {
                    let index = entry.log_id.index;
                    if index > commit_index {
                        break;
                    }
                    // No  here, and not by
                    // oversight: the scan starts at ,
                    // so every entry it reaches already satisfies that. A plant
                    // removing the extra condition changed nothing, which is
                    // how it was found to be dead -- the lower bound is what
                    // carries it, and the plant for that is moving the bound.
                    if entry.is_command {
                        eligible_through = index.saturating_sub(1);
                        held_back_at = Some(index);
                        break;
                    }
                }
            }
        }
        Ok(ApplyEligibility {
            eligible_through,
            held_back_at,
            commit_index,
            durable_commit_index,
        })
    }

    /// `mark_apply_task_inflight`, refusing to apply past what is durable.
    ///
    /// The enforced form of [`RaftCluster::apply_eligible_through`]: a host
    /// that hands this its durable committed index cannot apply a command
    /// entry that a crash could make it replay.
    ///
    /// The unchecked [`RaftCluster::mark_apply_task_inflight`] is unchanged,
    /// because a host whose commands are idempotent -- or which writes none --
    /// is paying for nothing.
    ///
    /// **What this adds is the upper bound.** A `RaftCluster` models every
    /// replica in one process and advances its own applied index, so in that
    /// model the existing lower bound already refuses anything behind it and
    /// there is no window for this to narrow. It is the host-driven apply --
    /// where the applied index is the host's to advance -- that this is for.
    pub fn mark_apply_task_inflight_with_fence(
        &mut self,
        node_id: NodeId,
        applied_index: LogIndex,
        durable_commit_index: LogIndex,
    ) -> Result<(), RaftError> {
        let eligibility = self.apply_eligible_through(node_id, durable_commit_index)?;
        if applied_index > eligibility.eligible_through {
            return Err(RaftError::InvalidRequest(format!(
                "applied_index {applied_index} is past what is durable: a command entry at \
                 {} needs a durable commit index of at least {}, and the caller said {}",
                eligibility.held_back_at.unwrap_or(applied_index),
                eligibility.held_back_at.unwrap_or(applied_index),
                durable_commit_index
            )));
        }
        self.mark_apply_task_inflight(node_id, applied_index)
    }

    pub fn mark_apply_task_inflight(
        &mut self,
        node_id: NodeId,
        applied_index: LogIndex,
    ) -> Result<(), RaftError> {
        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        if applied_index > node.commit_index {
            return Err(RaftError::InvalidRequest(format!(
                "inflight applied_index {applied_index} exceeds commit index {}",
                node.commit_index
            )));
        }
        if applied_index < node.safety_applied_index {
            return Err(RaftError::InvalidRequest(format!(
                "inflight applied_index {applied_index} is below safety applied index {}",
                node.safety_applied_index
            )));
        }
        node.applied_index = node.applied_index.max(applied_index);
        node.safety_applied_index = node
            .safety_applied_index
            .min(applied_index.saturating_sub(1));
        self.refresh_cluster_indexes();
        Ok(())
    }

    pub fn submit_apply_result(
        &mut self,
        node_id: NodeId,
        applied_index: LogIndex,
        apply_task_rejected: bool,
    ) -> Result<(), RaftError> {
        let leader_apply_rejected = {
            let node = self
                .nodes
                .get_mut(&node_id)
                .ok_or(RaftError::NodeNotFound(node_id))?;
            if applied_index < node.safety_applied_index || applied_index > node.applied_index {
                return Err(RaftError::InvalidRequest(format!(
                    "applied_index {applied_index} outside safety/applied range {}..{}",
                    node.safety_applied_index, node.applied_index
                )));
            }
            node.safety_applied_index = applied_index;
            if apply_task_rejected {
                node.rejected_apply_index =
                    std::num::NonZeroU64::new(node.safety_applied_index.saturating_add(1));
            }
            apply_task_rejected && node.raft_role == StateRole::Leader
        };
        if leader_apply_rejected {
            let transfer_target = self.closest_follower();
            if let Some(node) = self.nodes.get_mut(&node_id) {
                node.raft_role = StateRole::Follower;
            }
            if !transfer_target
                .map(|target| self.campaign(target, true).is_ok())
                .unwrap_or(false)
                && self.leader_id == Some(node_id)
            {
                self.leader_id = None;
                self.invalidate_leader_lease();
            }
        }
        let _ = self.try_install_pending_snapshot_to(node_id)?;
        self.refresh_cluster_indexes();
        Ok(())
    }

    pub fn set_prohibits_election(&mut self, prohibits_election: bool) {
        self.prohibits_election = prohibits_election;
    }

    pub fn prohibits_election(&self) -> bool {
        self.prohibits_election
    }

    pub fn campaign(
        &mut self,
        candidate_id: NodeId,
        forced: bool,
    ) -> Result<(), RaftError> {
        if !self.running && !forced {
            return Err(RaftError::InvalidRequest(
                "cannot campaign before cluster start".to_string(),
            ));
        }
        if self.prohibits_election && !forced {
            return Err(RaftError::InvalidRequest(
                "election is prohibited".to_string(),
            ));
        }
        if self.is_follower_lease_valid() && !forced {
            return Err(RaftError::InvalidRequest(
                "follower is still in leader lease".to_string(),
            ));
        }
        let candidate = self
            .nodes
            .get(&candidate_id)
            .ok_or(RaftError::NodeNotFound(candidate_id))?;
        if !candidate.replica_role.can_be_leader() {
            return Err(RaftError::InvalidRequest(format!(
                "node {} cannot become leader",
                candidate_id
            )));
        }
        if !candidate.healthy {
            return Err(RaftError::InvalidRequest(format!(
                "node {} is not healthy",
                candidate_id
            )));
        }
        if self.leader_id == Some(candidate_id) && candidate.raft_role == StateRole::Leader {
            return Ok(());
        }

        // A term that cannot be incremented cannot be campaigned in. This is
        // checked before any state is touched, so a refused campaign leaves the
        // node exactly as it was: a single peer message can drive
        // `current_term` to the largest representable value, and the increment
        // below used to overflow on the next campaign.
        let next_term = self.current_term.checked_add(1).ok_or_else(|| {
            RaftError::InvalidRequest(
                "cannot campaign: the term is already the largest representable value".to_string(),
            )
        })?;
        self.last_index_before_current_term = self.last_log_index;
        let append_leader_noop = self.running;
        self.current_term = next_term;
        self.leader_id = Some(candidate_id);
        self.vote_responses.clear();
        self.pre_vote_responses.clear();
        self.clear_reorder_queues();
        if let Some(transferee_id) = self
            .active_leader_transfer()
            .map(|transfer| transfer.transferee_id)
        {
            if transferee_id == candidate_id {
                self.complete_leader_transfer("transferee_became_leader");
            } else {
                self.abort_leader_transfer("leader_changed_before_transfer_complete");
            }
        }
        self.reset_leader_lease_epoch();
        self.invalidate_follower_lease();
        for (node_id, node) in self.nodes.iter_mut() {
            node.hard_state.current_term = self.current_term;
            node.hard_state.voted_for = Some(candidate_id);
            node.raft_role = if *node_id == candidate_id {
                StateRole::Leader
            } else if node.replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            };
        }
        // A new leader does not inherit the witness policy of the period
        // before it. Without this the commit quorum kept counting witnesses
        // across a leadership change, so a leader that CAN reach a
        // voters-only majority still committed on a quorum that witnesses --
        // which hold no data -- could complete, for the one lease tick until
        // the policy was recomputed.
        //
        // Recomputed rather than cleared, which is strictly better than
        // either: clearing would stall the degraded case for a tick, and a
        // leader taking office while it still cannot reach a voters-only
        // majority needs witnesses counted straight away.
        //
        // Before the no-op, not after: broadcasting it refreshes the cluster
        // indexes, and that is one of the two readers of this policy.
        self.refresh_witness_commit_quorum_policy();
        self.reset_replication_pipelines_for_leader(candidate_id);
        if append_leader_noop {
            self.broadcast_leader_noop()?;
        }
        Ok(())
    }

    /// The index a new entry would take, refused when there is no such index.
    ///
    /// A log already standing at the largest representable index has no next
    /// one, so minting an entry there is impossible rather than merely
    /// awkward. `restore_wal_record` is public and installs a host's log
    /// verbatim, which is how the log can arrive at the ceiling without any
    /// peer having put it there.
    fn next_log_index(&self) -> Result<LogIndex, RaftError> {
        self.last_log_index.checked_add(1).ok_or_else(|| {
            RaftError::InvalidRequest(
                "the log is already at the largest representable index, so no entry can follow it"
                    .to_string(),
            )
        })
    }

    fn broadcast_leader_noop(&mut self) -> Result<LogId, RaftError> {
        let leader_id = self.leader_id.ok_or(RaftError::NoLeader)?;
        let log_id = LogId {
            term: self.current_term,
            index: self.next_log_index()?,
        };
        let entry = LogEntry {
            log_id: log_id.clone(),
            payload: b"no-op".to_vec(),
            is_command: false,
        };
        self.last_log_index = log_id.index;
        let entry = Arc::new(entry);

        for (node_id, node) in self.nodes.iter_mut() {
            if *node_id == leader_id {
                node.append_entry(Arc::clone(&entry));
                continue;
            }
            if node.healthy && node.match_index().saturating_add(1) == entry.log_id.index {
                if node.replica_role.can_serve_data() {
                    node.append_entry(Arc::clone(&entry));
                } else if node.replica_role == ReplicaRole::Witness {
                    node.append_witness_entry(&entry, false);
                }
            }
        }
        self.refresh_cluster_indexes();
        Ok(log_id)
    }

    fn clear_election_responses(&mut self) {
        self.vote_responses.clear();
        self.pre_vote_responses.clear();
        self.election_responses_term = self.current_term;
    }

    /// Empty the accumulator when it belongs to a term that has passed.
    ///
    /// Called before recording a grant, which is the one place every grant
    /// goes through. The explicit `clear_election_responses` calls remain --
    /// they say at each site that the election is over, which is worth reading
    /// -- but correctness no longer depends on all of them being present.
    fn discard_election_responses_from_an_earlier_term(&mut self) {
        if self.election_responses_term == self.current_term {
            return;
        }
        self.vote_responses.clear();
        self.pre_vote_responses.clear();
        self.election_responses_term = self.current_term;
    }

    fn remove_election_response_from(&mut self, node_id: NodeId) {
        self.vote_responses.remove(&node_id);
        self.pre_vote_responses.remove(&node_id);
    }

    /// Drop every cached out-of-order append.
    ///
    /// Called from thirteen sites, and **eleven of them are a memory tidy-up
    /// rather than a correctness guarantee**: `drain_reordered_appends` replays
    /// each cached request through
    /// [`RaftCluster::append_entries_with_membership_change_indexes_to`], which
    /// re-validates the term, so an append cached in an earlier term is refused
    /// on replay whether or not the queue was emptied first. Deleting any one of
    /// those eleven leaves the whole suite passing, and that is the reason --
    /// there is nothing there to defend.
    ///
    /// The two that **are** load-bearing are the ones where the leader changes
    /// and the term does not: the cached entry's term still matches, so the
    /// replay's term check cannot refuse it and only this call drops it. They
    /// are the append path's own leader-change branch, covered by
    /// `append_entries_reorder_queue_is_cleared_on_leader_change`, and
    /// `observe_snapshot_leader`'s, covered by
    /// `tests/reorder_queue_clears.rs`. Both tests were checked by deleting the
    /// call they defend; a test for this that advances the term instead passes
    /// with the call gone and asserts nothing.
    fn clear_reorder_queues(&mut self) {
        self.reorder_queues.clear();
    }

    fn clear_reorder_queue_for(&mut self, node_id: NodeId) {
        self.reorder_queues.remove(&node_id);
    }

    fn become_leader_current_term(
        &mut self,
        candidate_id: NodeId,
    ) -> Result<(), RaftError> {
        let candidate = self
            .nodes
            .get(&candidate_id)
            .ok_or(RaftError::NodeNotFound(candidate_id))?;
        if !candidate.replica_role.can_be_leader() {
            return Err(RaftError::InvalidRequest(format!(
                "node {} cannot become leader",
                candidate_id
            )));
        }
        if !candidate.healthy {
            return Err(RaftError::InvalidRequest(format!(
                "node {} is not healthy",
                candidate_id
            )));
        }
        self.leader_id = Some(candidate_id);
        self.last_index_before_current_term = self.last_log_index;
        self.clear_election_responses();
        self.clear_reorder_queues();
        self.reset_leader_lease_epoch();
        self.invalidate_follower_lease();
        for (node_id, node) in self.nodes.iter_mut() {
            node.hard_state.current_term = self.current_term;
            node.hard_state.voted_for = Some(candidate_id);
            node.raft_role = if *node_id == candidate_id {
                StateRole::Leader
            } else if node.replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            };
        }
        self.reset_replication_pipelines_for_leader(candidate_id);
        if self.running && self.last_index_before_current_term > 0 {
            self.propose(b"no-op".to_vec())?;
        }
        Ok(())
    }

    fn start_vote_after_pre_vote_quorum(
        &mut self,
        candidate_id: NodeId,
    ) -> Result<(), RaftError> {
        let candidate = self
            .nodes
            .get(&candidate_id)
            .ok_or(RaftError::NodeNotFound(candidate_id))?;
        if !candidate.replica_role.can_be_leader() {
            return Err(RaftError::InvalidRequest(format!(
                "node {} cannot become candidate",
                candidate_id
            )));
        }
        if !candidate.healthy {
            return Err(RaftError::InvalidRequest(format!(
                "node {} is not healthy",
                candidate_id
            )));
        }

        self.current_term = self.current_term.saturating_add(1);
        self.leader_id = None;
        self.last_index_before_current_term = self.last_log_index;
        self.clear_election_responses();
        self.clear_reorder_queues();
        self.reset_leader_lease_epoch();
        self.invalidate_follower_lease();
        for (node_id, node) in self.nodes.iter_mut() {
            node.hard_state.current_term = self.current_term;
            node.hard_state.voted_for = Some(candidate_id);
            node.raft_role = if *node_id == candidate_id {
                StateRole::Candidate
            } else if node.replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            };
        }
        self.vote_responses.insert(candidate_id, true);
        Ok(())
    }

    pub fn timeout_now(
        &mut self,
        from: NodeId,
        target: NodeId,
    ) -> Result<TimeoutNowResponse, RaftError> {
        let (role, replica_role, term) = {
            let node = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            (
                node.raft_role,
                node.replica_role,
                node.hard_state.current_term,
            )
        };
        if role != StateRole::Follower || !replica_role.can_be_leader() {
            return Ok(TimeoutNowResponse {
                node_id: target,
                from,
                campaigned: false,
                term,
                leader_id: self.leader_id,
                reason: format!("timeout_now_ignored_{replica_role:?}"),
            });
        }

        self.campaign(target, true)?;
        Ok(TimeoutNowResponse {
            node_id: target,
            from,
            campaigned: true,
            term: self.current_term,
            leader_id: self.leader_id,
            reason: "timeout_now_campaign".to_string(),
        })
    }

    pub fn step(&mut self, message: Message) -> Result<StepResult, RaftError> {
        match message {
            Message::Admin { command } => self.step_admin(command),
            Message::Propose { payload, options } => self
                .propose_with_options(payload, options)
                .map(StepResult::Proposed),
            Message::Membership { operation } => {
                let mut executor = MembershipExecutor::new();
                executor
                    .execute(self, operation)
                    .map(StepResult::Membership)
            }
            Message::AutoPromoteLearner { learner_id } => self
                .auto_promote_learner(learner_id)
                .map(StepResult::AutoPromoteLearner),
            Message::CatchUpPeer { peer_id } => self
                .catch_up_peer(peer_id)
                .map(StepResult::CatchUpPeer),
            Message::PreVote { candidate_id } => {
                self.pre_vote(candidate_id).map(StepResult::PreVote)
            }
            Message::AppendEntries { target, request } => self
                .append_entries_to(target, request)
                .map(StepResult::AppendEntries),
            Message::AppendEntriesResponse {
                local_node_id,
                peer_id,
                response,
            } => self
                .handle_append_entries_response(local_node_id, peer_id, response)
                .map(|()| StepResult::Handled),
            Message::Vote { target, request } => {
                self.vote_to(target, request).map(StepResult::Vote)
            }
            Message::VoteResponse {
                local_node_id,
                peer_id,
                response,
                pre_vote,
            } => match peer_id {
                Some(peer_id) => self
                    .handle_vote_response_from(local_node_id, peer_id, response, pre_vote)
                    .map(|()| StepResult::Handled),
                None => self
                    .handle_vote_response(local_node_id, response, pre_vote)
                    .map(|()| StepResult::Handled),
            },
            Message::InstallSnapshot { target, request } => self
                .install_snapshot_chunk_to(target, request)
                .map(StepResult::InstallSnapshot),
            Message::InstallSnapshotResponse {
                local_node_id,
                peer_id,
                response,
            } => self
                .handle_install_snapshot_response(local_node_id, peer_id, response)
                .map(|()| StepResult::Handled),
            Message::NetworkError { peer_id } => self
                .record_network_error_for(peer_id)
                .map(|()| StepResult::Handled),
            Message::SnapshotFinish {
                peer_id,
                accepted,
                committed_index,
            } => self
                .handle_snapshot_finish_from(peer_id, accepted, committed_index)
                .map(|()| StepResult::Handled),
            Message::SnapshotProgress {
                peer_id,
                remote_receiving,
                elapsed_since_last_receiving_ms,
                send_timeout_ms,
            } => self
                .update_snapshot_progress_from(
                    peer_id,
                    remote_receiving,
                    elapsed_since_last_receiving_ms,
                    send_timeout_ms,
                )
                .map(|_| StepResult::Handled),
            Message::ReadIndex { request } => {
                self.read_index(request).map(StepResult::ReadIndex)
            }
            Message::TimeoutNow { from, target } => self
                .timeout_now(from, target)
                .map(StepResult::TimeoutNow),
        }
    }

    fn step_admin(
        &mut self,
        command: AdminCommand,
    ) -> Result<StepResult, RaftError> {
        match command {
            AdminCommand::Campaign {
                candidate_id,
                forced,
            } => self
                .campaign(candidate_id, forced)
                .map(|()| StepResult::Handled),
            AdminCommand::TransferLeader { target } => self
                .transfer_leader(target)
                .map(|()| StepResult::Handled),
            AdminCommand::CompleteLeaderTransfer => self
                .try_complete_leader_transfer()
                .map(StepResult::LeaderTransferCompleted),
            AdminCommand::AbortLeaderTransfer { reason } => Ok(
                StepResult::LeaderTransferAborted(self.abort_leader_transfer(reason)),
            ),
            AdminCommand::FireFatalEvent { node_id, .. } => {
                Ok(StepResult::FatalEvent(self.apply_fatal_event(node_id)?))
            }
            AdminCommand::StepDown { transferee } => {
                self.step_down(transferee).map(StepResult::StepDown)
            }
            AdminCommand::Resign { reason } => self
                .resign_leader(&reason)
                .map(StepResult::LeaderResigned),
            AdminCommand::TriggerSnapshot => self
                .trigger_snapshot()
                .map(StepResult::SnapshotTriggered),
            AdminCommand::SnapshotReady {
                snapshot_id,
                success,
            } => self
                .handle_snapshot_ready(&snapshot_id, success)
                .map(|()| StepResult::Handled),
            AdminCommand::SnapshotApplied { snapshot_id } => self
                .complete_snapshot_trigger(&snapshot_id)
                .map(|()| StepResult::Handled),
            AdminCommand::BeginSnapshotSend {
                peer_id,
                snapshot_id,
                snapshot_index,
                total_chunks,
            } => self
                .begin_snapshot_send_to(peer_id, snapshot_id, snapshot_index, total_chunks)
                .map(|()| StepResult::Handled),
            AdminCommand::RecordSnapshotChunkSent { peer_id, bytes } => self
                .record_snapshot_chunk_sent_to(peer_id, bytes)
                .map(|()| StepResult::Handled),
            AdminCommand::AcknowledgeSnapshotChunk { peer_id } => self
                .acknowledge_snapshot_chunk_to(peer_id)
                .map(|()| StepResult::Handled),
            AdminCommand::RetrySnapshotChunk { peer_id } => self
                .retry_snapshot_chunk_to(peer_id)
                .map(|()| StepResult::Handled),
            AdminCommand::CancelSnapshotSend { peer_id } => self
                .cancel_snapshot_send_to(peer_id)
                .map(|()| StepResult::Handled),
            AdminCommand::BeginSnapshotInstall {
                peer_id,
                snapshot_id,
                snapshot_index,
                total_chunks,
            } => self
                .begin_snapshot_install_from(peer_id, snapshot_id, snapshot_index, total_chunks)
                .map(|()| StepResult::Handled),
            AdminCommand::ReceiveSnapshotChunk {
                peer_id,
                bytes,
                done,
            } => self
                .receive_snapshot_chunk_from(peer_id, bytes, done)
                .map(|()| StepResult::Handled),
            AdminCommand::RollbackSnapshotInstall { peer_id } => self
                .rollback_snapshot_install_from(peer_id)
                .map(|()| StepResult::Handled),
            AdminCommand::ApplyResult {
                node_id,
                applied_index,
                rejected,
            } => self
                .submit_apply_result(node_id, applied_index, rejected)
                .map(|()| StepResult::Handled),
            AdminCommand::ApplyTaskInflight {
                node_id,
                applied_index,
            } => self
                .mark_apply_task_inflight(node_id, applied_index)
                .map(|()| StepResult::Handled),
            AdminCommand::StabledResult {
                first_index,
                last_index,
                stabled_membership_change_index,
            } => self
                .submit_stabled_result(first_index, last_index, stabled_membership_change_index)
                .map(|_| StepResult::Handled),
            AdminCommand::Replicated { peer_id, success } => self
                .record_replication_task_result_for(peer_id, success)
                .map(|_| StepResult::Handled),
            AdminCommand::CompactLogsThrough { log_index } => Ok(
                StepResult::CompactedLogs(self.compact_logs_through(log_index)),
            ),
            AdminCommand::CompactLogsWithStorageFence { log_index, fence } => self
                .compact_logs_with_storage_fence(log_index, fence)
                .map(StepResult::FencedCompaction),
            AdminCommand::CheckpointSnapshot {
                target,
                snapshot_id,
            } => self
                .checkpoint_snapshot(target, snapshot_id)
                .map(StepResult::CheckpointedSnapshot),
            AdminCommand::WitnessQuorum { acknowledgements } => Ok(
                StepResult::WitnessQuorum(self.witness_quorum_report(acknowledgements)),
            ),
            AdminCommand::PartitionPeer { peer_id } => self
                .partition_peer(peer_id)
                .map(|()| StepResult::Handled),
            AdminCommand::HealPeer { peer_id } => {
                self.heal_peer(peer_id).map(StepResult::CatchUpPeer)
            }
            AdminCommand::ReceiveOutOfOrderAppend { peer_id, entry } => self
                .receive_out_of_order_append_for(peer_id, entry)
                .map(|()| StepResult::Handled),
            AdminCommand::ExpirePeerReorderQueue { peer_id } => self
                .expire_peer_reorder_queue(peer_id)
                .map(StepResult::CompactedLogs),
            AdminCommand::SetNodeHealthy { node_id, healthy } => self
                .set_node_healthy(node_id, healthy)
                .map(|()| StepResult::Handled),
            AdminCommand::SetLeaderLeaseValid { valid } => {
                self.set_leader_lease_valid(valid);
                Ok(StepResult::Handled)
            }
            AdminCommand::ReceiveLeaderLeaseConfirmation {
                node_id,
                confirmation_epoch,
                duration_ms,
            } => {
                let confirmed = match duration_ms {
                    Some(duration_ms) => self.receive_leader_lease_confirmation_with_duration(
                        node_id,
                        confirmation_epoch,
                        duration_ms,
                    ),
                    None => self.receive_leader_lease_confirmation(node_id, confirmation_epoch),
                };
                Ok(StepResult::LeaderLeaseConfirmed(confirmed))
            }
            AdminCommand::TickLeaderLease { elapsed_ms } => Ok(
                StepResult::LeaderLeaseExpired(self.tick_leader_lease(elapsed_ms)),
            ),
            AdminCommand::ReceiveFollowerLease { epoch } => Ok(
                StepResult::FollowerLeaseReceived(self.receive_follower_lease_item(epoch)),
            ),
            AdminCommand::TickFollowerLease { elapsed_ms } => Ok(
                StepResult::FollowerLeaseExpired(self.tick_follower_lease(elapsed_ms)),
            ),
            AdminCommand::ProhibitsElection { prohibits } => {
                self.set_prohibits_election(prohibits);
                Ok(StepResult::Handled)
            }
            AdminCommand::IgnoreWitness { ignore } => {
                self.set_ignore_witness(ignore);
                Ok(StepResult::Handled)
            }
            AdminCommand::ReleaseMemory => self
                .release_memory()
                .map(StepResult::ReleasedMemory),
        }
    }

    pub fn step_batch(
        &mut self,
        messages: Vec<Message>,
    ) -> Result<Vec<StepResult>, RaftError> {
        messages
            .into_iter()
            .map(|message| self.step(message))
            .collect()
    }

    pub fn pre_vote(&self, candidate_id: NodeId) -> Result<VoteResponse, RaftError> {
        let candidate = self
            .nodes
            .get(&candidate_id)
            .ok_or(RaftError::NodeNotFound(candidate_id))?;
        if self.prohibits_election {
            return Ok(VoteResponse {
                term: self.current_term,
                vote_granted: false,
                reason: "election_prohibited".to_string(),
            });
        }
        if !self.config.enable_pre_vote {
            return Ok(VoteResponse {
                term: self.current_term,
                vote_granted: false,
                reason: "pre_vote_disabled".to_string(),
            });
        }
        if !candidate.replica_role.can_be_leader() {
            return Ok(VoteResponse {
                term: self.current_term,
                vote_granted: false,
                reason: "candidate_cannot_be_leader".to_string(),
            });
        }
        if !candidate.healthy {
            return Ok(VoteResponse {
                term: self.current_term,
                vote_granted: false,
                reason: "candidate_unhealthy".to_string(),
            });
        }
        // The granted term is the one the candidate would campaign in. When it
        // is not representable there is no term to grant, so this refuses
        // rather than reporting the current one: a grant carrying
        // `current_term` is a pre-vote for a term that has already been used.
        let Some(next_term) = self.current_term.checked_add(1) else {
            return Ok(VoteResponse {
                term: self.current_term,
                vote_granted: false,
                reason: "term_exhausted".to_string(),
            });
        };
        Ok(VoteResponse {
            term: next_term,
            vote_granted: true,
            reason: "pre_vote_granted".to_string(),
        })
    }

    pub fn vote_to(
        &mut self,
        target: NodeId,
        request: VoteRequest,
    ) -> Result<VoteResponse, RaftError> {
        if request.group_id != self.group_id {
            return Ok(VoteResponse {
                term: self.current_term.max(request.term),
                vote_granted: false,
                reason: "group_id_mismatch".to_string(),
            });
        }
        let target_replica_role = {
            let target_node = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            target_node.replica_role
        };
        if !target_replica_role.participates_in_quorum() {
            return Ok(VoteResponse {
                term: self.current_term.max(request.term),
                vote_granted: false,
                reason: "target_cannot_vote".to_string(),
            });
        }
        self.observe_vote_request_candidate(target, request.candidate_id, request.pre_vote);
        let (target_in_lease, target_current_term) = {
            let target_node = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            (
                request.term > target_node.hard_state.current_term
                    && !request.force
                    && self.config.enable_lease_read
                    && if target_node.raft_role == StateRole::Leader {
                        self.leader_lease_valid
                    } else {
                        self.is_follower_lease_valid()
                    },
                target_node.hard_state.current_term,
            )
        };
        if target_in_lease {
            return Ok(VoteResponse {
                term: target_current_term,
                vote_granted: false,
                reason: "in_lease".to_string(),
            });
        }
        if request.pre_vote {
            if !self.config.enable_pre_vote {
                return Ok(VoteResponse {
                    term: target_current_term,
                    vote_granted: false,
                    reason: "pre_vote_disabled".to_string(),
                });
            }
            let Some(candidate) = self.nodes.get(&request.candidate_id) else {
                return Ok(VoteResponse {
                    term: target_current_term,
                    vote_granted: false,
                    reason: "candidate_not_member".to_string(),
                });
            };
            if !candidate.replica_role.can_be_leader() {
                return Ok(VoteResponse {
                    term: target_current_term,
                    vote_granted: false,
                    reason: "candidate_cannot_be_leader".to_string(),
                });
            }
            if !candidate.healthy {
                return Ok(VoteResponse {
                    term: target_current_term,
                    vote_granted: false,
                    reason: "candidate_unhealthy".to_string(),
                });
            }
            let target_node = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            if request.term <= target_node.hard_state.current_term {
                return Ok(VoteResponse {
                    term: target_node.hard_state.current_term,
                    vote_granted: false,
                    reason: "stale_pre_vote_term".to_string(),
                });
            }
            if !target_node.is_fresh_candidate_log(request.last_log_id.as_ref()) {
                return Ok(VoteResponse {
                    term: target_node.hard_state.current_term,
                    vote_granted: false,
                    reason: "candidate_log_stale".to_string(),
                });
            }
            return Ok(VoteResponse {
                term: request.term,
                vote_granted: true,
                reason: "pre_vote_granted".to_string(),
            });
        }
        {
            let Some(candidate) = self.nodes.get(&request.candidate_id) else {
                return Ok(VoteResponse {
                    term: self.current_term.max(request.term),
                    vote_granted: false,
                    reason: "candidate_not_member".to_string(),
                });
            };
            if !candidate.replica_role.can_be_leader() {
                return Ok(VoteResponse {
                    term: self.current_term.max(request.term),
                    vote_granted: false,
                    reason: "candidate_cannot_be_leader".to_string(),
                });
            }
            if !candidate.healthy {
                return Ok(VoteResponse {
                    term: self.current_term.max(request.term),
                    vote_granted: false,
                    reason: "candidate_unhealthy".to_string(),
                });
            }
        }
        if request.term > self.current_term {
            self.current_term = request.term;
            self.leader_id = None;
            self.clear_reorder_queues();
            self.invalidate_follower_lease();
            self.invalidate_leader_lease();
            let target_node = self
                .nodes
                .get_mut(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            target_node.hard_state.current_term = request.term;
            target_node.hard_state.voted_for = None;
            for node in self.nodes.values_mut() {
                if node.replica_role == ReplicaRole::Learner {
                    node.raft_role = StateRole::Learner;
                } else {
                    node.raft_role = StateRole::Follower;
                }
            }
        }
        let target_node = self
            .nodes
            .get(&target)
            .ok_or(RaftError::NodeNotFound(target))?;
        let known_leader_blocks_vote = self.leader_id.is_some();
        if known_leader_blocks_vote
            && target_node.hard_state.voted_for != Some(request.candidate_id)
        {
            return Ok(VoteResponse {
                term: target_node.hard_state.current_term,
                vote_granted: false,
                reason: "known_leader".to_string(),
            });
        }
        if !target_node.is_fresh_candidate_log(request.last_log_id.as_ref()) {
            return Ok(VoteResponse {
                term: self.current_term.max(request.term),
                vote_granted: false,
                reason: "candidate_log_stale".to_string(),
            });
        }
        let mut reset_election_leases = false;
        let response_term = {
            let target_node = self
                .nodes
                .get_mut(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            if request.term < target_node.hard_state.current_term {
                return Ok(VoteResponse {
                    term: target_node.hard_state.current_term,
                    vote_granted: false,
                    reason: "stale_term".to_string(),
                });
            }
            if request.term > target_node.hard_state.current_term {
                target_node.hard_state.current_term = request.term;
                target_node.hard_state.voted_for = None;
                reset_election_leases = true;
            }
            if known_leader_blocks_vote
                && target_node.hard_state.voted_for != Some(request.candidate_id)
            {
                return Ok(VoteResponse {
                    term: target_node.hard_state.current_term,
                    vote_granted: false,
                    reason: "known_leader".to_string(),
                });
            }
            if target_node
                .hard_state
                .voted_for
                .is_some_and(|voted_for| voted_for != request.candidate_id)
            {
                return Ok(VoteResponse {
                    term: target_node.hard_state.current_term,
                    vote_granted: false,
                    reason: "already_voted".to_string(),
                });
            }
            target_node.hard_state.voted_for = Some(request.candidate_id);
            target_node.hard_state.current_term
        };
        if reset_election_leases {
            self.clear_reorder_queues();
            self.invalidate_follower_lease();
            self.invalidate_leader_lease();
        }
        self.current_term = self.current_term.max(response_term);
        Ok(VoteResponse {
            term: response_term,
            vote_granted: true,
            reason: "vote_granted".to_string(),
        })
    }

    fn observe_vote_request_candidate(
        &mut self,
        target: NodeId,
        candidate_id: NodeId,
        pre_vote: bool,
    ) {
        let target_is_leader = self
            .nodes
            .get(&target)
            .is_some_and(|node| node.raft_role == StateRole::Leader);
        if !target_is_leader {
            return;
        }
        if let Some(candidate) = self.nodes.get_mut(&candidate_id) {
            if candidate.replica_role.can_be_leader() {
                candidate.raft_role = if pre_vote {
                    StateRole::PreCandidate
                } else {
                    StateRole::Candidate
                };
            }
        }
    }

    pub fn handle_vote_response(
        &mut self,
        local_node_id: NodeId,
        response: VoteResponse,
        pre_vote: bool,
    ) -> Result<(), RaftError> {
        self.handle_vote_response_inner(local_node_id, None, response, pre_vote)
    }

    pub fn handle_vote_response_from(
        &mut self,
        local_node_id: NodeId,
        peer_id: NodeId,
        response: VoteResponse,
        pre_vote: bool,
    ) -> Result<(), RaftError> {
        self.handle_vote_response_inner(local_node_id, Some(peer_id), response, pre_vote)
    }

    fn handle_vote_response_inner(
        &mut self,
        local_node_id: NodeId,
        peer_id: Option<NodeId>,
        response: VoteResponse,
        pre_vote: bool,
    ) -> Result<(), RaftError> {
        self.nodes
            .get(&local_node_id)
            .ok_or(RaftError::NodeNotFound(local_node_id))?;
        if response.term <= self.current_term {
            if let Some(peer_id) = peer_id {
                self.record_vote_response(local_node_id, peer_id, response.vote_granted, pre_vote)?;
            }
            return Ok(());
        }
        if let Some(peer_id) = peer_id {
            if !self.peer_response_is_active(peer_id)? {
                return Ok(());
            }
        }
        if pre_vote && response.vote_granted {
            if let Some(peer_id) = peer_id {
                self.record_vote_response(local_node_id, peer_id, true, pre_vote)?;
            }
            return Ok(());
        }
        self.current_term = response.term;
        self.leader_id = None;
        self.clear_reorder_queues();
        self.invalidate_follower_lease();
        self.invalidate_leader_lease();
        self.clear_election_responses();
        for node in self.nodes.values_mut() {
            node.hard_state.current_term = response.term;
            node.hard_state.voted_for = None;
            node.raft_role = if node.replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            };
        }
        Ok(())
    }

    fn record_vote_response(
        &mut self,
        local_node_id: NodeId,
        peer_id: NodeId,
        granted: bool,
        pre_vote: bool,
    ) -> Result<(), RaftError> {
        let peer = self
            .nodes
            .get(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?;
        if !peer.replica_role.participates_in_quorum()
            || (self.ignore_witness && peer.replica_role == ReplicaRole::Witness)
        {
            return Ok(());
        }
        // Before anything is counted: a grant belongs to the term it was given
        // for, and this is the single place every grant passes through.
        self.discard_election_responses_from_an_earlier_term();
        if pre_vote {
            self.pre_vote_responses.entry(local_node_id).or_insert(true);
            self.pre_vote_responses.insert(peer_id, granted);
        } else {
            self.vote_responses.entry(local_node_id).or_insert(true);
            self.vote_responses.insert(peer_id, granted);
        }

        let votes = if pre_vote {
            &self.pre_vote_responses
        } else {
            &self.vote_responses
        };
        let membership = self.membership();
        let granted_ids = votes
            .iter()
            .filter_map(|(node_id, granted)| granted.then_some(*node_id));
        if membership.quorum_reached_with_witness_policy(granted_ids, self.ignore_witness) {
            if pre_vote {
                self.start_vote_after_pre_vote_quorum(local_node_id)?;
            } else {
                self.become_leader_current_term(local_node_id)?;
            }
            return Ok(());
        }

        let rejected = votes.values().filter(|granted| !**granted).count();
        let participants = membership.voters.len() + membership.witnesses.len();
        if rejected
            > participants
                .saturating_sub(membership.quorum_size_with_witness_policy(self.ignore_witness))
        {
            self.leader_id = None;
            self.invalidate_follower_lease();
            self.invalidate_leader_lease();
            self.clear_election_responses();
            if let Some(node) = self.nodes.get_mut(&local_node_id) {
                node.raft_role = StateRole::Follower;
            }
        }
        Ok(())
    }

    pub fn handle_append_entries_response(
        &mut self,
        local_node_id: NodeId,
        peer_id: NodeId,
        response: AppendEntriesResponse,
    ) -> Result<(), RaftError> {
        self.handle_append_entries_response_inner(local_node_id, peer_id, response, true, true)
    }

    /// `recompute_aggregates` exists so a caller applying a whole round of
    /// responses can recompute the two group-wide aggregates -- the commit
    /// index and the leader-lease quorum -- once at the end, instead of once
    /// per response.
    ///
    /// Both walk every node: `refresh_commit_index` collects, sorts and
    /// re-walks the node set, and `leader_lease_quorum_reached` walks every
    /// confirmation and looks up its node. Doing either per response makes a
    /// round of N responses cost O(N^2). Both results depend only on the final
    /// state, so the intermediate passes cannot change the outcome -- only how
    /// long it takes to reach it.
    ///
    /// `record_lease_confirmation` is false when the caller owns a fresh lease
    /// epoch and records only the successful responses itself.
    fn handle_append_entries_response_inner(
        &mut self,
        local_node_id: NodeId,
        peer_id: NodeId,
        response: AppendEntriesResponse,
        recompute_aggregates: bool,
        record_lease_confirmation: bool,
    ) -> Result<(), RaftError> {
        self.nodes
            .get(&local_node_id)
            .ok_or(RaftError::NodeNotFound(local_node_id))?;
        if response.term > self.current_term && !self.peer_response_is_active(peer_id)? {
            return Ok(());
        }
        self.mark_peer_active(peer_id)?;
        if let Some(peer) = self.nodes.get_mut(&peer_id) {
            if peer_id != local_node_id && peer.replica_role.can_be_leader() {
                peer.raft_role = StateRole::Follower;
            } else if peer.replica_role == ReplicaRole::Learner {
                peer.raft_role = StateRole::Learner;
            }
        }
        if response.term > self.current_term {
            self.current_term = response.term;
            self.leader_id = None;
            self.clear_reorder_queues();
            self.invalidate_follower_lease();
            self.invalidate_leader_lease();
            self.abort_leader_transfer("append_response_high_term");
            for node in self.nodes.values_mut() {
                node.hard_state.current_term = response.term;
                node.hard_state.voted_for = None;
                node.raft_role = if node.replica_role == ReplicaRole::Learner {
                    StateRole::Learner
                } else {
                    StateRole::Follower
                };
            }
            return Ok(());
        }
        if record_lease_confirmation
            && response.lease_confirmation_epoch > 0
            && response.lease_duration_ms > 0
        {
            let _ = self.receive_leader_lease_confirmation_inner(
                peer_id,
                response.lease_confirmation_epoch,
                response.lease_duration_ms,
                recompute_aggregates,
            );
        } else if record_lease_confirmation && self.config.enable_lease_read {
            self.record_leader_lease_confirmation_inner(peer_id, recompute_aggregates);
        }
        let mut append_response_result = Ok(());
        if let Some(pipeline) = self.peer_pipelines.get_mut(&peer_id) {
            pipeline.update_snapshot_progress(
                response.snapshot_state == SnapshotState::Receiving,
                self.config.heartbeat_interval_ms.max(1),
                self.config.election_timeout_ms.max(1),
            );
            append_response_result = pipeline.handle_append_response(&response);
            if recompute_aggregates {
                self.refresh_commit_index();
            }
        }
        if let Some(required_snapshot_index) = response.require_snapshot {
            self.trigger_new_snapshot_if_leader_snapshot_is_stale(
                peer_id,
                required_snapshot_index,
            )?;
        }
        let retry_append_after_rejection = match &append_response_result {
            Err(RaftError::InvalidRequest(reason))
                if !response.success && reason == "append rejected by peer pipeline" =>
            {
                self.leader_id.is_some()
                    && self
                        .peer_pipelines
                        .get(&peer_id)
                        .map(|pipeline| {
                            let status = pipeline.status();
                            !status.paused
                                && !status.snapshot_sending
                                && !status.snapshot_installing
                                && status.required_snapshot_index == status.acked_snapshot_index
                        })
                        .unwrap_or(false)
            }
            _ => false,
        };
        match append_response_result {
            Err(RaftError::InvalidRequest(reason))
                if !response.success && reason == "append rejected by peer pipeline" => {}
            other => other?,
        }
        if retry_append_after_rejection {
            let _ = self.catch_up_peer_with_reason(peer_id, "append_reject_retry")?;
        }
        if response.success {
            self.maybe_auto_promote_zero_lag_learner(peer_id)?;
        }
        if response.success
            && self
                .active_leader_transfer()
                .is_some_and(|transfer| transfer.transferee_id == peer_id)
            && response.match_index >= self.last_log_index
        {
            self.campaign(peer_id, true)?;
        }
        Ok(())
    }

    fn trigger_new_snapshot_if_leader_snapshot_is_stale(
        &mut self,
        peer_id: NodeId,
        required_snapshot_index: LogIndex,
    ) -> Result<(), RaftError> {
        let Some(leader_id) = self.leader_id else {
            return Ok(());
        };
        let leader_snapshot_index = self
            .nodes
            .get(&leader_id)
            .and_then(|leader| leader.installed_snapshot.as_ref())
            .map(|snapshot| snapshot.last_log_id.index)
            .unwrap_or_default();
        if leader_snapshot_index >= required_snapshot_index {
            return Ok(());
        }
        if let Some(pipeline) = self.peer_pipelines.get_mut(&peer_id) {
            pipeline.cancel_snapshot_send_for_new_snapshot();
        }
        if !self.snapshot_trigger_status().in_progress {
            let _ = self.trigger_snapshot()?;
        }
        Ok(())
    }

    fn maybe_auto_promote_zero_lag_learner(
        &mut self,
        learner_id: NodeId,
    ) -> Result<(), RaftError> {
        let should_promote = self
            .nodes
            .get(&learner_id)
            .map(|node| {
                node.replica_role == ReplicaRole::Learner
                    && node.auto_promote
                    && node.match_index() > 0
                    && node.match_index() >= self.last_log_index
            })
            .unwrap_or(false);
        if should_promote {
            if self.membership_change_fence_active() {
                if let Some(learner) = self.nodes.get_mut(&learner_id) {
                    learner.auto_promote_state = LearnerAutoPromoteState::Promoting;
                }
            } else {
                self.promote_peer(learner_id)?;
            }
        }
        Ok(())
    }

    pub fn handle_install_snapshot_response(
        &mut self,
        local_node_id: NodeId,
        peer_id: NodeId,
        response: InstallSnapshotResponse,
    ) -> Result<(), RaftError> {
        self.nodes
            .get(&local_node_id)
            .ok_or(RaftError::NodeNotFound(local_node_id))?;
        if response.term > self.current_term && !self.peer_response_is_active(peer_id)? {
            return Ok(());
        }
        if response.term <= self.current_term {
            if response.term == self.current_term {
                let snapshot_send_active = self
                    .peer_pipelines
                    .get(&peer_id)
                    .map(|pipeline| pipeline.status().snapshot_sending)
                    .unwrap_or(false);
                if snapshot_send_active {
                    self.handle_snapshot_finish_from(
                        peer_id,
                        response.accepted,
                        response.committed_index,
                    )?;
                    if !response.accepted && !self.snapshot_trigger_status().in_progress {
                        let _ = self.trigger_snapshot()?;
                    }
                }
            }
            return Ok(());
        }
        self.current_term = response.term;
        self.leader_id = None;
        self.clear_reorder_queues();
        self.invalidate_follower_lease();
        self.invalidate_leader_lease();
        self.abort_leader_transfer("snapshot_response_high_term");
        for node in self.nodes.values_mut() {
            node.hard_state.current_term = response.term;
            node.hard_state.voted_for = None;
            node.raft_role = if node.replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            };
        }
        Ok(())
    }

    pub fn propose(&mut self, payload: Payload) -> Result<LogId, RaftError> {
        self.propose_with_options(payload, ProposeOptions::default())
    }

    /// Proposes several payloads while growing replica logs once for the batch.
    pub fn propose_batch(&mut self, payloads: Vec<Payload>) -> Result<Vec<LogId>, RaftError> {
        self.propose_batch_with_options(payloads, ProposeOptions::default())
    }

    /// [`Self::propose_batch`], with the same options applied to every payload.
    pub fn propose_batch_with_options(
        &mut self,
        payloads: Vec<Payload>,
        options: ProposeOptions,
    ) -> Result<Vec<LogId>, RaftError> {
        self.reserve_proposal_batch(payloads.len());
        let mut log_ids = Vec::with_capacity(payloads.len());
        for payload in payloads {
            log_ids.push(self.propose_with_options(payload, options.clone())?);
        }
        Ok(log_ids)
    }

    pub(crate) fn reserve_proposal_batch(&mut self, proposal_count: usize) {
        if proposal_count == 0 {
            return;
        }
        for node in self.nodes.values_mut().filter(|node| node.healthy) {
            node.log.reserve(proposal_count);
        }
    }

    /// Proposes a membership change, reporting which of the two things
    /// happened.
    ///
    /// Only one configuration change may be pending -- in the log and not yet
    /// applied -- at a time. A second one is appended as an **ordinary entry**
    /// and does not move the membership, which `propose_with_options` cannot
    /// tell a caller because it returns only a `LogId`. A host that proposed a
    /// change, got `Ok`, and assumed the membership was moving would wait for
    /// something that is never going to happen.
    ///
    /// Shaped after [`RaftCluster::transfer_leader_outcome`], which exists for
    /// the same reason.
    pub fn propose_membership_change(
        &mut self,
        payload: Payload,
    ) -> Result<MembershipProposalOutcome, RaftError> {
        let pending_before = self.pending_membership_change_index();
        let log_id = self.propose_with_options(
            payload,
            ProposeOptions {
                expected_term: None,
                is_command: false,
                is_membership_change: true,
            },
        )?;
        if self.pending_membership_change_index() == Some(log_id.index) {
            return Ok(MembershipProposalOutcome::Accepted {
                index: log_id.index,
            });
        }
        Ok(MembershipProposalOutcome::Downgraded {
            index: log_id.index,
            pending_at: self
                .pending_membership_change_index()
                .or(pending_before)
                .unwrap_or_default(),
        })
    }

    pub fn propose_with_options(
        &mut self,
        payload: Payload,
        options: ProposeOptions,
    ) -> Result<LogId, RaftError> {
        if !options.is_membership_change {
            if let Some(expected_term) = options.expected_term {
                if expected_term != self.current_term {
                    return Err(RaftError::InvalidRequest(format!(
                        "expected term {} does not match current term {}",
                        expected_term, self.current_term
                    )));
                }
            }
        }
        let leader_id = self.leader_id.ok_or(RaftError::NoLeader)?;
        self.require_running("propose")?;
        if payload.len() as u64 > self.config.max_payload_bytes {
            return Err(RaftError::InvalidRequest(
                "payload exceeds max_payload_bytes".to_string(),
            ));
        }
        let leader = self
            .nodes
            .get(&leader_id)
            .ok_or(RaftError::NodeNotFound(leader_id))?;
        if !leader.healthy {
            return Err(RaftError::NotLeader(leader_id));
        }
        let leader_safety_applied_index = leader.safety_applied_index;
        if self.should_release_memory() {
            let _ = self.release_memory()?;
        }
        if self.is_busy() && !self.release_memory()? {
            return Err(RaftError::InvalidRequest(
                "out of memory buffer".to_string(),
            ));
        }

        let log_id = LogId {
            term: self.current_term,
            index: self.next_log_index()?,
        };
        let membership_change_is_pending = self
            .pending_membership_change_index()
            .is_some_and(|pending| pending > leader_safety_applied_index);
        // Raft allows only one configuration change to be pending -- in the log
        // and not yet applied -- at a time. A second one is **downgraded** to an
        // ordinary entry rather than refused: the entry is still appended and
        // replicated, but it is not registered as a membership change and the
        // membership does not move.
        //
        // That is a deliberate choice here, asserted by
        // `membership_proposal_downgrades_second_unapplied_change`, and not one
        // this comment is reversing. What it costs is that
        // `propose_with_options` returns only a `LogId`, so a caller cannot
        // tell an accepted change from a downgraded one.
        // [`RaftCluster::propose_membership_change`] is the call that can.
        //
        // A counter was the other option and was dropped: `RaftCluster`'s
        // width is guarded at 520 bytes by `tests/cluster_footprint.rs`,
        // because every group pays it and a shard walks all of it between
        // visits. One `u64` is 8 bytes a group for something the new call
        // reports with no state at all.
        let proposed_as_membership_change =
            options.is_membership_change && !membership_change_is_pending;

        if proposed_as_membership_change {
            self.pending_membership_change_index = NonZeroLogIndex::new(log_id.index);
            self.membership_change_indexes.insert(log_id.index);
        }
        let entry = LogEntry {
            log_id: log_id.clone(),
            payload,
            is_command: options.is_command && !proposed_as_membership_change,
        };
        self.last_log_index = log_id.index;
        // One allocation for the payload, shared by every node's log, rather
        // than a clone per node.
        let entry = Arc::new(entry);
        let max_replicate_batch_entries = self
            .config
            .pipeline_limits()
            .max_replicate_batch_entries;

        // Start the fresh epoch before responses arrive, then record only
        // successful acknowledgements into it. The generic response handler
        // skips its independent lease update for this synthetic local round.
        let renewing_lease = self.begin_leader_lease_renewal();
        if renewing_lease {
            self.record_leader_lease_confirmation_inner(leader_id, false);
        }
        // No buffer at all. The flush result is discarded here -- it is the
        // pipeline's own state that matters -- and one buffer lent across the
        // followers still allocated its minimum capacity of four, 192 bytes a
        // proposal, for batches nobody read.
        let mut after = std::ops::Bound::Unbounded;
        loop {
            let mut node_ids = [0; NODE_ID_CHUNK];
            let mut node_count = 0;
            for (&node_id, _) in self.nodes.range((after, std::ops::Bound::Unbounded)) {
                node_ids[node_count] = node_id;
                node_count += 1;
                if node_count == node_ids.len() {
                    break;
                }
            }
            if node_count == 0 {
                break;
            }
            after = std::ops::Bound::Excluded(node_ids[node_count - 1]);
            for &node_id in &node_ids[..node_count] {
                let Some(node) = self.nodes.get_mut(&node_id) else {
                    continue;
                };
                if node_id == leader_id {
                    node.append_entry(Arc::clone(&entry));
                    continue;
                }
                let response = if let Some(pipeline) = self.peer_pipelines.get_mut(&node_id) {
                    pipeline.queue_append(&entry)?;
                    let _ = pipeline
                        .flush_append_batch_counted(
                            max_replicate_batch_entries,
                            self.config.max_payload_bytes.max(1),
                        );
                    if node.healthy {
                        let match_index = node.match_index();
                        let append_is_contiguous =
                            match_index.saturating_add(1) == entry.log_id.index;
                        if append_is_contiguous {
                            if node.replica_role.can_serve_data() {
                                node.append_entry(Arc::clone(&entry));
                            } else if node.replica_role == ReplicaRole::Witness {
                                node.append_witness_entry(&entry, proposed_as_membership_change);
                            }
                        }
                        let match_index = node.match_index();
                        Some(AppendEntriesResponse {
                            term: node.hard_state.current_term,
                            success: append_is_contiguous,
                            match_index,
                            rejection_hint: (!append_is_contiguous)
                                .then_some(match_index.saturating_add(1)),
                            rejected_index: (!append_is_contiguous).then_some(entry.log_id.index),
                            require_snapshot: None,
                            snapshot_state: SnapshotState::None,
                            lease_confirmation_epoch: 0,
                            lease_duration_ms: 0,
                        })
                    } else {
                        None
                    }
                } else {
                    None
                };
                if let Some(response) = response {
                    if response.success && renewing_lease {
                        self.record_leader_lease_confirmation_inner(node_id, false);
                    }
                    // Defer the commit-index refresh: this loop applies one response
                    // per node and then refreshes once below, so refreshing inside
                    // each response made a proposal cost O(N^2 log N) in group size.
                    let _ = self.handle_append_entries_response_inner(
                        leader_id, node_id, response, false, false,
                    );
                }
            }
        }
        self.refresh_commit_index();
        if renewing_lease {
            self.finish_leader_lease_renewal();
        }
        Ok(log_id)
    }

    pub fn wal_record_for(&self, node_id: NodeId) -> Result<WalRecord, RaftError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        let installed_snapshot = node
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.meta.clone());
        let snapshot_index = installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_log_id.index)
            .unwrap_or_default();
        let mut record = WalRecord {
            entries_are_delta: false,
            group_id: self.group_id,
            node_id,
            hard_state: node.hard_state.clone(),
            membership: self.membership(),
            entries: node.log_entries(),
            installed_snapshot,
            apply_snapshot_fence: ApplySnapshotFence {
                applied_index: node.applied_index,
                commit_index: node.commit_index,
                installed_snapshot_index: snapshot_index,
                first_retained_log_index: if snapshot_index > 0 {
                    // Saturating, and the same in both record builders, which
                    // are required to agree about where the group has got to.
                    snapshot_index.saturating_add(1)
                } else {
                    node.log
                        .first()
                        .map(|entry| entry.log_id.index)
                        .unwrap_or_default()
                },
            },
            checksum: String::new(),
        };
        record.checksum = matrixraft_wal_checksum(&record);
        Ok(record)
    }

    /// Builds a WAL record carrying only the entries a WAL does not already
    /// hold.
    ///
    /// `coverage` is what the WAL's active segment already describes, as
    /// (first index, last index, term at the last index). When the node's log
    /// still extends that, only the tail past it is copied; otherwise -- a log
    /// truncated and rewritten, a tail rewritten under a newer term, or a log
    /// compacted past where the segment starts -- the whole log is copied, and
    /// the record says so. Passing `None` always copies the whole log.
    ///
    /// This is what keeps the per-proposal cost off the length of the log: the
    /// whole log is only materialised when a whole record is actually needed.
    pub fn wal_record_for_coverage(
        &self,
        node_id: NodeId,
        coverage: Option<(LogIndex, LogIndex, Term)>,
    ) -> Result<WalRecord, RaftError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        let extends = coverage.and_then(|(first_index, last_index, last_term)| {
            let log_first = node.log.first()?.log_id.index;
            if log_first > first_index {
                return None;
            }
            let position = node.log_position(last_index)?;
            if node.log[position].log_id.term != last_term {
                return None;
            }
            Some(position + 1)
        });
        let mut record = self.wal_record_shell(node_id, node);
        match extends {
            Some(from) => {
                record.entries = node.log_entries_from(from);
                record.entries_are_delta = true;
            }
            None => record.entries = node.log_entries(),
        }
        record.checksum = matrixraft_wal_checksum(&record);
        Ok(record)
    }

    /// Everything in a WAL record except the entries and the checksum.
    fn wal_record_shell(&self, node_id: NodeId, node: &Node) -> WalRecord {
        let installed_snapshot = node
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.meta.clone());
        let snapshot_index = installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_log_id.index)
            .unwrap_or_default();
        WalRecord {
            entries_are_delta: false,
            group_id: self.group_id,
            node_id,
            hard_state: node.hard_state.clone(),
            membership: self.membership(),
            entries: Vec::new(),
            installed_snapshot,
            apply_snapshot_fence: ApplySnapshotFence {
                applied_index: node.applied_index,
                commit_index: node.commit_index,
                installed_snapshot_index: snapshot_index,
                first_retained_log_index: if snapshot_index > 0 {
                    // Saturating, and the same in both record builders, which
                    // are required to agree about where the group has got to.
                    snapshot_index.saturating_add(1)
                } else {
                    node.log
                        .first()
                        .map(|entry| entry.log_id.index)
                        .unwrap_or_default()
                },
            },
            checksum: String::new(),
        }
    }

    pub fn restore_wal_record(&mut self, record: WalRecord) -> Result<(), RaftError> {
        if record.group_id != self.group_id {
            return Err(RaftError::InvalidRequest(
                "WAL record group id mismatch".to_string(),
            ));
        }
        // Both recovery entry points validate before they get here, but a
        // caller restoring a record it holds does not go through them, and
        // this installs the log verbatim. A record whose log starts past its
        // snapshot would leave the node reporting a committed index it cannot
        // serve -- which is where the comparable engine asserts the same
        // relation, as it loads its log buffer rather than as it parses.
        matrixraft_validate_log_continues_snapshot(&record)?;
        // A log standing at the largest representable index can never take
        // another entry, so a record carrying one is refused here rather than
        // installed into a node that would then fail every proposal. The
        // continuity rule above returns early when the record has no snapshot,
        // so it does not cover this.
        if let Some(index) = record
            .entries
            .last()
            .map(|entry| entry.log_id.index)
            .into_iter()
            .chain(
                record
                    .installed_snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.last_log_id.index),
            )
            .find(|index| *index == LogIndex::MAX)
        {
            return Err(RaftError::InvalidRequest(format!(
                "WAL record carries index {index}, the largest representable index, so no entry could ever follow it"
            )));
        }
        // The membership the record carries is the one the log committed, and
        // it outranks the peers this process happened to be configured with.
        // Without this a restart resurrected a removed peer -- which then
        // counted toward quorum again -- and lost a peer that had joined.
        self.restore_membership_from_record(record.node_id, &record.membership);
        let node = self
            .nodes
            .get_mut(&record.node_id)
            .ok_or(RaftError::NodeNotFound(record.node_id))?;
        node.hard_state = record.hard_state;
        node.set_log(record.entries);
        node.installed_snapshot = record.installed_snapshot.map(stored_snapshot_metadata);
        node.commit_index = record.apply_snapshot_fence.commit_index;
        node.applied_index = record.apply_snapshot_fence.applied_index;
        node.safety_applied_index = record.apply_snapshot_fence.applied_index;
        if node.replica_role == ReplicaRole::Witness {
            let restored_witness_index = node
                .hard_state
                .committed
                .as_ref()
                .map(|log_id| log_id.index)
                .unwrap_or_default()
                .max(node.commit_index)
                .max(
                    node.installed_snapshot
                        .as_ref()
                        .map(|snapshot| snapshot.last_log_id.index)
                        .unwrap_or_default(),
                )
                .max(
                    node.log
                        .last()
                        .map(|entry| entry.log_id.index)
                        .unwrap_or_default(),
                );
            node.acknowledge_witness_index(restored_witness_index);
        }
        self.last_log_index = self.last_log_index.max(node.match_index());
        self.current_term = self.current_term.max(node.hard_state.current_term);
        self.last_index_before_current_term = self.last_log_index;
        self.refresh_cluster_indexes();
        self.refresh_replication_pipelines();
        Ok(())
    }

    /// Takes `node_id` out of service: steps it down if it is the leader, and
    /// marks it unhealthy so it stops counting as a serving member.
    ///
    /// This was the body of `AdminCommand::FireFatalEvent` and is now shared
    /// with the write path, which fires it when a durable write fails. One body
    /// on purpose: two notions of what a fatal event does would drift, and the
    /// whole point of firing it automatically is that it means the same thing
    /// as a host firing it by hand.
    ///
    /// Returns the node leadership moved to, if it had to move.
    pub fn apply_fatal_event(&mut self, node_id: NodeId) -> Result<Option<NodeId>, RaftError> {
        let transfer = if self.leader_id() == Some(node_id) {
            self.step_down(None)
        } else {
            Ok(None)
        };
        self.set_node_healthy(node_id, false)?;
        transfer
    }

    pub fn append_entries_to(
        &mut self,
        target: NodeId,
        request: AppendEntriesRequest,
    ) -> Result<AppendEntriesResponse, RaftError> {
        self.append_entries_with_membership_change_indexes_to(target, request, &[])
    }

    pub fn append_entries_with_membership_change_indexes_to(
        &mut self,
        target: NodeId,
        request: AppendEntriesRequest,
        membership_change_indexes: &[LogIndex],
    ) -> Result<AppendEntriesResponse, RaftError> {
        if request.group_id != self.group_id {
            return Err(RaftError::InvalidRequest(
                "append entries group id mismatch".to_string(),
            ));
        }
        let request_prev_index = request
            .prev_log_id
            .as_ref()
            .map(|prev| prev.index)
            .unwrap_or_default();
        if !self
            .nodes
            .get(&request.leader_id)
            .map(|node| node.replica_role.can_be_leader() && node.healthy)
            .unwrap_or(false)
        {
            let node = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            let require_snapshot = node.rejected_apply_index();
            return Ok(AppendEntriesResponse {
                term: node.hard_state.current_term.max(self.current_term),
                success: false,
                match_index: node.match_index(),
                rejection_hint: Some(node.match_index().saturating_add(1)),
                rejected_index: Some(request_prev_index),
                require_snapshot,
                snapshot_state: SnapshotState::None,
                lease_confirmation_epoch: 0,
                lease_duration_ms: 0,
            });
        }
        if request.term < self.current_term {
            let node = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            let require_snapshot = node.rejected_apply_index();
            return Ok(AppendEntriesResponse {
                term: self.current_term,
                success: false,
                match_index: node.match_index(),
                rejection_hint: Some(node.match_index().saturating_add(1)),
                rejected_index: Some(request_prev_index),
                require_snapshot,
                snapshot_state: SnapshotState::None,
                lease_confirmation_epoch: 0,
                lease_duration_ms: 0,
            });
        }
        let renew_follower_lease = self.config.enable_lease_read && target != request.leader_id;
        if request.term >= self.current_term && self.leader_id != Some(request.leader_id) {
            if request.term > self.current_term {
                self.last_index_before_current_term = self.last_log_index;
            }
            self.current_term = request.term;
            self.leader_id = Some(request.leader_id);
            self.clear_reorder_queues();
            if let Some(transferee_id) = self
                .active_leader_transfer()
                .map(|transfer| transfer.transferee_id)
            {
                if transferee_id == request.leader_id {
                    self.complete_leader_transfer("transferee_became_leader");
                } else {
                    self.abort_leader_transfer("leader_changed_before_transfer_complete");
                }
            }
            self.reset_leader_lease_epoch();
            self.invalidate_follower_lease();
            for (peer_id, peer) in self.nodes.iter_mut() {
                peer.raft_role = if *peer_id == request.leader_id {
                    StateRole::Leader
                } else if peer.replica_role == ReplicaRole::Learner {
                    StateRole::Learner
                } else {
                    StateRole::Follower
                };
            }
        }
        let (lease_confirmation_epoch, lease_duration_ms) = if renew_follower_lease {
            self.renew_follower_lease_from_append_entries(request.lease_epoch);
            (self.follower_lease_epoch, self.config.leader_lease_ms)
        } else {
            (0, 0)
        };
        let node = self
            .nodes
            .get_mut(&target)
            .ok_or(RaftError::NodeNotFound(target))?;
        if request.term < node.hard_state.current_term {
            let require_snapshot = node.rejected_apply_index();
            return Ok(AppendEntriesResponse {
                term: node.hard_state.current_term,
                success: false,
                match_index: node.match_index(),
                rejection_hint: Some(node.match_index().saturating_add(1)),
                rejected_index: Some(request_prev_index),
                require_snapshot,
                snapshot_state: SnapshotState::None,
                lease_confirmation_epoch: 0,
                lease_duration_ms: 0,
            });
        }
        if request.term > node.hard_state.current_term {
            node.hard_state.current_term = request.term;
            node.raft_role = if node.replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            };
        }
        if self
            .peer_pipelines
            .get(&target)
            .map(|pipeline| pipeline.status().snapshot_installing)
            .unwrap_or(false)
        {
            let require_snapshot = node.rejected_apply_index();
            return Ok(AppendEntriesResponse {
                term: node.hard_state.current_term,
                success: true,
                match_index: node.commit_index,
                rejection_hint: None,
                rejected_index: None,
                require_snapshot,
                snapshot_state: SnapshotState::Receiving,
                lease_confirmation_epoch,
                lease_duration_ms,
            });
        }
        if request.prev_log_id.is_none() && request.entries.is_empty() {
            let match_index = node.match_index();
            node.advance_commit(request.leader_commit.min(match_index));
            let term = node.hard_state.current_term;
            let require_snapshot = node.rejected_apply_index();
            self.refresh_cluster_indexes();
            return Ok(AppendEntriesResponse {
                term,
                success: true,
                match_index,
                rejection_hint: None,
                rejected_index: None,
                require_snapshot,
                snapshot_state: SnapshotState::None,
                lease_confirmation_epoch,
                lease_duration_ms,
            });
        }
        if request_prev_index < node.commit_index {
            let require_snapshot = node.rejected_apply_index();
            return Ok(AppendEntriesResponse {
                term: node.hard_state.current_term,
                success: true,
                match_index: node.commit_index,
                rejection_hint: None,
                rejected_index: None,
                require_snapshot,
                snapshot_state: SnapshotState::None,
                lease_confirmation_epoch,
                lease_duration_ms,
            });
        }
        if let Some(prev) = &request.prev_log_id {
            if prev.index > 0 {
                let match_index = node.match_index();
                if match_index < prev.index {
                    let term = node.hard_state.current_term;
                    let require_snapshot = node.rejected_apply_index();
                    if !request.entries.is_empty() {
                        self.cache_reordered_append(
                            target,
                            request.clone(),
                            membership_change_indexes,
                        );
                    }
                    return Ok(AppendEntriesResponse {
                        term,
                        success: false,
                        match_index,
                        rejection_hint: Some(match_index.saturating_add(1)),
                        rejected_index: Some(prev.index.saturating_add(1)),
                        require_snapshot,
                        snapshot_state: SnapshotState::None,
                        lease_confirmation_epoch,
                        lease_duration_ms,
                    });
                }
                match node.log_term_at(prev.index) {
                    Some(local_term) if local_term == prev.term => {}
                    Some(_) => {
                        let rejection_hint = node.conflict_next_index(prev.index);
                        let require_snapshot = node.rejected_apply_index();
                        return Ok(AppendEntriesResponse {
                            term: node.hard_state.current_term,
                            success: false,
                            match_index,
                            rejection_hint: Some(rejection_hint),
                            rejected_index: Some(prev.index.saturating_add(1)),
                            require_snapshot,
                            snapshot_state: SnapshotState::None,
                            lease_confirmation_epoch,
                            lease_duration_ms,
                        });
                    }
                    None => {
                        let snapshot_index = node
                            .installed_snapshot
                            .as_ref()
                            .map(|snapshot| snapshot.last_log_id.index)
                            .unwrap_or_default();
                        let require_snapshot = node
                            .rejected_apply_index
                            .map(std::num::NonZeroU64::get)
                            .or((snapshot_index > 0 && prev.index < snapshot_index)
                                .then_some(snapshot_index));
                        return Ok(AppendEntriesResponse {
                            term: node.hard_state.current_term,
                            success: false,
                            match_index,
                            rejection_hint: Some(match_index.saturating_add(1)),
                            rejected_index: Some(prev.index.saturating_add(1)),
                            require_snapshot,
                            snapshot_state: SnapshotState::None,
                            lease_confirmation_epoch,
                            lease_duration_ms,
                        });
                    }
                }
            }
        }
        for (offset, entry) in request.entries.iter().enumerate() {
            let expected_index = request_prev_index + offset as u64 + 1;
            if entry.log_id.index != expected_index {
                let match_index = node.match_index();
                let require_snapshot = node.rejected_apply_index();
                return Ok(AppendEntriesResponse {
                    term: node.hard_state.current_term,
                    success: false,
                    match_index,
                    rejection_hint: Some(match_index.saturating_add(1)),
                    rejected_index: Some(entry.log_id.index),
                    require_snapshot,
                    snapshot_state: SnapshotState::None,
                    lease_confirmation_epoch,
                    lease_duration_ms,
                });
            }
        }

        node.hard_state.current_term = request.term;
        node.raft_role = if node.replica_role == ReplicaRole::Learner {
            StateRole::Learner
        } else {
            StateRole::Follower
        };
        let mut pending_membership_change_index = self
            .pending_membership_change_index
            .map(NonZeroLogIndex::get);
        let mut last_index_before_current_term = self.last_index_before_current_term;
        let safety_applied_index = node.safety_applied_index;
        let mut last_retained_after_truncation = None;
        let mut clear_reorder_queue_after_truncation = false;
        let mut appended_entries_count = 0_u64;
        let last_append_index = request_prev_index.saturating_add(request.entries.len() as u64);
        let cap_busy_data_append_batch = node.replica_role.can_serve_data()
            && !request.entries.is_empty()
            && node.retained_log_bytes() >= self.config.max_log_buffer_bytes;
        for entry in request.entries {
            let is_membership_change = membership_change_indexes.contains(&entry.log_id.index);
            if node.replica_role.can_serve_data() {
                if let Some(local_term) = node.log_term_at(entry.log_id.index) {
                    if local_term == entry.log_id.term {
                        continue;
                    }
                    node.truncate_log_from(entry.log_id.index);
                    let last_retained = entry.log_id.index.saturating_sub(1);
                    last_index_before_current_term = last_index_before_current_term.min(last_retained);
                    clear_reorder_queue_after_truncation = true;
                    last_retained_after_truncation = Some(last_retained);
                }
                if is_membership_change {
                    if pending_membership_change_index
                        .is_some_and(|pending| safety_applied_index < pending)
                    {
                        if appended_entries_count == 0 {
                            let match_index = node.match_index();
                            let require_snapshot = node.rejected_apply_index();
                            return Ok(AppendEntriesResponse {
                                term: node.hard_state.current_term,
                                success: false,
                                match_index,
                                rejection_hint: Some(
                                    std::cmp::min(
                                        match_index,
                                        entry.log_id.index.saturating_sub(1),
                                    )
                                    .saturating_add(1),
                                ),
                                rejected_index: Some(entry.log_id.index),
                                require_snapshot,
                                snapshot_state: SnapshotState::None,
                                lease_confirmation_epoch,
                                lease_duration_ms,
                            });
                        }
                        break;
                    }
                    pending_membership_change_index = Some(entry.log_id.index);
                    self.membership_change_indexes.insert(entry.log_id.index);
                }
                node.append_entry(Arc::new(entry));
                appended_entries_count = appended_entries_count.saturating_add(1);
                if cap_busy_data_append_batch {
                    break;
                }
            } else if node.replica_role == ReplicaRole::Witness {
                node.append_witness_entry(&entry, is_membership_change);
                appended_entries_count = appended_entries_count.saturating_add(1);
            }
        }
        let match_index = if appended_entries_count == 0 {
            node.match_index().min(last_append_index)
        } else {
            node.match_index()
        };
        node.advance_commit(request.leader_commit.min(match_index));
        let node_commit_index = node.commit_index;
        let term = node.hard_state.current_term;
        let require_snapshot = node.rejected_apply_index();
        self.last_index_before_current_term = last_index_before_current_term;
        self.pending_membership_change_index =
            pending_membership_change_index.and_then(NonZeroLogIndex::new);
        if let Some(last_retained) = last_retained_after_truncation {
            self.reset_pending_membership_change_after_truncation(last_retained, node_commit_index);
        }
        if clear_reorder_queue_after_truncation {
            self.clear_reorder_queue_for(target);
        }
        self.refresh_cluster_indexes();
        self.drain_reordered_appends(target)?;
        Ok(AppendEntriesResponse {
            term,
            success: true,
            match_index,
            rejection_hint: None,
            rejected_index: None,
            require_snapshot,
            snapshot_state: SnapshotState::None,
            lease_confirmation_epoch,
            lease_duration_ms,
        })
    }

    fn cache_reordered_append(
        &mut self,
        target: NodeId,
        request: AppendEntriesRequest,
        membership_change_indexes: &[LogIndex],
    ) {
        let Some(prev_log_id) = request.prev_log_id.as_ref() else {
            return;
        };
        let limits = self.config.pipeline_limits();
        if !limits.enable_reorder_queue {
            self.reorder_queues.remove(&target);
            return;
        }
        let max_entries = usize::try_from(limits.reorder_window_size).unwrap_or(usize::MAX);
        let prev_index = prev_log_id.index;
        let queue_is_empty = {
            let queue = self.reorder_queues.entry(target).or_default();
            queue.retain_nearest(
                prev_index,
                ReorderedAppend {
                    request,
                    membership_change_indexes: membership_change_indexes.to_vec(),
                },
                max_entries,
                limits.max_memory_replicate_log_bytes,
            );
            queue.is_empty()
        };
        if queue_is_empty {
            self.reorder_queues.remove(&target);
        }
    }

    fn drain_reordered_appends(&mut self, target: NodeId) -> Result<(), RaftError> {
        loop {
            let match_index = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?
                .match_index();
            let next_key = self
                .reorder_queues
                .get(&target)
                .and_then(|queue| queue.next_at_or_before(match_index));
            let Some(prev_index) = next_key else {
                break;
            };
            let Some(reordered) = self
                .reorder_queues
                .get_mut(&target)
                .and_then(|queue| queue.remove(&prev_index))
            else {
                break;
            };
            let response = self.append_entries_with_membership_change_indexes_to(
                target,
                reordered.request,
                &reordered.membership_change_indexes,
            )?;
            if !response.success {
                break;
            }
        }
        if self
            .reorder_queues
            .get(&target)
            .is_some_and(ReorderQueue::is_empty)
        {
            self.reorder_queues.remove(&target);
        }
        Ok(())
    }

    pub fn read_index(
        &self,
        request: ReadIndexRequest,
    ) -> Result<ReadIndexResponse, RaftError> {
        self.require_running("read")?;
        if request.group_id != self.group_id {
            return Err(RaftError::InvalidRequest(
                "read index group id mismatch".to_string(),
            ));
        }
        let node = self
            .nodes
            .get(&request.requester_id)
            .ok_or(RaftError::NodeNotFound(request.requester_id))?;
        if !node.healthy {
            return Ok(ReadIndexResponse {
                safe: false,
                read_index: node.commit_index,
                lease_read: false,
                reason: "node_unhealthy".to_string(),
            });
        }
        if self.leader_id != Some(request.requester_id) {
            return Ok(ReadIndexResponse {
                safe: false,
                read_index: node.commit_index,
                lease_read: false,
                reason: "not_leader".to_string(),
            });
        }
        let lease_read = request.allow_lease_read
            && self.config.enable_lease_read
            && self.leader_lease_valid;
        if !self.has_live_quorum() && !lease_read {
            return Ok(ReadIndexResponse {
                safe: false,
                read_index: node.commit_index,
                lease_read: false,
                reason: "no_live_quorum".to_string(),
            });
        }
        if request.min_commit_index > node.safety_applied_index {
            return Ok(ReadIndexResponse {
                safe: false,
                read_index: node.commit_index,
                lease_read: false,
                reason: "applied_index_behind_min_commit".to_string(),
            });
        }
        let read_index = node
            .commit_index
            .max(self.last_index_before_current_term.saturating_add(1));
        if read_index > node.safety_applied_index {
            return Ok(ReadIndexResponse {
                safe: false,
                read_index,
                lease_read: false,
                reason: "applied_index_behind_read_index".to_string(),
            });
        }
        Ok(ReadIndexResponse {
            safe: true,
            read_index,
            lease_read,
            reason: if lease_read {
                "lease_read".to_string()
            } else {
                "read_index".to_string()
            },
        })
    }

    pub fn read_path_report(
        &self,
        request: ReadIndexRequest,
        max_stale_index_lag: LogIndex,
    ) -> Result<ReadPathReport, RaftError> {
        if request.group_id != self.group_id {
            return Err(RaftError::InvalidRequest(
                "read path group id mismatch".to_string(),
            ));
        }
        let node = self
            .nodes
            .get(&request.requester_id)
            .ok_or(RaftError::NodeNotFound(request.requester_id))?;
        let quorum = self.read_quorum_report();
        let applied_index_fence = matrixraft_applied_index_fence_report(
            request.min_commit_index,
            node.commit_index,
            node.applied_index,
        );
        let lease_read_eligibility = matrixraft_lease_read_eligibility_report(
            request.requester_id,
            self.leader_id,
            self.config.enable_lease_read && request.allow_lease_read,
            self.leader_lease_valid,
            applied_index_fence.passed,
        );
        let bounded_stale = self.leader_id.map(|leader_id| {
            matrixraft_bounded_stale_read_report(
                request.requester_id,
                leader_id,
                node.commit_index,
                self.commit_index,
                max_stale_index_lag,
            )
        });
        let stale_leader_rejected = request.allow_lease_read
            && self.leader_id == Some(request.requester_id)
            && !self.leader_lease_valid;
        let read_index = if self.leader_id == Some(request.requester_id) {
            self.read_index(request)?
        } else {
            ReadIndexResponse {
                safe: node.healthy && quorum.reached && applied_index_fence.passed,
                read_index: node.commit_index,
                lease_read: false,
                reason: "bounded_stale_read".to_string(),
            }
        };
        let safe = read_index.safe
            && quorum.reached
            && applied_index_fence.passed
            && bounded_stale
                .as_ref()
                .map(|report| report.allowed)
                .unwrap_or(true);
        let reason = if !node.healthy {
            "node_unhealthy"
        } else if !quorum.reached {
            "no_live_quorum"
        } else if !applied_index_fence.passed {
            applied_index_fence.reason.as_str()
        } else if bounded_stale
            .as_ref()
            .map(|report| !report.allowed)
            .unwrap_or(false)
        {
            "replica_lagging"
        } else if stale_leader_rejected {
            "stale_leader_lease"
        } else if read_index.lease_read {
            "lease_read"
        } else {
            "read_index_quorum"
        };
        Ok(ReadPathReport {
            safe,
            read_index: read_index.read_index,
            lease_read: read_index.lease_read && safe,
            stale_leader_rejected,
            reason: reason.to_string(),
            quorum,
            applied_index_fence,
            lease_read_eligibility,
            bounded_stale,
        })
    }

    pub fn lease_read_eligible(
        &self,
        node_id: NodeId,
        min_commit_index: LogIndex,
    ) -> Result<bool, RaftError> {
        let response = self.read_index(ReadIndexRequest {
            group_id: self.group_id,
            requester_id: node_id,
            min_commit_index,
            allow_lease_read: true,
        })?;
        Ok(response.safe && response.lease_read)
    }

    pub fn read_quorum_report(&self) -> ReadQuorumReport {
        let (voter_count, witness_count) = self.nodes.values().fold(
            (0_usize, 0_usize),
            |(voters, witnesses), node| match node.replica_role {
                ReplicaRole::Voter => (voters + 1, witnesses),
                ReplicaRole::Witness => (voters, witnesses + 1),
                ReplicaRole::Learner => (voters, witnesses),
            },
        );
        let mut live_voters = Vec::with_capacity(voter_count);
        let mut live_witnesses = Vec::with_capacity(if self.ignore_witness {
            0
        } else {
            witness_count
        });
        for (node_id, node) in self.nodes.iter().filter(|(_, node)| node.healthy) {
            match node.replica_role {
                ReplicaRole::Voter => live_voters.push(*node_id),
                ReplicaRole::Witness if !self.ignore_witness => live_witnesses.push(*node_id),
                ReplicaRole::Learner | ReplicaRole::Witness => {}
            }
        }
        let mut acknowledgements =
            Vec::with_capacity(live_voters.len() + live_witnesses.len());
        acknowledgements.extend_from_slice(&live_voters);
        acknowledgements.extend_from_slice(&live_witnesses);
        let required =
            matrixraft_quorum_size(voter_count, witness_count, self.ignore_witness) as u64;
        ReadQuorumReport {
            required,
            live_voters,
            live_witnesses,
            reached: acknowledgements.len() as u64 >= required,
            acknowledgements,
        }
    }

    pub fn begin_leader_transfer(
        &mut self,
        target: NodeId,
    ) -> Result<Option<LeaderTransferState>, RaftError> {
        let Some(leader_id) = self.leader_id else {
            return Err(RaftError::NoLeader);
        };
        let Some(leader) = self.nodes.get(&leader_id) else {
            return Err(RaftError::NoLeader);
        };
        if leader.raft_role != StateRole::Leader || !leader.healthy {
            return Err(RaftError::NoLeader);
        }
        let current_transferee_id = self
            .active_leader_transfer()
            .map(|transfer| transfer.transferee_id);
        let target_role = self.nodes.get(&target).map(|node| node.replica_role);
        let admission_kind = crate::status::matrixraft_leader_transfer_admission_kind(
            leader_id,
            target,
            current_transferee_id,
            target_role,
        );
        if admission_kind == LeaderTransferAdmissionKind::Duplicate {
            self.duplicate_leader_transfer_requests =
                self.duplicate_leader_transfer_requests.saturating_add(1);
            if let Some(transfer) = self.active_leader_transfer_mut() {
                transfer.duplicate_requests = transfer.duplicate_requests.saturating_add(1);
                transfer.reason.clear();
                transfer.reason.push_str("duplicate_transfer_in_progress");
            }
            return Ok(self.active_leader_transfer().cloned());
        }
        if !matches!(
            admission_kind,
            LeaderTransferAdmissionKind::Accepted | LeaderTransferAdmissionKind::Replaced
        ) {
            return Ok(None);
        }
        let (target_healthy, target_caught_up) = {
            let target_node = self
                .nodes
                .get(&target)
                .ok_or(RaftError::NodeNotFound(target))?;
            (
                target_node.healthy,
                target_node.match_index() >= self.last_log_index,
            )
        };
        let replacing_a_transfer_in_flight = self.active_leader_transfer().is_some();
        let aborted_transfers =
            self.aborted_leader_transfers + u64::from(replacing_a_transfer_in_flight);
        if replacing_a_transfer_in_flight {
            self.aborted_leader_transfers = aborted_transfers;
        }
        let reason = if !target_healthy {
            "waiting_for_transferee_available"
        } else if target_caught_up {
            "transfer_ready"
        } else {
            "waiting_for_transferee_catchup"
        };
        match self.leader_transfer.as_deref_mut() {
            Some(slot) => {
                slot.transferee_id = target;
                slot.elapsed_ticks = 0;
                slot.timeout_ticks = self.leader_transfer_timeout_ticks;
                slot.aborted_transfers = aborted_transfers;
                slot.duplicate_requests = self.duplicate_leader_transfer_requests;
                slot.reason.clear();
                slot.reason.push_str(reason);
                slot.conclusion = None;
            }
            None => {
                self.leader_transfer = Some(Box::new(LeaderTransferState {
                    transferee_id: target,
                    elapsed_ticks: 0,
                    timeout_ticks: self.leader_transfer_timeout_ticks,
                    aborted_transfers,
                    duplicate_requests: self.duplicate_leader_transfer_requests,
                    reason: reason.to_string(),
                    conclusion: None,
                }));
            }
        }
        Ok(self.active_leader_transfer().cloned())
    }

    pub fn transfer_leader(&mut self, target: NodeId) -> Result<(), RaftError> {
        self.transfer_leader_outcome(target).map(|_| ())
    }

    /// Transfer leadership, reporting which of the three things happened.
    ///
    /// `transfer_leader` collapses all three into `Ok(())`, which is why a
    /// report built from its return value cannot tell "leadership moved" from
    /// "the request was ignored".
    pub fn transfer_leader_outcome(
        &mut self,
        target: NodeId,
    ) -> Result<LeaderTransferOutcome, RaftError> {
        if self.begin_leader_transfer(target)?.is_none() {
            return Ok(LeaderTransferOutcome::Ignored);
        }
        if !self.leader_transfer_target_caught_up(target)? {
            return Ok(LeaderTransferOutcome::Pending);
        }
        self.campaign(target, true)?;
        // `campaign` concludes it when the transferee takes leadership, so this
        // is the belt-and-braces path for a campaign that did not get there.
        self.complete_leader_transfer("transfer_complete");
        Ok(LeaderTransferOutcome::Transferred)
    }

    pub fn try_complete_leader_transfer(&mut self) -> Result<bool, RaftError> {
        let Some(target) = self
            .active_leader_transfer()
            .map(|transfer| transfer.transferee_id)
        else {
            return Ok(false);
        };
        if !self.leader_transfer_target_caught_up(target)? {
            return Ok(false);
        }
        self.campaign(target, true)?;
        self.complete_leader_transfer("transfer_complete");
        Ok(true)
    }

    fn leader_transfer_target_caught_up(&self, target: NodeId) -> Result<bool, RaftError> {
        let target_node = self
            .nodes
            .get(&target)
            .ok_or(RaftError::NodeNotFound(target))?;
        Ok(target_node.healthy && target_node.match_index() >= self.last_log_index)
    }

    pub fn closest_follower(&self) -> Option<NodeId> {
        let leader_id = self.leader_id?;
        let mut best_match_index = None;
        let mut successor = None;
        let mut wrapped = None;
        for (node_id, node) in self.nodes.iter() {
            if *node_id == leader_id || !node.healthy || !node.replica_role.can_be_leader() {
                continue;
            }
            let match_index = node.match_index();
            match best_match_index {
                Some(best) if match_index < best => continue,
                Some(best) if match_index == best => {}
                _ => {
                    best_match_index = Some(match_index);
                    successor = None;
                    wrapped = None;
                }
            }
            wrapped = Some(wrapped.map_or(*node_id, |current: NodeId| current.min(*node_id)));
            if *node_id > leader_id {
                successor = Some(
                    successor.map_or(*node_id, |current: NodeId| current.min(*node_id)),
                );
            }
        }
        successor.or(wrapped)
    }

    pub fn step_down(
        &mut self,
        transferee: Option<NodeId>,
    ) -> Result<Option<NodeId>, RaftError> {
        let target = transferee
            .or_else(|| self.closest_follower())
            .ok_or_else(|| {
                RaftError::InvalidRequest("no healthy follower to step down to".into())
            })?;
        self.transfer_leader(target)?;
        Ok(Some(target))
    }

    pub fn resign_leader(&mut self, _reason: &str) -> Result<bool, RaftError> {
        self.require_running("resign")?;
        let Some(leader_id) = self.leader_id else {
            return Ok(false);
        };
        let Some(leader) = self.nodes.get_mut(&leader_id) else {
            self.leader_id = None;
            self.invalidate_leader_lease();
            self.invalidate_follower_lease();
            self.abort_leader_transfer("resign_missing_leader");
            self.clear_election_responses();
            self.clear_reorder_queues();
            return Ok(false);
        };
        if leader.replica_role.can_be_leader() {
            leader.raft_role = StateRole::Follower;
            leader.auto_promote = false;
        }
        self.leader_id = None;
        self.invalidate_leader_lease();
        self.invalidate_follower_lease();
        self.abort_leader_transfer("resign_leader");
        self.clear_election_responses();
        self.clear_reorder_queues();
        self.refresh_replication_pipelines();
        Ok(true)
    }

    /// The transfer in flight, if there is one.
    ///
    /// The slot also holds the record of the last transfer after it ends, so
    /// "is the slot occupied?" and "is a transfer in flight?" are different
    /// questions. Every caller asks this one, which is the only place the
    /// difference is decided.
    fn active_leader_transfer(&self) -> Option<&LeaderTransferState> {
        self.leader_transfer
            .as_deref()
            .filter(|transfer| transfer.conclusion.is_none())
    }

    fn active_leader_transfer_mut(&mut self) -> Option<&mut LeaderTransferState> {
        self.leader_transfer
            .as_deref_mut()
            .filter(|transfer| transfer.conclusion.is_none())
    }

    /// The last transfer this group attempted, in flight or ended.
    ///
    /// `leader_transfer_state` answers "what is happening now" and goes empty
    /// the moment a transfer ends. This answers "what happened", which is the
    /// question a host that issued a transfer and saw it disappear actually
    /// has: the record carries the transferee, how long it ran, and which of
    /// the paths ended it.
    pub fn last_leader_transfer(&self) -> Option<LeaderTransferState> {
        self.leader_transfer.as_deref().cloned()
    }

    pub fn abort_leader_transfer(&mut self, reason: impl AsRef<str>) -> bool {
        let Some(transfer) = self.active_leader_transfer_mut() else {
            return false;
        };
        transfer.reason.clear();
        transfer.reason.push_str(reason.as_ref());
        transfer.conclusion = Some(LeaderTransferConclusion::Aborted);
        self.aborted_leader_transfers = self.aborted_leader_transfers.saturating_add(1);
        true
    }

    /// Record that leadership reached the transferee.
    ///
    /// Returns false when no transfer is in flight, which is what makes it safe
    /// to call on a path that may already have concluded one: the first
    /// conclusion keeps its reason.
    fn complete_leader_transfer(&mut self, reason: impl AsRef<str>) -> bool {
        let Some(transfer) = self.active_leader_transfer_mut() else {
            return false;
        };
        transfer.reason.clear();
        transfer.reason.push_str(reason.as_ref());
        transfer.conclusion = Some(LeaderTransferConclusion::Completed);
        true
    }

    pub fn tick_leader_transfer(&mut self) -> bool {
        let Some(transfer) = self.active_leader_transfer_mut() else {
            return false;
        };
        transfer.elapsed_ticks = transfer.elapsed_ticks.saturating_add(1);
        let timed_out = transfer.elapsed_ticks >= transfer.timeout_ticks;
        if timed_out {
            self.abort_leader_transfer("transfer_timeout")
        } else {
            false
        }
    }

    pub fn leader_transfer_state(&self) -> Option<LeaderTransferState> {
        self.active_leader_transfer().cloned()
    }

    pub fn membership(&self) -> Membership {
        Membership {
            group_id: self.group_id,
            voters: self
                .nodes
                .iter()
                .filter(|(_, node)| node.replica_role == ReplicaRole::Voter)
                .map(|(node_id, _)| *node_id)
                .collect(),
            learners: self
                .nodes
                .iter()
                .filter(|(_, node)| node.replica_role == ReplicaRole::Learner)
                .map(|(node_id, _)| *node_id)
                .collect(),
            witnesses: self
                .nodes
                .iter()
                .filter(|(_, node)| node.replica_role == ReplicaRole::Witness)
                .map(|(node_id, _)| *node_id)
                .collect(),
            epoch: self.current_term,
        }
    }

    pub fn add_peer(&mut self, peer: Peer) -> Result<(), RaftError> {
        self.require_running("add a peer")?;
        if self.nodes.contains_key(&peer.node_id) {
            return Err(RaftError::InvalidRequest(format!(
                "duplicate raft node id {}",
                peer.node_id
            )));
        }
        let peer_id = peer.node_id;
        let limits = self.pipeline_limit_handle();
        self.snapshot_installers.remove(&peer_id);
        self.pending_snapshots.remove(&peer_id);
        self.clear_reorder_queue_for(peer_id);
        self.nodes.insert(
            peer_id,
            Box::new(Node::new(peer.role, peer.auto_promote)),
        );
        self.peer_pipelines.insert(
            peer_id,
            Box::new(ReplicationPipeline::new_with_limit_handle(
                peer_id,
                self.last_log_index + 1,
                limits,
            )),
        );
        self.reset_leader_lease_epoch();
        self.refresh_replication_pipelines();
        if self.leader_id.is_some_and(|leader_id| leader_id != peer_id) {
            let _ = self.catch_up_peer_with_reason(peer_id, "added_peer")?;
        }
        Ok(())
    }

    pub fn add_learner(&mut self, mut peer: Peer) -> Result<(), RaftError> {
        peer.role = ReplicaRole::Learner;
        self.add_peer(peer)
    }

    pub fn promote_peer(&mut self, node_id: NodeId) -> Result<(), RaftError> {
        self.require_running("promote a peer")?;
        let commit_index = self.commit_index;
        let node = self
            .nodes
            .get_mut(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        if node.replica_role != ReplicaRole::Learner {
            return Err(RaftError::InvalidRequest(format!(
                "node {} is not a learner",
                node_id
            )));
        }
        if node.match_index() < commit_index {
            return Err(RaftError::InvalidRequest(format!(
                "node {} is behind committed index {}",
                node_id, commit_index
            )));
        }
        node.replica_role = ReplicaRole::Voter;
        node.raft_role = StateRole::Follower;
        node.auto_promote = false;
        node.auto_promote_state = LearnerAutoPromoteState::Promoted;
        self.reset_leader_lease_epoch();
        Ok(())
    }

    pub fn add_witness(&mut self, mut peer: Peer) -> Result<(), RaftError> {
        peer.role = ReplicaRole::Witness;
        self.add_peer(peer)
    }

    pub fn remove_peer(&mut self, node_id: NodeId) -> Result<(), RaftError> {
        self.require_running("remove a peer")?;
        let removing_leader = self.leader_id == Some(node_id);
        let transfer_target = removing_leader.then(|| self.closest_follower()).flatten();
        if !self.nodes.contains_key(&node_id) {
            return Ok(());
        }
        self.nodes.remove(&node_id);
        self.peer_pipelines.remove(&node_id);
        self.snapshot_installers.remove(&node_id);
        self.pending_snapshots.remove(&node_id);
        self.clear_reorder_queue_for(node_id);
        self.remove_election_response_from(node_id);
        if self
            .active_leader_transfer()
            .map(|transfer| transfer.transferee_id == node_id)
            .unwrap_or(false)
        {
            self.abort_leader_transfer("transferee_removed");
        }
        if self.leader_id == Some(node_id) {
            self.leader_id = None;
            self.invalidate_leader_lease();
            if let Some(target) = transfer_target {
                self.campaign(target, true)?;
            }
        } else {
            self.reset_leader_lease_epoch();
            self.refresh_commit_index();
        }
        self.refresh_replication_pipelines();
        Ok(())
    }

    /// Puts the membership back to what a recovered WAL record records.
    ///
    /// A snapshot install has always done this, through
    /// `reset_membership_from_snapshot`. The log did not, although every
    /// record has carried a `membership` for as long as the format has
    /// existed: `restore_wal_record` took the hard state, the entries, the
    /// installed snapshot and the apply fence, and dropped the membership.
    ///
    /// **An empty membership records nothing, and is left alone.** A record
    /// built by hand, or one written before anything filled the field, must
    /// not empty the cluster -- the same convention the comparable engine
    /// uses, where an empty member list in a flush task means there is no
    /// membership to write rather than a membership of nobody.
    fn restore_membership_from_record(&mut self, target: NodeId, membership: &Membership) {
        let members = Self::record_membership_as_members(membership);
        if members.is_empty() {
            return;
        }
        let member_ids: Vec<NodeId> = members.iter().map(|peer| peer.node_id).collect();
        self.reset_membership_from_snapshot(target, &member_ids, &members);
    }

    /// A record's membership in the shape the membership reset reads.
    ///
    /// The addresses are empty because a `RaftCluster` keeps none: `Node::new`
    /// takes an id, a role and the auto-promote flag, and the transport owns
    /// the address map. A record's `Membership` carries ids and roles and no
    /// addresses, which is exactly the part of a `Peer` the reset reads.
    ///
    /// `auto_promote` is false for every one of them. It is a property of how
    /// a learner was *added* rather than of the membership the log committed,
    /// and a record does not carry it -- so a learner recovered from the log
    /// comes back without it rather than with a guess.
    fn record_membership_as_members(membership: &Membership) -> Vec<Peer> {
        let voters = membership
            .voters
            .iter()
            .map(|node_id| (*node_id, ReplicaRole::Voter));
        let learners = membership
            .learners
            .iter()
            .map(|node_id| (*node_id, ReplicaRole::Learner));
        let witnesses = membership
            .witnesses
            .iter()
            .map(|node_id| (*node_id, ReplicaRole::Witness));
        voters
            .chain(learners)
            .chain(witnesses)
            .map(|(node_id, role)| Peer {
                node_id,
                raft_addr: String::new(),
                snapshot_addr: String::new(),
                role,
                auto_promote: false,
            })
            .collect()
    }

    fn reset_membership_from_snapshot(
        &mut self,
        target: NodeId,
        snapshot_membership: &[NodeId],
        snapshot_members: &[Peer],
    ) {
        let mut retained: BTreeSet<_> = snapshot_membership.iter().copied().collect();
        retained.extend(snapshot_members.iter().map(|peer| peer.node_id));
        if self.nodes.contains_key(&target) {
            retained.insert(target);
        }

        let removed = self
            .nodes
            .keys()
            .copied()
            .filter(|node_id| !retained.contains(node_id))
            .collect::<Vec<_>>();
        for node_id in removed {
            self.nodes.remove(&node_id);
            self.peer_pipelines.remove(&node_id);
            self.snapshot_installers.remove(&node_id);
            self.pending_snapshots.remove(&node_id);
            self.clear_reorder_queue_for(node_id);
            self.remove_election_response_from(node_id);
            if self
                .active_leader_transfer()
                .is_some_and(|transfer| transfer.transferee_id == node_id)
            {
                self.abort_leader_transfer("snapshot_membership_removed_transferee");
            }
            if self.leader_id == Some(node_id) {
                self.leader_id = None;
                self.invalidate_leader_lease();
            }
        }

        for peer in snapshot_members {
            if let Some(node) = self.nodes.get_mut(&peer.node_id) {
                node.replica_role = peer.role;
                node.auto_promote = peer.role == ReplicaRole::Learner && peer.auto_promote;
                if node.replica_role == ReplicaRole::Learner {
                    node.raft_role = StateRole::Learner;
                }
            } else {
                self.nodes.insert(
                    peer.node_id,
                    Box::new(Node::new(peer.role, peer.auto_promote)),
                );
            }
        }
        for node_id in retained {
            self.nodes.get_or_insert_with(node_id, || {
                Box::new(Node::new(ReplicaRole::Voter, false))
            });
        }

        self.reset_leader_lease_epoch();
        self.refresh_commit_index();
        self.refresh_replication_pipelines();
        if let Some(leader_id) = self.leader_id {
            for (node_id, node) in self.nodes.iter_mut() {
                node.raft_role = if *node_id == leader_id {
                    StateRole::Leader
                } else if node.replica_role == ReplicaRole::Learner {
                    StateRole::Learner
                } else {
                    StateRole::Follower
                };
            }
        }
    }

    pub fn apply_committed_membership_operation(
        &mut self,
        operation: MembershipOperation,
    ) -> Result<bool, RaftError> {
        match operation {
            MembershipOperation::AddNode(peer) => self.apply_committed_add(peer),
            MembershipOperation::AddVoter(mut peer) => {
                peer.role = ReplicaRole::Voter;
                self.apply_committed_add(peer)
            }
            MembershipOperation::AddLearner(mut peer) => {
                peer.role = ReplicaRole::Learner;
                self.apply_committed_add(peer)
            }
            MembershipOperation::AddWitness(mut peer) => {
                peer.role = ReplicaRole::Witness;
                self.apply_committed_add(peer)
            }
            MembershipOperation::Promote(node_id) => {
                let node = self
                    .nodes
                    .get_mut(&node_id)
                    .ok_or(RaftError::NodeNotFound(node_id))?;
                if node.replica_role == ReplicaRole::Voter {
                    return Ok(false);
                }
                if node.replica_role != ReplicaRole::Learner {
                    return Err(RaftError::InvalidRequest(format!(
                        "node {} is not a learner",
                        node_id
                    )));
                }
                node.replica_role = ReplicaRole::Voter;
                node.raft_role = StateRole::Follower;
                node.auto_promote = false;
                node.auto_promote_state = LearnerAutoPromoteState::Promoted;
                self.reset_leader_lease_epoch();
                self.refresh_replication_pipelines();
                Ok(true)
            }
            MembershipOperation::Remove(node_id) => {
                if !self.nodes.contains_key(&node_id) {
                    return Ok(false);
                }
                self.remove_peer(node_id)?;
                Ok(true)
            }
            MembershipOperation::TransferLeader(node_id) => {
                self.transfer_leader(node_id)?;
                Ok(true)
            }
        }
    }

    fn apply_committed_add(&mut self, peer: Peer) -> Result<bool, RaftError> {
        match self.nodes.get_mut(&peer.node_id) {
            None => {
                self.add_peer(peer)?;
                Ok(true)
            }
            Some(existing)
                if existing.replica_role == ReplicaRole::Learner
                    && peer.role == ReplicaRole::Voter =>
            {
                existing.replica_role = ReplicaRole::Voter;
                existing.raft_role = StateRole::Follower;
                existing.auto_promote = false;
                existing.auto_promote_state = LearnerAutoPromoteState::Promoted;
                self.reset_leader_lease_epoch();
                self.refresh_replication_pipelines();
                Ok(true)
            }
            Some(_) => Ok(false),
        }
    }

    pub fn catchup_report(
        &self,
        learner_id: NodeId,
    ) -> Result<LearnerCatchUpReport, RaftError> {
        let node = self
            .nodes
            .get(&learner_id)
            .ok_or(RaftError::NodeNotFound(learner_id))?;
        Ok(self
            .membership()
            .catchup_report(learner_id, node.match_index(), self.commit_index))
    }

    /// [`matrixraft_learner_promotion_estimate`] for `learner_id`, with the
    /// leader's last index and the configured election timeout filled in.
    ///
    /// The turn is the caller's measurement, because the turn is the caller's:
    /// it decided when to start catching this learner up and when to ask. The
    /// alternative is three more fields on every node of every group to
    /// remember a window the host already has.
    pub fn learner_promotion_estimate(
        &self,
        learner_id: NodeId,
        turn_entries: u64,
        turn_elapsed_ms: u64,
    ) -> Result<LearnerPromotionEstimate, RaftError> {
        let node = self
            .nodes
            .get(&learner_id)
            .ok_or(RaftError::NodeNotFound(learner_id))?;
        Ok(matrixraft_learner_promotion_estimate(
            learner_id,
            node.replica_role == ReplicaRole::Learner,
            node.match_index(),
            self.last_log_index,
            turn_entries,
            turn_elapsed_ms,
            self.config.election_timeout_ms,
        ))
    }

    pub fn learner_catch_up_loop(
        &mut self,
        learner_id: NodeId,
    ) -> Result<LearnerCatchUpLoopReport, RaftError> {
        let learner = self
            .nodes
            .get(&learner_id)
            .ok_or(RaftError::NodeNotFound(learner_id))?;
        if learner.replica_role != ReplicaRole::Learner {
            return Err(RaftError::InvalidRequest(format!(
                "node {} is not a learner",
                learner_id
            )));
        }
        self.catch_up_peer_with_reason(learner_id, "learner")
    }

    pub fn catch_up_peer(
        &mut self,
        peer_id: NodeId,
    ) -> Result<LearnerCatchUpLoopReport, RaftError> {
        self.catch_up_peer_with_reason(peer_id, "peer")
    }

    /// Recovers every healthy data-bearing peer without allocating an ID list.
    ///
    /// Membership keys stay stable during catch-up, so each bounded stack chunk
    /// can release the map borrow before the selected peers are mutated. Errors
    /// are reported individually and do not prevent later peers from running.
    pub(crate) fn catch_up_lagging_peers(
        &mut self,
        mut record_error: impl FnMut(NodeId, RaftError),
    ) -> u64 {
        let mut recovered = 0_u64;
        let mut after = std::ops::Bound::Unbounded;
        loop {
            let mut peer_ids = [0; NODE_ID_CHUNK];
            let mut peer_count = 0;
            let mut last_visited = None;
            for (&peer_id, node) in self
                .nodes
                .range((after, std::ops::Bound::Unbounded))
            {
                last_visited = Some(peer_id);
                if Some(peer_id) == self.leader_id
                    || !node.healthy
                    || !node.replica_role.can_serve_data()
                    || node.match_index() >= self.last_log_index
                {
                    continue;
                }
                peer_ids[peer_count] = peer_id;
                peer_count += 1;
                if peer_count == peer_ids.len() {
                    break;
                }
            }
            let Some(last_visited) = last_visited else {
                break;
            };
            after = std::ops::Bound::Excluded(last_visited);
            for &peer_id in &peer_ids[..peer_count] {
                match self.catch_up_peer_with_reason(peer_id, "") {
                    Ok(report) if report.caught_up => recovered = recovered.saturating_add(1),
                    Ok(_) => {}
                    Err(error) => record_error(peer_id, error),
                }
            }
        }
        recovered
    }

    pub fn broadcast_commit_index_to_old_paused_peers(&mut self) -> Result<u64, RaftError> {
        let Some(leader_id) = self.leader_id else {
            return Ok(0);
        };
        let mut sent = 0_u64;
        let mut after = std::ops::Bound::Unbounded;
        loop {
            let mut peer_ids = [0; NODE_ID_CHUNK];
            let mut peer_count = 0;
            for (&peer_id, _) in self
                .peer_pipelines
                .range((after, std::ops::Bound::Unbounded))
            {
                if peer_id == leader_id {
                    continue;
                }
                peer_ids[peer_count] = peer_id;
                peer_count += 1;
                if peer_count == peer_ids.len() {
                    break;
                }
            }
            if peer_count == 0 {
                break;
            }
            after = std::ops::Bound::Excluded(peer_ids[peer_count - 1]);
            for &peer_id in &peer_ids[..peer_count] {
                if !self
                    .nodes
                    .get(&peer_id)
                    .map(|node| node.healthy)
                    .unwrap_or(false)
                {
                    continue;
                }
                let should_send = self
                    .peer_pipelines
                    .get_mut(&peer_id)
                    .map(|pipeline| {
                        let status = pipeline.status();
                        !status.snapshot_sending
                            && !status.snapshot_installing
                            && pipeline.take_empty_append_due_to_old_pause()
                    })
                    .unwrap_or(false);
                if !should_send {
                    continue;
                }
                let peer_match_index = self
                    .nodes
                    .get(&peer_id)
                    .map(|node| node.match_index())
                    .unwrap_or_default();
                let request = AppendEntriesRequest {
                    group_id: self.group_id,
                    term: self.current_term,
                    leader_id,
                    prev_log_id: None,
                    entries: Vec::new(),
                    leader_commit: self.commit_index.min(peer_match_index),
                    lease_epoch: self.leader_lease_epoch,
                };
                let response = self.append_entries_to(peer_id, request)?;
                self.handle_append_entries_response(leader_id, peer_id, response)?;
                sent = sent.saturating_add(1);
            }
        }
        Ok(sent)
    }

    fn catch_up_peer_with_reason(
        &mut self,
        peer_id: NodeId,
        reason_prefix: &str,
    ) -> Result<LearnerCatchUpLoopReport, RaftError> {
        let max_round_entries = usize::try_from(
            self.config.pipeline_limits().max_replicate_batch_entries,
        )
        .unwrap_or(usize::MAX);
        let leader_id = self.leader_id.ok_or(RaftError::NoLeader)?;
        let leader_snapshot = self
            .nodes
            .get(&leader_id)
            .ok_or(RaftError::NodeNotFound(leader_id))?
            .installed_snapshot
            .clone();
        let leader_commit_index = self.commit_index;

        let peer = self
            .nodes
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?;
        let learner_match_index_before = peer.match_index();
        let mut installed_snapshot_index = None;
        if let Some(snapshot) = leader_snapshot {
            if snapshot.last_log_id.index > peer.match_index() {
                installed_snapshot_index = Some(snapshot.last_log_id.index);
                peer.installed_snapshot = Some(snapshot);
            }
        }
        let current_match = peer.match_index();

        // Entries are immutable and already shared by every caught-up node.
        // Clone bounded runs of handles on the stack, release the leader
        // borrow, then append those same entries to the lagging peer. This
        // avoids copying every payload and allocating a replacement `Arc` for
        // each retained entry.
        let (mut next_position, missing_entry_count) = {
            let leader = self
                .nodes
                .get(&leader_id)
                .ok_or(RaftError::NodeNotFound(leader_id))?;
            let position = leader.log_position_at_or_after(current_match.saturating_add(1));
            let count = position
                .map(|position| leader.log.len().saturating_sub(position))
                .unwrap_or_default()
                .min(max_round_entries);
            (position, count)
        };
        if missing_entry_count > 0 {
            let peer = self
                .nodes
                .get_mut(&peer_id)
                .ok_or(RaftError::NodeNotFound(peer_id))?;
            if peer.replica_role != ReplicaRole::Witness {
                // Catch-up often arrives one entry at a time. Geometric growth
                // keeps that steady stream from reallocating on every visit.
                peer.log.reserve(missing_entry_count);
            }
        }
        let mut remaining_entries = missing_entry_count;
        while let Some(position) = next_position {
            let mut entries: [Option<Arc<LogEntry>>; NODE_ID_CHUNK] =
                std::array::from_fn(|_| None);
            let mut entry_count = 0;
            {
                let leader = self
                    .nodes
                    .get(&leader_id)
                    .ok_or(RaftError::NodeNotFound(leader_id))?;
                for entry in leader.log[position..]
                    .iter()
                    .take(entries.len().min(remaining_entries))
                {
                    entries[entry_count] = Some(Arc::clone(entry));
                    entry_count += 1;
                }
                let following_position = position.saturating_add(entry_count);
                remaining_entries = remaining_entries.saturating_sub(entry_count);
                next_position = (remaining_entries > 0 && following_position < leader.log.len())
                    .then_some(following_position);
            }
            if entry_count == 0 {
                break;
            }
            let peer = self
                .nodes
                .get_mut(&peer_id)
                .ok_or(RaftError::NodeNotFound(peer_id))?;
            for entry in &mut entries[..entry_count] {
                let entry = entry.take().expect("filled catch-up entry");
                if peer.replica_role == ReplicaRole::Witness {
                    peer.append_witness_entry(&entry, false);
                } else {
                    peer.append_entry(entry);
                }
            }
        }
        let peer = self
            .nodes
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?;
        peer.advance_commit(leader_commit_index.min(peer.match_index()));
        let learner_match_index_after = peer.match_index();

        let caught_up = if let Some(pipeline) = self.peer_pipelines.get_mut(&peer_id) {
            if let Some(snapshot_index) = installed_snapshot_index {
                let snapshot_id = format!("catchup-{peer_id}-{snapshot_index}");
                pipeline
                    .begin_snapshot_install(snapshot_id, snapshot_index, 1)
                    .ok();
                pipeline.receive_snapshot_chunk(0, true).ok();
                pipeline.mark_snapshot_rejoin_after_compacted_log();
            }
            let response = AppendEntriesResponse {
                term: self.current_term,
                success: true,
                match_index: learner_match_index_after,
                rejection_hint: None,
                rejected_index: None,
                require_snapshot: None,
                snapshot_state: SnapshotState::None,
                lease_confirmation_epoch: 0,
                lease_duration_ms: 0,
            };
            let _ = pipeline.handle_append_response(&response);
            pipeline.record_learner_catchup_round(leader_commit_index)
        } else {
            learner_match_index_after >= leader_commit_index
        };
        self.mark_peer_active(peer_id)?;
        self.refresh_cluster_indexes();
        if caught_up {
            self.promote_caught_up_auto_learner(peer_id)?;
        }

        Ok(LearnerCatchUpLoopReport {
            learner_id: peer_id,
            leader_commit_index,
            learner_match_index_before,
            learner_match_index_after,
            rounds: self
                .peer_pipelines
                .get(&peer_id)
                .map(|pipeline| pipeline.status().learner_catchup_rounds)
                .unwrap_or_default(),
            caught_up,
            reason: if reason_prefix.is_empty() {
                String::new()
            } else if caught_up {
                format!("{reason_prefix}_caught_up")
            } else {
                format!("{reason_prefix}_still_lagging")
            },
        })
    }

    fn promote_caught_up_auto_learner(
        &mut self,
        learner_id: NodeId,
    ) -> Result<bool, RaftError> {
        let should_promote = self
            .nodes
            .get(&learner_id)
            .map(|learner| {
                learner.replica_role == ReplicaRole::Learner
                    && learner.auto_promote
                    && learner.match_index() > 0
                    && learner.match_index() >= self.commit_index
            })
            .unwrap_or(false);
        if !should_promote {
            return Ok(false);
        }
        if let Some(learner) = self.nodes.get_mut(&learner_id) {
            learner.auto_promote_state = LearnerAutoPromoteState::Promoting;
        }
        self.promote_peer(learner_id)?;
        Ok(true)
    }

    pub fn auto_promote_learner(
        &mut self,
        learner_id: NodeId,
    ) -> Result<LearnerAutoPromoteReport, RaftError> {
        let (auto_promote, state_before, learner_match_index) = {
            let learner = self
                .nodes
                .get(&learner_id)
                .ok_or(RaftError::NodeNotFound(learner_id))?;
            if learner.replica_role == ReplicaRole::Voter
                && learner.auto_promote_state == LearnerAutoPromoteState::Promoted
            {
                return Ok(LearnerAutoPromoteReport {
                    learner_id,
                    auto_promote: true,
                    state_before: LearnerAutoPromoteState::Promoted,
                    state_after: LearnerAutoPromoteState::Promoted,
                    catchup: None,
                    promoted: true,
                    reason: "learner_promoted".to_string(),
                });
            }
            if learner.replica_role != ReplicaRole::Learner {
                return Err(RaftError::InvalidRequest(format!(
                    "node {} is not a learner",
                    learner_id
                )));
            }
            (
                learner.auto_promote,
                learner.auto_promote_state,
                learner.match_index(),
            )
        };

        if !auto_promote {
            return Ok(LearnerAutoPromoteReport {
                learner_id,
                auto_promote,
                state_before,
                state_after: state_before,
                catchup: None,
                promoted: false,
                reason: "auto_promote_disabled".to_string(),
            });
        }

        if state_before == LearnerAutoPromoteState::Stop && learner_match_index == 0 {
            return Ok(LearnerAutoPromoteReport {
                learner_id,
                auto_promote,
                state_before,
                state_after: state_before,
                catchup: None,
                promoted: false,
                reason: "learner_has_no_matched_log".to_string(),
            });
        }

        let catchup_state = if state_before == LearnerAutoPromoteState::Promoting {
            LearnerAutoPromoteState::Promoting
        } else {
            LearnerAutoPromoteState::Check
        };
        if let Some(learner) = self.nodes.get_mut(&learner_id) {
            learner.auto_promote_state = catchup_state;
        }

        if let Some(learner) = self.nodes.get_mut(&learner_id) {
            learner.auto_promote = false;
        }
        let catchup = self.learner_catch_up_loop(learner_id);
        if let Some(learner) = self.nodes.get_mut(&learner_id) {
            learner.auto_promote = auto_promote;
        }
        let catchup = catchup?;
        if state_before == LearnerAutoPromoteState::Stop
            && learner_match_index < self.last_log_index
        {
            return Ok(LearnerAutoPromoteReport {
                learner_id,
                auto_promote,
                state_before,
                state_after: catchup_state,
                catchup: Some(catchup),
                promoted: false,
                reason: "learner_check_turn_started".to_string(),
            });
        }
        if !catchup.caught_up {
            return Ok(LearnerAutoPromoteReport {
                learner_id,
                auto_promote,
                state_before,
                state_after: catchup_state,
                catchup: Some(catchup),
                promoted: false,
                reason: "learner_still_lagging".to_string(),
            });
        }

        if self.membership_change_fence_active() {
            return Ok(LearnerAutoPromoteReport {
                learner_id,
                auto_promote,
                state_before,
                state_after: catchup_state,
                catchup: Some(catchup),
                promoted: false,
                reason: "membership_change_pending".to_string(),
            });
        }

        if self
            .nodes
            .get(&learner_id)
            .map(|node| node.replica_role == ReplicaRole::Voter)
            .unwrap_or(false)
        {
            return Ok(LearnerAutoPromoteReport {
                learner_id,
                auto_promote,
                state_before,
                state_after: LearnerAutoPromoteState::Promoted,
                catchup: Some(catchup),
                promoted: true,
                reason: "learner_promoted".to_string(),
            });
        }

        if let Some(learner) = self.nodes.get_mut(&learner_id) {
            learner.auto_promote_state = LearnerAutoPromoteState::Promoting;
        }
        self.promote_peer(learner_id)?;
        Ok(LearnerAutoPromoteReport {
            learner_id,
            auto_promote,
            state_before,
            state_after: LearnerAutoPromoteState::Promoted,
            catchup: Some(catchup),
            promoted: true,
            reason: "learner_promoted".to_string(),
        })
    }

    pub fn witness_quorum_report<I>(&mut self, acknowledgements: I) -> WitnessQuorumReport
    where
        I: IntoIterator<Item = NodeId>,
    {
        let membership = self.membership();
        let acknowledgements: Vec<_> = acknowledgements.into_iter().collect();
        let acknowledged = membership
            .voters
            .iter()
            .chain(
                (!self.ignore_witness)
                    .then_some(&membership.witnesses)
                    .into_iter()
                    .flatten(),
            )
            .filter(|node_id| acknowledgements.contains(node_id))
            .count() as u64;
        let required = membership.quorum_size_with_witness_policy(self.ignore_witness) as u64;
        let reached = acknowledged >= required;
        for witness_id in &membership.witnesses {
            if let Some(pipeline) = self.peer_pipelines.get_mut(witness_id) {
                pipeline.record_witness_quorum(acknowledged, required);
            }
        }
        WitnessQuorumReport {
            required,
            acknowledged,
            reached,
            voters: membership.voters,
            witnesses: membership.witnesses,
        }
    }

    pub fn install_snapshot_to(
        &mut self,
        target: NodeId,
        snapshot: RaftSnapshot,
        fence: ApplySnapshotFence,
    ) -> Result<(), RaftError> {
        if snapshot.group_id != self.group_id {
            return Err(RaftError::InvalidRequest(
                "snapshot group id mismatch".to_string(),
            ));
        }
        matrixraft_validate_snapshot_install(&snapshot, &fence)?;
        let node = self
            .nodes
            .get_mut(&target)
            .ok_or(RaftError::NodeNotFound(target))?;
        let snapshot_index = snapshot.meta.last_log_id.index;
        match node.rejected_apply_index {
            Some(required_index) => {
                let required_index = required_index.get();
                if snapshot_index < required_index {
                    return Err(RaftError::InvalidRequest(format!(
                        "snapshot index {snapshot_index} is below rejected apply index {required_index}"
                    )));
                }
            }
            None => {
                if node.safety_applied_index < node.applied_index {
                    let safety_applied_index = node.safety_applied_index;
                    let applied_index = node.applied_index;
                    return Err(RaftError::InvalidRequest(format!(
                        "cannot install snapshot while node {target} has inflight apply tasks {safety_applied_index}..{applied_index}"
                    )));
                }
                if node.applied_index < node.commit_index {
                    let applied_index = node.applied_index;
                    let commit_index = node.commit_index;
                    return Err(RaftError::InvalidRequest(format!(
                        "cannot install snapshot while node {target} has unapplied entries {applied_index}..{commit_index}"
                    )));
                }
                if snapshot_index <= node.commit_index {
                    let committed_index = node.commit_index;
                    return Err(RaftError::InvalidRequest(format!(
                        "snapshot index {snapshot_index} is not newer than committed index {committed_index}"
                    )));
                }
            }
        }
        let snapshot_membership = snapshot.meta.membership.clone();
        let snapshot_members = snapshot.meta.members.clone();
        node.install_snapshot(snapshot);
        self.clear_reorder_queue_for(target);
        self.reset_membership_from_snapshot(target, &snapshot_membership, &snapshot_members);
        self.mark_snapshot_membership_floor_applied(snapshot_index);
        self.snapshot_installers.remove(&target);
        self.pending_snapshots.remove(&target);
        if let Some(pipeline) = self.peer_pipelines.get_mut(&target) {
            pipeline
                .begin_snapshot_install(
                    format!("installed-{target}-{snapshot_index}"),
                    snapshot_index,
                    1,
                )
                .ok();
            pipeline.receive_snapshot_chunk(0, true).ok();
        }
        self.refresh_cluster_indexes();
        Ok(())
    }

    pub fn install_snapshot_with_tail_to(
        &mut self,
        target: NodeId,
        snapshot: RaftSnapshot,
        fence: ApplySnapshotFence,
        tail_entries: Vec<LogEntry>,
    ) -> Result<(), RaftError> {
        let snapshot_index = snapshot.meta.last_log_id.index;
        if let Some(first_tail) = tail_entries.first() {
            if first_tail.log_id.index <= snapshot_index {
                return Err(RaftError::InvalidRequest(
                    "tail catch-up entry overlaps installed snapshot".to_string(),
                ));
            }
        }
        let installed_snapshot_index = self
            .nodes
            .get(&target)
            .ok_or(RaftError::NodeNotFound(target))?
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_log_id.index);
        match installed_snapshot_index {
            Some(index) if index == snapshot_index => {}
            Some(index) if index > snapshot_index => {
                return Err(RaftError::InvalidRequest(format!(
                    "snapshot index {snapshot_index} is older than installed snapshot index {index}"
                )));
            }
            _ => self.install_snapshot_to(target, snapshot, fence)?,
        }
        let node = self
            .nodes
            .get_mut(&target)
            .ok_or(RaftError::NodeNotFound(target))?;
        for entry in tail_entries {
            node.append_entry(Arc::new(entry));
        }
        node.advance_commit(self.commit_index.max(node.match_index()));
        if let Some(pipeline) = self.peer_pipelines.get_mut(&target) {
            let response = AppendEntriesResponse {
                term: self.current_term,
                success: true,
                match_index: node.match_index(),
                rejection_hint: None,
                rejected_index: None,
                require_snapshot: None,
                snapshot_state: SnapshotState::None,
                lease_confirmation_epoch: 0,
                lease_duration_ms: 0,
            };
            let _ = pipeline.handle_append_response(&response);
            pipeline.mark_snapshot_rejoin_after_compacted_log();
        }
        self.refresh_cluster_indexes();
        Ok(())
    }

    pub fn compact_logs_through(&mut self, log_index: LogIndex) -> u64 {
        let limit = self
            .leader_id
            .and_then(|leader_id| self.min_replicated_index(leader_id).ok());
        self.compact_logs_through_with_leader_limit(log_index, limit)
    }

    /// Compact every node's log, clamping the **leader's** to `leader_limit`.
    ///
    /// The leader keeps what a follower still needs so it can serve it, which
    /// is why `compact_logs_through` clamps it to the slowest replica. Under
    /// memory pressure that clamp is what has to give -- see
    /// [`RaftCluster::release_memory`] -- so the limit is a parameter rather
    /// than recomputed here. It used to be recomputed, which made the pressure
    /// tier ineffective: the caller asked for the applied index and this
    /// clamped the leader back to the lagging follower anyway.
    fn compact_logs_through_with_leader_limit(
        &mut self,
        log_index: LogIndex,
        leader_limit: Option<LogIndex>,
    ) -> u64 {
        let leader_id = self.leader_id;
        let leader_compaction_limit = leader_limit;
        let removed = self
            .nodes
            .iter_mut()
            .map(|(node_id, node)| {
                let log_index = if Some(*node_id) == leader_id {
                    leader_compaction_limit
                        .map(|limit| log_index.min(limit))
                        .unwrap_or(log_index)
                } else {
                    log_index
                };
                node.compact_log_through(log_index)
            })
            .sum();
        self.refresh_cluster_indexes();
        removed
    }

    pub fn compact_logs_with_storage_fence(
        &mut self,
        log_index: LogIndex,
        fence: StorageApplyFence,
    ) -> Result<WalCompactionReport, RaftError> {
        if let Err(error) = matrixraft_validate_storage_apply_fence(&fence) {
            return Ok(WalCompactionReport {
                requested_log_index: log_index,
                released_segments: 0,
                retained_range: self.log_retained_range(),
                fence_valid: false,
                blocker: Some(error.to_string()),
            });
        }
        if fence.durable_applied_index < log_index || fence.storage_flushed_index < log_index {
            return Ok(WalCompactionReport {
                requested_log_index: log_index,
                released_segments: 0,
                retained_range: self.log_retained_range(),
                fence_valid: false,
                blocker: Some("compaction fence is behind requested log index".to_string()),
            });
        }
        let removed_entries = self.compact_logs_through(log_index);
        Ok(WalCompactionReport {
            requested_log_index: log_index,
            released_segments: removed_entries,
            retained_range: self.log_retained_range(),
            fence_valid: true,
            blocker: None,
        })
    }

    fn log_retained_range(&self) -> LogRetainedRange {
        // Each node's log is index-ordered, so its bounds are its ends.
        let first_log_index = self
            .nodes
            .values()
            .filter_map(|node| node.log.first().map(|entry| entry.log_id.index))
            .min()
            .unwrap_or_default();
        let last_log_index = self
            .nodes
            .values()
            .filter_map(|node| node.log.last().map(|entry| entry.log_id.index))
            .max()
            .unwrap_or(self.last_log_index);
        let record_count = self.nodes.values().map(|node| node.log.len() as u64).sum();
        LogRetainedRange {
            first_log_index,
            last_log_index,
            first_segment_id: 0,
            last_segment_id: 0,
            record_count,
        }
    }

    /// Reclaim log memory, and say whether anything was released.
    ///
    /// Two tiers, because one is not enough. While memory is comfortable this
    /// releases only up to the slowest replica, so a follower that is behind
    /// can still be caught up from the log. Once
    /// [`RaftCluster::should_release_memory`] is true it releases up to what
    /// the host has confirmed applied instead, even though that strands a
    /// lagging follower -- which then recovers by snapshot, the path a follower
    /// below the retained floor already takes.
    ///
    /// The second tier is available only when `can_trigger_snapshot` is set.
    /// Without it the engine cannot ask the state machine for a snapshot, so a
    /// follower whose entries were released could never be served again -- the
    /// complete log has to be kept. That is why the option is safe to turn on
    /// and not safe to turn back off.
    ///
    /// Without the second tier a follower that was away and came back behind
    /// pins the minimum and nothing can be released, while `is_busy` refuses
    /// proposals over the same limit: measured at 27 of 30 writes refused with
    /// the state machine already applied ten entries past what the follower
    /// held. Stranding one follower is the cheaper of the two.
    ///
    /// Two properties here have no test, and deliberately. **That the second
    /// tier is conditional** is unobservable: with a follower behind,
    /// `min_replicated_index` is at most 1, so the first tier returns early and
    /// releases nothing at all -- indistinguishable from doing nothing in
    /// exactly the case where the tiers differ -- and with no follower behind
    /// both tiers release to the same index. **That the floor is
    /// `safety_applied_index` rather than `applied_index`** has no observable
    /// from outside the crate: compaction removes from the front, so
    /// `last_log_index` does not move, and nothing exposes the retained floor.
    /// Both survive a plant for those reasons rather than for want of trying.
    pub fn release_memory(&mut self) -> Result<bool, RaftError> {
        // The clamp on the leader's own log, stated in both cases rather than
        // left to a default: outside memory pressure it is the slowest
        // replica, so the leader keeps whatever a follower still needs; under
        // pressure it is what the host has applied, which is the clamp the
        // second tier exists to lift. `None` would mean *no* clamp, which is
        // looser than either.
        let mut leader_limit = None;
        let release_index = if let Some(leader_id) = self.leader_id {
            // Which floor applies depends on whether a snapshot can rescue a
            // follower whose entries go. When it cannot, an unreachable member
            // still counts, because the log is the only way it will ever be
            // served.
            let replicated = if self.config.can_trigger_snapshot {
                self.min_replicated_index(leader_id)?
            } else {
                self.min_index_any_member_needs(leader_id)?
            };
            // The second tier needs a snapshot to be possible. With
            // `can_trigger_snapshot` off the engine cannot ask the state
            // machine for one -- only the host can send one -- so a follower
            // whose entries were released can never be served again, and the
            // complete log has to be kept at every moment. Accepting the write
            // stall is the lesser harm: a stall ends when the follower catches
            // up, and an unrecoverable follower does not.
            if self.should_release_memory() && self.config.can_trigger_snapshot {
                let applied = self
                    .nodes
                    .get(&leader_id)
                    .map(|leader| leader.safety_applied_index)
                    .unwrap_or(replicated);
                leader_limit = Some(replicated.max(applied));
                replicated.max(applied)
            } else {
                leader_limit = Some(replicated);
                replicated
            }
        } else {
            self.nodes
                .values()
                .map(|node| node.safety_applied_index)
                .min()
                .unwrap_or_default()
        };
        if release_index <= 1 {
            return Ok(false);
        }
        Ok(self.compact_logs_through_with_leader_limit(release_index - 1, leader_limit) > 0)
    }

    pub fn is_busy(&self) -> bool {
        let Some(leader_id) = self.leader_id else {
            return false;
        };
        let Some(leader) = self.nodes.get(&leader_id) else {
            return false;
        };
        leader.retained_log_bytes() >= self.config.max_log_buffer_bytes
    }

    pub fn should_release_memory(&self) -> bool {
        let Some(leader_id) = self.leader_id else {
            return false;
        };
        let Some(leader) = self.nodes.get(&leader_id) else {
            return false;
        };
        let high_watermark = self
            .config
            .max_log_buffer_bytes
            .saturating_mul(9)
            .saturating_div(10)
            .max(1);
        leader.retained_log_bytes() >= high_watermark
    }

    pub fn checkpoint_snapshot(
        &self,
        node_id: NodeId,
        snapshot_id: impl Into<String>,
    ) -> Result<RaftSnapshot, RaftError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        let snapshot_index = node.commit_index.max(node.match_index());
        // Encoded before the metadata is built, so the declared length is the
        // length of the payload beside it rather than a number that has to be
        // kept in step by hand.
        // Protobuf, not JSON. The JSON form cost 4.0 bytes per command byte
        // asymptotically and 11.1x for a log of small commands, measured in
        // `what_a_checkpoint_payload_costs`.
        let entries: Vec<LogEntry> = node.log.iter().map(|entry| (**entry).clone()).collect();
        let payload = crate::wal_binary::matrixraft_encode_log(&entries);
        Ok(RaftSnapshot {
            group_id: self.group_id,
            meta: SnapshotMetadata {
                snapshot_id: snapshot_id.into(),
                last_log_id: LogId {
                    term: node.hard_state.current_term,
                    index: snapshot_index,
                },
                membership: self.node_ids(),
                members: self.snapshot_members(),
                payload_bytes: payload.len() as u64,
            },
            payload,
        })
    }

    pub fn install_snapshot_chunk_to(
        &mut self,
        target: NodeId,
        request: InstallSnapshotRequest,
    ) -> Result<InstallSnapshotResponse, RaftError> {
        if request.group_id != self.group_id {
            return Err(RaftError::InvalidRequest(
                "snapshot install group id mismatch".to_string(),
            ));
        }
        // Saturating because this runs before anything has validated the
        // offset: a peer sends it, and `SnapshotInstallState::install_chunk`
        // does not get to reject it until further down. `offset = u64::MAX`
        // with one byte of data panicked here with "attempt to add with
        // overflow" in any build with overflow checks, the default debug
        // profile included -- one crafted chunk, one downed node. Saturated,
        // the offset no longer matches `next_offset` and the chunk is refused
        // the way any other bad offset is.
        let next_offset = request
            .chunk
            .offset
            .saturating_add(request.chunk.data.len() as u64);
        if let Some(response) =
            self.reject_snapshot_before_observe(target, &request, next_offset)?
        {
            return Ok(response);
        }
        self.observe_snapshot_leader(&request);
        if let Some(response) = self.stale_snapshot_chunk_response(target, &request, next_offset)? {
            return Ok(response);
        }
        let installed_snapshot_index = self
            .nodes
            .get(&target)
            .ok_or(RaftError::NodeNotFound(target))?
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_log_id.index)
            .unwrap_or_default();
        if request.chunk.meta.last_log_id.index <= installed_snapshot_index {
            self.snapshot_installers.remove(&target);
            return Ok(InstallSnapshotResponse {
                throttled: false,
                term: self.current_term.max(request.term),
                accepted: true,
                next_offset,
                committed_index: installed_snapshot_index,
                reason: "stale_snapshot_ignored".to_string(),
            });
        }

        if let Some(installer) = self.snapshot_installers.get(&target) {
            if request.chunk.offset == 0 && installer.meta != request.chunk.meta {
                return Ok(InstallSnapshotResponse {
                    throttled: false,
                    term: self.current_term.max(request.term),
                    accepted: true,
                    next_offset: installer.next_offset,
                    committed_index: 0,
                    reason: "snapshot_install_ignored_while_receiving".to_string(),
                });
            }
        }

        let installer = match self.snapshot_installers.get_mut(&target) {
            Some(installer) if request.chunk.offset == 0 && installer.next_offset != 0 => {
                self.snapshot_installers.insert(
                    target,
                    SnapshotInstallState::new(request.chunk.meta.clone()),
                );
                self.snapshot_installers
                    .get_mut(&target)
                    .expect("snapshot installer inserted")
            }
            Some(installer) => installer,
            None => {
                if request.chunk.offset != 0 {
                    return Err(RaftError::InvalidRequest(format!(
                        "snapshot chunk offset {} arrived before offset 0",
                        request.chunk.offset
                    )));
                }
                self.snapshot_installers.insert(
                    target,
                    SnapshotInstallState::new(request.chunk.meta.clone()),
                );
                self.snapshot_installers
                    .get_mut(&target)
                    .expect("snapshot installer inserted")
            }
        };
        installer.install_chunk(request.chunk)?;
        if !installer.complete {
            return Ok(InstallSnapshotResponse {
                throttled: false,
                term: self.current_term.max(request.term),
                accepted: true,
                next_offset,
                committed_index: 0,
                reason: "snapshot_chunk_accepted".to_string(),
            });
        }

        let install = self
            .snapshot_installers
            .remove(&target)
            .expect("completed snapshot installer");
        let snapshot = install.finish(self.group_id)?;
        let snapshot_index = snapshot.meta.last_log_id.index;
        let fence = ApplySnapshotFence {
            applied_index: snapshot_index,
            commit_index: snapshot_index,
            installed_snapshot_index: snapshot_index,
            // The snapshot index is the peer's `chunk.meta.last_log_id.index`,
            // so u64::MAX panicked here too.
            first_retained_log_index: snapshot_index.saturating_add(1),
        };
        if !self.install_or_queue_completed_snapshot(target, snapshot, fence)? {
            return Ok(InstallSnapshotResponse {
                throttled: false,
                term: self.current_term.max(request.term),
                accepted: true,
                next_offset,
                committed_index: 0,
                reason: "snapshot_pending_apply".to_string(),
            });
        }
        Ok(InstallSnapshotResponse {
            throttled: false,
            term: self.current_term.max(request.term),
            accepted: true,
            next_offset,
            committed_index: snapshot_index,
            reason: "snapshot_installed".to_string(),
        })
    }

    pub fn install_snapshot_lifecycle_request_to(
        &mut self,
        target: NodeId,
        lifecycle: &mut SnapshotLifecycle,
        request: InstallSnapshotRequest,
    ) -> Result<InstallSnapshotResponse, RaftError> {
        if request.group_id != self.group_id {
            return Err(RaftError::InvalidRequest(
                "snapshot lifecycle group id mismatch".to_string(),
            ));
        }
        let request_term = request.term;
        // Saturating because this runs before anything has validated the
        // offset: a peer sends it, and `SnapshotInstallState::install_chunk`
        // does not get to reject it until further down. `offset = u64::MAX`
        // with one byte of data panicked here with "attempt to add with
        // overflow" in any build with overflow checks, the default debug
        // profile included -- one crafted chunk, one downed node. Saturated,
        // the offset no longer matches `next_offset` and the chunk is refused
        // the way any other bad offset is.
        let next_offset = request
            .chunk
            .offset
            .saturating_add(request.chunk.data.len() as u64);
        if let Some(response) =
            self.reject_snapshot_before_observe(target, &request, next_offset)?
        {
            return Ok(response);
        }
        self.observe_snapshot_leader(&request);
        if let Some(response) = self.stale_snapshot_chunk_response(target, &request, next_offset)? {
            return Ok(response);
        }
        let installed_snapshot_index = self
            .nodes
            .get(&target)
            .ok_or(RaftError::NodeNotFound(target))?
            .installed_snapshot
            .as_ref()
            .map(|snapshot| snapshot.last_log_id.index)
            .unwrap_or_default();
        match lifecycle.install_request(request)? {
            Some(snapshot) => {
                let snapshot_index = snapshot.meta.last_log_id.index;
                if snapshot_index <= installed_snapshot_index {
                    return Ok(InstallSnapshotResponse {
                        throttled: false,
                        term: self.current_term.max(request_term),
                        accepted: true,
                        next_offset,
                        committed_index: installed_snapshot_index,
                        reason: "stale_snapshot_ignored".to_string(),
                    });
                }
                self.install_snapshot_to(
                    target,
                    snapshot,
                    ApplySnapshotFence {
                        applied_index: snapshot_index,
                        commit_index: snapshot_index,
                        installed_snapshot_index: snapshot_index,
                        // The snapshot index is the peer's `chunk.meta.last_log_id.index`,
            // so u64::MAX panicked here too.
            first_retained_log_index: snapshot_index.saturating_add(1),
                    },
                )?;
                Ok(InstallSnapshotResponse {
                    throttled: false,
                    term: self.current_term.max(request_term),
                    accepted: true,
                    next_offset,
                    committed_index: snapshot_index,
                    reason: "snapshot_installed".to_string(),
                })
            }
            None => Ok(InstallSnapshotResponse {
                throttled: false,
                term: self.current_term.max(request_term),
                accepted: true,
                next_offset,
                committed_index: 0,
                reason: "snapshot_chunk_accepted".to_string(),
            }),
        }
    }

    fn stale_snapshot_chunk_response(
        &mut self,
        target: NodeId,
        request: &InstallSnapshotRequest,
        next_offset: u64,
    ) -> Result<Option<InstallSnapshotResponse>, RaftError> {
        let node = self
            .nodes
            .get(&target)
            .ok_or(RaftError::NodeNotFound(target))?;
        let snapshot_index = request.chunk.meta.last_log_id.index;
        let stale = match node.rejected_apply_index {
            Some(required_index) => snapshot_index < required_index.get(),
            None => snapshot_index <= node.commit_index,
        };
        if !stale {
            return Ok(None);
        }
        let committed_index = node.commit_index;
        self.snapshot_installers.remove(&target);
        Ok(Some(InstallSnapshotResponse {
            throttled: false,
            term: self.current_term.max(request.term),
            accepted: true,
            next_offset,
            committed_index,
            reason: "stale_snapshot_ignored".to_string(),
        }))
    }

    fn install_or_queue_completed_snapshot(
        &mut self,
        target: NodeId,
        snapshot: RaftSnapshot,
        fence: ApplySnapshotFence,
    ) -> Result<bool, RaftError> {
        match self.install_snapshot_to(target, snapshot.clone(), fence.clone()) {
            Ok(()) => Ok(true),
            Err(error) if Self::snapshot_install_waits_for_apply(&error) => {
                self.pending_snapshots.insert(
                    target,
                    PendingSnapshotInstall { snapshot, fence },
                );
                Ok(false)
            }
            Err(error) => Err(error),
        }
    }

    fn try_install_pending_snapshot_to(
        &mut self,
        target: NodeId,
    ) -> Result<bool, RaftError> {
        let Some(pending) = self.pending_snapshots.get(&target).cloned() else {
            return Ok(false);
        };
        match self.install_snapshot_to(target, pending.snapshot, pending.fence) {
            Ok(()) => Ok(true),
            Err(error) if Self::snapshot_install_waits_for_apply(&error) => Ok(false),
            Err(error) => Err(error),
        }
    }

    fn snapshot_install_waits_for_apply(error: &RaftError) -> bool {
        match error {
            RaftError::InvalidRequest(reason) => {
                reason.contains("has inflight apply tasks")
                    || reason.contains("has unapplied entries")
            }
            _ => false,
        }
    }

    fn reject_snapshot_before_observe(
        &self,
        target: NodeId,
        request: &InstallSnapshotRequest,
        next_offset: u64,
    ) -> Result<Option<InstallSnapshotResponse>, RaftError> {
        let node = self
            .nodes
            .get(&target)
            .ok_or(RaftError::NodeNotFound(target))?;
        if request.term < self.current_term {
            return Ok(Some(InstallSnapshotResponse {
                throttled: false,
                term: node.hard_state.current_term.max(self.current_term),
                accepted: false,
                next_offset,
                committed_index: 0,
                reason: "stale_term".to_string(),
            }));
        }
        match self.nodes.get(&request.leader_id) {
            Some(leader) if leader.replica_role.can_be_leader() && leader.healthy => {
                return Ok(None);
            }
            Some(leader) if leader.replica_role.can_be_leader() => {
                return Ok(Some(InstallSnapshotResponse {
                    throttled: false,
                    term: node.hard_state.current_term.max(self.current_term),
                    accepted: false,
                    next_offset,
                    committed_index: 0,
                    reason: "leader_unavailable".to_string(),
                }));
            }
            _ => {}
        }
        Ok(Some(InstallSnapshotResponse {
            throttled: false,
            term: node.hard_state.current_term.max(self.current_term),
            accepted: false,
            next_offset,
            committed_index: 0,
            reason: "leader_not_member".to_string(),
        }))
    }

    fn observe_snapshot_leader(&mut self, request: &InstallSnapshotRequest) {
        if request.term < self.current_term {
            return;
        }
        if request.term > self.current_term {
            self.last_index_before_current_term = self.last_log_index;
            self.current_term = request.term;
            self.clear_reorder_queues();
        }
        if self.leader_id != Some(request.leader_id) {
            if let Some(transferee_id) = self
                .active_leader_transfer()
                .map(|transfer| transfer.transferee_id)
            {
                if transferee_id == request.leader_id {
                    self.complete_leader_transfer("transferee_became_leader");
                } else {
                    self.abort_leader_transfer("snapshot_leader_changed");
                }
            }
            self.leader_id = Some(request.leader_id);
            self.clear_reorder_queues();
            self.reset_leader_lease_epoch();
            self.invalidate_follower_lease();
        }
        for (peer_id, peer) in self.nodes.iter_mut() {
            peer.hard_state.current_term = peer.hard_state.current_term.max(request.term);
            peer.raft_role = if *peer_id == request.leader_id {
                StateRole::Leader
            } else if peer.replica_role == ReplicaRole::Learner {
                StateRole::Learner
            } else {
                StateRole::Follower
            };
        }
    }

    pub fn status(&self, node_id: NodeId) -> Result<StatusSnapshot, RaftError> {
        let node = self
            .nodes
            .get(&node_id)
            .ok_or(RaftError::NodeNotFound(node_id))?;
        Ok(StatusSnapshot {
            group_id: self.group_id,
            node_id,
            role: node.raft_role,
            term: node.hard_state.current_term,
            leader_id: self.leader_id,
            commit_index: node.commit_index,
            applied_index: node.applied_index,
            last_log_index: node.match_index(),
            last_snapshot_index: node
                .installed_snapshot
                .as_ref()
                .map(|snapshot| snapshot.last_log_id.index)
                .unwrap_or_default(),
            peers: self
                .nodes
                .iter()
                .filter(|(peer_id, _)| **peer_id != node_id)
                .map(|(peer_id, peer)| PeerStatus {
                    node_id: *peer_id,
                    matched: peer.match_index(),
                    next_index: peer.match_index().saturating_add(1),
                    learner: peer.replica_role == ReplicaRole::Learner,
                    healthy: peer.healthy,
                    lag: node.match_index().saturating_sub(peer.match_index()),
                })
                .collect(),
        })
    }

    pub fn cluster_status_report(&self) -> Result<ClusterStatusReport, RaftError> {
        let nodes = self
            .node_ids()
            .into_iter()
            .map(|node_id| self.status(node_id))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(matrixraft_cluster_status_report(
            self.group_id,
            self.leader_id,
            self.active_leader_transfer().cloned(),
            nodes,
        ))
    }

    pub fn snapshot_trigger_in_progress(&self) -> Option<&SnapshotTriggerState> {
        self.snapshot_trigger.as_deref()
    }

    pub fn duplicate_snapshot_trigger_requests(&self) -> u64 {
        self.duplicate_snapshot_trigger_requests
    }

    pub fn snapshot_trigger_status(&self) -> SnapshotTriggerStatus {
        SnapshotTriggerStatus {
            in_progress: self.snapshot_trigger.is_some(),
            snapshot_id: self
                .snapshot_trigger
                .as_ref()
                .map(|trigger| trigger.meta.snapshot_id.clone()),
            last_log_id: self
                .snapshot_trigger
                .as_ref()
                .map(|trigger| trigger.meta.last_log_id.clone()),
            elapsed_ticks: self
                .snapshot_trigger
                .as_ref()
                .map(|trigger| trigger.elapsed_ticks)
                .unwrap_or_default(),
            timeout_ticks: self
                .snapshot_trigger
                .as_ref()
                .map(|trigger| trigger.timeout_ticks)
                .unwrap_or_default(),
            timed_out: self
                .snapshot_trigger
                .as_ref()
                .map(|trigger| trigger.timed_out)
                .unwrap_or_default(),
            duplicate_requests: self.duplicate_snapshot_trigger_requests,
        }
    }

    /// Whether the leader's retained log is long enough that a snapshot is due.
    ///
    /// This is the decision `snapshot_threshold_entries` was declared for and
    /// never used in: the knob was defaulted, validated and read nowhere, so
    /// a snapshot started only when a host asked for one.
    ///
    /// Reported rather than taken. The cluster has no thread to take it on,
    /// and a host that wants a different policy -- a different threshold, a
    /// quiet period, a time of day -- needs the numbers rather than the
    /// verdict. The node runtime consults this on its heartbeat tick and calls
    /// [`RaftCluster::trigger_snapshot`] when it says due, which is the
    /// default policy and not the only one.
    ///
    /// **Not due while a trigger is in flight**, because
    /// `trigger_snapshot` is idempotent while one is: a tick that fired every
    /// time would count duplicate requests rather than start anything.
    /// [`RaftCluster::snapshot_due`]'s verdict, without building the report.
    ///
    /// **This exists because the report allocates and a tick must not.** Its
    /// `reason` is a `String`, so calling it on every heartbeat cost one
    /// allocation per tick per group -- 81,920 a second at 8,192 groups on a
    /// 100ms interval, to decide that a log below its threshold is still below
    /// its threshold. `tests/tick_window.rs` caught it at 1.000 allocations a
    /// tick against a ceiling of 0.05.
    ///
    /// The report is for a host that wants the numbers; this is for the loop
    /// that wants the answer. `snapshot_due` is defined in terms of it so the
    /// two cannot disagree, and a test asserts they agree in every state the
    /// others build.
    pub fn snapshot_is_due(&self) -> bool {
        if !self.config.can_trigger_snapshot || self.snapshot_trigger.is_some() {
            return false;
        }
        let Some(leader) = self
            .leader_id
            .and_then(|leader_id| self.nodes.get(&leader_id))
        else {
            return false;
        };
        self.config
            .snapshot_entry_threshold()
            .is_some_and(|threshold| leader.log.len() as u64 >= threshold)
            || self
                .config
                .snapshot_applied_byte_threshold()
                .is_some_and(|threshold| leader.retained_applied_log_bytes() >= threshold)
    }

    /// How many log entries the leader is holding, or zero without a leader.
    fn retained_leader_entries(&self) -> u64 {
        self.leader_id
            .and_then(|leader_id| self.nodes.get(&leader_id))
            .map(|leader| leader.log.len() as u64)
            .unwrap_or(0)
    }

    pub fn snapshot_due(&self) -> SnapshotDueReport {
        let can_trigger = self.config.can_trigger_snapshot;
        let trigger_in_flight = self.snapshot_trigger.is_some();
        let threshold_entries = self.config.snapshot_entry_threshold().unwrap_or(u64::MAX);
        let retained_entries = self.retained_leader_entries();
        let entries_exceeded = retained_entries >= threshold_entries;
        let threshold_bytes = self
            .config
            .snapshot_applied_byte_threshold()
            .unwrap_or(u64::MAX);
        let retained_applied_bytes = self
            .leader_id
            .and_then(|leader_id| self.nodes.get(&leader_id))
            .map(|leader| leader.retained_applied_log_bytes())
            .unwrap_or(0);
        let bytes_exceeded = threshold_bytes != u64::MAX && retained_applied_bytes >= threshold_bytes;
        let due = self.snapshot_is_due();
        let reason = if !can_trigger {
            "snapshot_trigger_disabled"
        } else if self.leader_id.is_none() {
            "no_leader"
        } else if trigger_in_flight {
            "snapshot_trigger_in_flight"
        } else if entries_exceeded {
            "retained_entries_reached_threshold"
        } else if bytes_exceeded {
            "retained_applied_bytes_reached_threshold"
        } else if self.config.snapshot_entry_threshold().is_some() {
            "retained_entries_below_threshold"
        } else {
            "retained_applied_bytes_below_threshold"
        };
        SnapshotDueReport {
            leader_id: self.leader_id,
            retained_entries,
            threshold_entries,
            entries_exceeded,
            retained_applied_bytes,
            threshold_bytes,
            bytes_exceeded,
            trigger_in_flight,
            can_trigger,
            due,
            reason: reason.to_string(),
        }
    }

    pub fn tick_snapshot_trigger(&mut self) -> bool {
        let Some(trigger) = self.snapshot_trigger.as_mut() else {
            return false;
        };
        trigger.elapsed_ticks = trigger.elapsed_ticks.saturating_add(1);
        if !trigger.timed_out && trigger.elapsed_ticks >= trigger.timeout_ticks {
            trigger.timed_out = true;
            true
        } else {
            false
        }
    }

    pub fn trigger_snapshot(&mut self) -> Result<SnapshotMetadata, RaftError> {
        self.require_running("trigger a snapshot")?;
        if let Some(trigger) = &self.snapshot_trigger {
            self.duplicate_snapshot_trigger_requests += 1;
            return Ok(trigger.meta.clone());
        }
        let meta = SnapshotMetadata {
            snapshot_id: format!("{}-{}", self.group_id, self.commit_index),
            last_log_id: LogId {
                term: self.current_term,
                index: self.commit_index,
            },
            membership: self.node_ids(),
            members: self.snapshot_members(),
            payload_bytes: 0,
        };
        self.snapshot_trigger = Some(Box::new(SnapshotTriggerState {
            meta: meta.clone(),
            elapsed_ticks: 0,
            timeout_ticks: self.resolve_snapshot_trigger_timeout_ticks(),
            timed_out: false,
        }));
        Ok(meta)
    }

    pub fn complete_snapshot_trigger(&mut self, snapshot_id: &str) -> Result<(), RaftError> {
        let trigger = self.snapshot_trigger.as_ref().ok_or_else(|| {
            RaftError::InvalidRequest("no snapshot trigger is in progress".to_string())
        })?;
        if trigger.meta.snapshot_id != snapshot_id {
            return Err(RaftError::InvalidRequest(format!(
                "snapshot trigger mismatch: expected {}, got {snapshot_id}",
                trigger.meta.snapshot_id
            )));
        }
        self.snapshot_trigger = None;
        Ok(())
    }

    pub fn handle_snapshot_ready(
        &mut self,
        snapshot_id: &str,
        success: bool,
    ) -> Result<(), RaftError> {
        let Some(trigger) = self.snapshot_trigger.as_ref() else {
            return Ok(());
        };
        if trigger.meta.snapshot_id != snapshot_id {
            return Ok(());
        }
        let trigger = self
            .snapshot_trigger
            .take()
            .expect("the matching snapshot trigger was just observed");
        if success {
            self.publish_ready_snapshot_to_waiting_peers(trigger)?;
        }
        Ok(())
    }

    fn publish_ready_snapshot_to_waiting_peers(
        &mut self,
        trigger: Box<SnapshotTriggerState>,
    ) -> Result<(), RaftError> {
        let Some(leader_id) = self.leader_id else {
            return Ok(());
        };
        let snapshot_index = trigger.meta.last_log_id.index;
        let mut trigger = Some(trigger);
        if let Some(leader) = self.nodes.get_mut(&leader_id) {
            let current_snapshot_index = leader
                .installed_snapshot
                .as_ref()
                .map(|snapshot| snapshot.last_log_id.index)
                .unwrap_or_default();
            if snapshot_index >= current_snapshot_index {
                let mut installed = trigger
                    .take()
                    .expect("the completed trigger remains available");
                installed.elapsed_ticks = 0;
                installed.timeout_ticks = 0;
                installed.timed_out = false;
                leader.installed_snapshot = Some(installed);
            }
        }
        let snapshot_id = trigger
            .as_ref()
            .map(|trigger| &trigger.meta)
            .or_else(|| {
                self.nodes
                    .get(&leader_id)
                    .and_then(|leader| {
                        leader
                            .installed_snapshot
                            .as_ref()
                            .map(|snapshot| &snapshot.meta)
                    })
            })
            .expect("snapshot metadata remains owned by the cluster")
            .snapshot_id
            .as_str();
        let transfer_count = self
            .peer_pipelines
            .iter()
            .filter(|(peer_id, pipeline)| {
                **peer_id != leader_id
                    && pipeline.can_begin_snapshot_send_for(snapshot_index)
            })
            .count();
        if transfer_count == 0 {
            return Ok(());
        }
        let snapshot_id = Arc::<str>::from(snapshot_id);
        let transfer_batch = ReplicationPipeline::snapshot_send_batch(
            Arc::clone(&snapshot_id),
            self.peer_pipelines.iter().filter_map(|(peer_id, pipeline)| {
                (*peer_id != leader_id
                    && pipeline.can_begin_snapshot_send_for(snapshot_index))
                    .then_some(*peer_id)
            }),
            transfer_count,
            snapshot_index,
            1,
        );
        for (peer_id, pipeline) in self.peer_pipelines.iter_mut() {
            let peer_id = *peer_id;
            if peer_id == leader_id {
                continue;
            }
            if pipeline.can_begin_snapshot_send_for(snapshot_index) {
                pipeline.begin_snapshot_send_batch(Arc::clone(&transfer_batch))?;
            }
        }
        Ok(())
    }

    pub fn peer_pipeline_status(
        &self,
        peer_id: NodeId,
    ) -> Result<PeerProgress, RaftError> {
        self.peer_pipelines
            .get(&peer_id)
            .map(|pipeline| pipeline.status())
            .ok_or(RaftError::NodeNotFound(peer_id))
    }

    pub fn peer_pipeline_statuses(&self) -> Vec<PeerProgress> {
        self.peer_pipelines
            .iter()
            .filter(|(peer_id, _)| Some(**peer_id) != self.leader_id)
            .map(|(_, pipeline)| pipeline.status())
            .collect()
    }

    pub fn receive_out_of_order_append_for(
        &mut self,
        peer_id: NodeId,
        entry: LogEntry,
    ) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .receive_out_of_order(&entry)
    }

    pub fn expire_peer_reorder_queue(&mut self, peer_id: NodeId) -> Result<u64, RaftError> {
        Ok(self
            .peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .expire_reorder_queue())
    }

    pub fn record_network_error_for(&mut self, peer_id: NodeId) -> Result<(), RaftError> {
        let should_probe = self
            .peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .record_network_error();
        if should_probe
            && self
                .nodes
                .get(&peer_id)
                .map(|node| node.healthy)
                .unwrap_or(false)
        {
            let _ = self.catch_up_peer_with_reason(peer_id, "network_error_probe")?;
        }
        Ok(())
    }

    pub fn record_replication_task_result_for(
        &mut self,
        peer_id: NodeId,
        success: bool,
    ) -> Result<bool, RaftError> {
        self.nodes
            .get(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?;
        if success {
            return Ok(false);
        }
        if self.snapshot_trigger.is_some() {
            return Ok(false);
        }
        let leader_id = self.leader_id.ok_or(RaftError::NoLeader)?;
        let leader_snapshot = self
            .nodes
            .get(&leader_id)
            .and_then(|leader| {
                leader
                    .installed_snapshot
                    .as_ref()
                    .map(|snapshot| snapshot.meta.clone())
            });
        let required_snapshot_index = self
            .peer_pipelines
            .get(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .status()
            .required_snapshot_index;
        if let Some(snapshot) = leader_snapshot {
            let snapshot_index = snapshot.last_log_id.index;
            if snapshot_index >= required_snapshot_index {
                let pipeline = self
                    .peer_pipelines
                    .get_mut(&peer_id)
                    .ok_or(RaftError::NodeNotFound(peer_id))?;
                pipeline.begin_snapshot_send(snapshot.snapshot_id, snapshot_index, 1)?;
                return Ok(true);
            }
        }
        let _ = self.trigger_snapshot()?;
        Ok(false)
    }

    pub fn begin_snapshot_send_to(
        &mut self,
        peer_id: NodeId,
        snapshot_id: impl Into<String>,
        snapshot_index: LogIndex,
        total_chunks: u64,
    ) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .begin_snapshot_send(snapshot_id, snapshot_index, total_chunks)
    }

    pub fn record_snapshot_chunk_sent_to(
        &mut self,
        peer_id: NodeId,
        bytes: u64,
    ) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .record_snapshot_chunk_sent(bytes)
    }

    pub fn acknowledge_snapshot_chunk_to(
        &mut self,
        peer_id: NodeId,
    ) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .acknowledge_snapshot_chunk()
    }

    pub fn handle_snapshot_finish_from(
        &mut self,
        peer_id: NodeId,
        accepted: bool,
        committed_index: LogIndex,
    ) -> Result<(), RaftError> {
        let pipeline = self
            .peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?;
        let status = pipeline.status();
        if !status.snapshot_sending && !status.snapshot_installing {
            return Ok(());
        }
        pipeline.handle_snapshot_finish(accepted, committed_index)?;
        if accepted {
            if self
                .nodes
                .get(&peer_id)
                .map(|node| node.healthy)
                .unwrap_or(false)
            {
                let _ = self.catch_up_peer_with_reason(peer_id, "snapshot_finish_tail")?;
            }
        } else if self.leader_id.is_some() && !self.snapshot_trigger_status().in_progress {
            let _ = self.trigger_snapshot()?;
        }
        Ok(())
    }

    pub fn update_snapshot_progress_from(
        &mut self,
        peer_id: NodeId,
        remote_receiving: bool,
        elapsed_since_last_receiving_ms: u64,
        send_timeout_ms: u64,
    ) -> Result<bool, RaftError> {
        Ok(self
            .peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .update_snapshot_progress(
                remote_receiving,
                elapsed_since_last_receiving_ms,
                send_timeout_ms,
            ))
    }

    pub fn retry_snapshot_chunk_to(&mut self, peer_id: NodeId) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .retry_snapshot_chunk()
    }

    pub fn begin_snapshot_install_from(
        &mut self,
        peer_id: NodeId,
        snapshot_id: impl Into<String>,
        snapshot_index: LogIndex,
        total_chunks: u64,
    ) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .begin_snapshot_install(snapshot_id, snapshot_index, total_chunks)
    }

    pub fn receive_snapshot_chunk_from(
        &mut self,
        peer_id: NodeId,
        bytes: u64,
        done: bool,
    ) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .receive_snapshot_chunk(bytes, done)
    }

    pub fn cancel_snapshot_send_to(&mut self, peer_id: NodeId) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .cancel_snapshot_send_for_new_snapshot();
        Ok(())
    }

    pub fn rollback_snapshot_install_from(
        &mut self,
        peer_id: NodeId,
    ) -> Result<(), RaftError> {
        self.peer_pipelines
            .get_mut(&peer_id)
            .ok_or(RaftError::NodeNotFound(peer_id))?
            .rollback_snapshot_install();
        Ok(())
    }

    pub fn node_ids(&self) -> Vec<NodeId> {
        self.nodes.keys().copied().collect()
    }

    fn snapshot_members(&self) -> Vec<Peer> {
        self.nodes
            .iter()
            .map(|(node_id, node)| Peer {
                node_id: *node_id,
                raft_addr: String::new(),
                snapshot_addr: String::new(),
                role: node.replica_role,
                auto_promote: node.auto_promote,
            })
            .collect()
    }

    fn refresh_commit_index(&mut self) {
        let Some(commit_index) = self.commit_quorum_match_index() else {
            return;
        };
        let Some(leader_id) = self.leader_id else {
            return;
        };
        let Some(leader) = self.nodes.get(&leader_id) else {
            return;
        };
        if leader.log_term_at(commit_index) != Some(self.current_term) {
            return;
        }
        self.commit_index = self.commit_index.max(commit_index);
        for node in self.nodes.values_mut() {
            if node.healthy {
                node.advance_commit(self.commit_index);
            }
        }
        self.refresh_cluster_indexes();
    }

    /// The highest index held by a commit quorum, without heap scratch.
    ///
    /// Raft groups are normally small, so the common path selects the order
    /// statistic in a fixed stack array. Larger memberships use repeated
    /// counting: more comparisons, but still bounded storage and no hidden
    /// per-refresh allocation.
    fn commit_quorum_match_index(&self) -> Option<LogIndex> {
        let quorum_size = self.commit_quorum_size();
        let mut candidates = [0; INLINE_QUORUM_CANDIDATES];
        let mut candidate_count = 0;
        for node in self
            .nodes
            .values()
            .filter(|node| self.counts_toward_commit_quorum(node))
        {
            if candidate_count == candidates.len() {
                return self.commit_quorum_match_index_by_counting(quorum_size);
            }
            candidates[candidate_count] = node.match_index();
            candidate_count += 1;
        }
        if candidate_count < quorum_size {
            return None;
        }
        let quorum_index = candidate_count - quorum_size;
        let (_, match_index, _) = candidates[..candidate_count].select_nth_unstable(quorum_index);
        Some(*match_index)
    }

    fn commit_quorum_match_index_by_counting(&self, quorum_size: usize) -> Option<LogIndex> {
        let mut eligible = 0usize;
        let mut best = None;
        for node in self
            .nodes
            .values()
            .filter(|node| self.counts_toward_commit_quorum(node))
        {
            eligible += 1;
            let candidate = node.match_index();
            if best.is_some_and(|current| current >= candidate) {
                continue;
            }
            let votes = self
                .nodes
                .values()
                .filter(|other| {
                    self.counts_toward_commit_quorum(other)
                        && other.match_index() >= candidate
                })
                .count();
            if votes >= quorum_size {
                best = Some(candidate);
            }
        }
        if eligible < quorum_size {
            None
        } else {
            best
        }
    }

    fn counts_toward_commit_quorum(&self, node: &Node) -> bool {
        node.replica_role.participates_in_quorum()
            && !(self.ignore_witness && node.replica_role == ReplicaRole::Witness)
            && (node.replica_role != ReplicaRole::Witness
                || self.count_witness_in_commit_quorum)
    }

    fn refresh_cluster_indexes(&mut self) {
        self.commit_index = self
            .nodes
            .values()
            .map(|node| node.commit_index)
            .max()
            .unwrap_or_default();
        self.applied_index = self
            .nodes
            .values()
            .filter(|node| node.replica_role.can_serve_data())
            .map(|node| node.safety_applied_index)
            .min()
            .unwrap_or_default();
        self.last_log_index = self
            .nodes
            .values()
            .map(|node| node.match_index())
            .max()
            .unwrap_or_default();
    }

    fn commit_quorum_size(&self) -> usize {
        let voters = self
            .nodes
            .values()
            .filter(|node| {
                node.replica_role == ReplicaRole::Voter
                    || (!self.ignore_witness
                        && self.count_witness_in_commit_quorum
                        && node.replica_role == ReplicaRole::Witness)
            })
            .count();
        voters / 2 + 1
    }

    fn has_live_quorum(&self) -> bool {
        // Counted in the pass that was already here, rather than building a
        // `Membership` afterwards to ask how large a quorum is. It is on the tick
        // path -- `step_down_leader_if_lost_quorum` calls it -- and measured at one
        // allocation a call, which is one a tick for every group whose lease is not
        // currently valid.
        //
        // The third of these. `refresh_witness_commit_quorum_policy` and
        // `leader_lease_quorum_reached` were the same shape: a count that already
        // walks the nodes, followed by a `Membership` built from the same nodes to
        // get a number derivable from the walk.
        let mut live = 0usize;
        let mut voters = 0usize;
        let mut witnesses = 0usize;
        for node in self.nodes.values() {
            match node.replica_role {
                ReplicaRole::Voter => voters += 1,
                ReplicaRole::Witness => witnesses += 1,
                _ => {}
            }
            if node.healthy
                && node.replica_role.participates_in_quorum()
                && !(self.ignore_witness && node.replica_role == ReplicaRole::Witness)
            {
                live += 1;
            }
        }
        live >= matrixraft_quorum_size(voters, witnesses, self.ignore_witness)
    }

    fn reset_replication_pipelines_for_leader(&mut self, leader_id: NodeId) {
        let next_index = self.last_log_index.saturating_add(1);
        let limits = self.pipeline_limit_handle();
        let mut after = std::ops::Bound::Unbounded;
        loop {
            let mut node_ids = [0; NODE_ID_CHUNK];
            let mut node_count = 0;
            for (&node_id, _) in self.nodes.range((after, std::ops::Bound::Unbounded)) {
                node_ids[node_count] = node_id;
                node_count += 1;
                if node_count == node_ids.len() {
                    break;
                }
            }
            if node_count == 0 {
                break;
            }
            after = std::ops::Bound::Excluded(node_ids[node_count - 1]);
            for &node_id in &node_ids[..node_count] {
                let pipeline = self.peer_pipelines.get_or_insert_with(node_id, || {
                    Box::new(ReplicationPipeline::new_with_limit_handle(
                        node_id,
                        next_index,
                        limits.clone(),
                    ))
                });
                let is_leader = node_id == leader_id;
                pipeline.reset_for_leader_transition(
                    if is_leader { self.last_log_index } else { 0 },
                    next_index,
                    if is_leader {
                        ProgressState::Replicate
                    } else {
                        ProgressState::Probe
                    },
                );
            }
        }
    }

    fn pipeline_limit_handle(&self) -> Option<Arc<PipelineLimits>> {
        let configured_limits = self.config.pipeline_limits();
        self.peer_pipelines.values().next().map_or_else(
            || ReplicationPipeline::limit_handle(configured_limits),
            |pipeline| pipeline.cloned_limit_handle_for(configured_limits),
        )
    }

    fn refresh_replication_pipelines(&mut self) {
        let limits = self.pipeline_limit_handle();
        for (node_id, node) in self.nodes.iter() {
            self.peer_pipelines.get_or_insert_with(*node_id, || {
                Box::new(ReplicationPipeline::new_with_limit_handle(
                    *node_id,
                    node.match_index().saturating_add(1),
                    limits.clone(),
                ))
            });
        }
        if let Some(leader_id) = self.leader_id {
            if let Some(pipeline) = self.peer_pipelines.get_mut(&leader_id) {
                let response = AppendEntriesResponse {
                    term: self.current_term,
                    success: true,
                    match_index: self.last_log_index,
                    rejection_hint: None,
                    rejected_index: None,
                    require_snapshot: None,
                    snapshot_state: SnapshotState::None,
                    lease_confirmation_epoch: 0,
                    lease_duration_ms: 0,
                };
                let _ = pipeline.handle_append_response(&response);
            }
        }
    }
}

impl Consensus for RaftCluster {
    fn start(&mut self) -> Result<(), RaftError> {
        RaftCluster::start(self)
    }

    fn stop(&mut self) -> Result<(), RaftError> {
        RaftCluster::stop(self)
    }

    fn status(&self) -> Result<StatusSnapshot, RaftError> {
        let node_id = self.leader_id.ok_or(RaftError::NoLeader)?;
        RaftCluster::status(self, node_id)
    }

    fn is_busy(&self) -> Result<bool, RaftError> {
        Ok(RaftCluster::is_busy(self))
    }

    fn step(&mut self, message: Message) -> Result<StepResult, RaftError> {
        RaftCluster::step(self, message)
    }

    fn step_batch(
        &mut self,
        messages: Vec<Message>,
    ) -> Result<Vec<StepResult>, RaftError> {
        RaftCluster::step_batch(self, messages)
    }

    fn propose(
        &mut self,
        payload: Payload,
        options: ProposeOptions,
    ) -> Result<LogId, RaftError> {
        RaftCluster::propose_with_options(self, payload, options)
    }

    fn read_index(
        &self,
        min_commit_index: LogIndex,
    ) -> Result<ReadIndexResponse, RaftError> {
        let requester_id = self.leader_id.ok_or(RaftError::NoLeader)?;
        RaftCluster::read_index(
            self,
            ReadIndexRequest {
                group_id: self.group_id,
                requester_id,
                min_commit_index,
                allow_lease_read: false,
            },
        )
    }

    fn add_peer(&mut self, peer: Peer) -> Result<(), RaftError> {
        RaftCluster::add_peer(self, peer)
    }

    fn add_learner(&mut self, peer: Peer) -> Result<(), RaftError> {
        RaftCluster::add_learner(self, peer)
    }

    fn promote_peer(&mut self, node_id: NodeId) -> Result<(), RaftError> {
        RaftCluster::promote_peer(self, node_id)
    }

    fn add_witness(&mut self, peer: Peer) -> Result<(), RaftError> {
        RaftCluster::add_witness(self, peer)
    }

    fn remove_peer(&mut self, node_id: NodeId) -> Result<(), RaftError> {
        RaftCluster::remove_peer(self, node_id)
    }

    fn transfer_leader(&mut self, target: NodeId) -> Result<(), RaftError> {
        RaftCluster::transfer_leader(self, target)
    }

    fn resign_leader(&mut self, reason: &str) -> Result<bool, RaftError> {
        RaftCluster::resign_leader(self, reason)
    }

    fn campaign(&mut self, forced: bool) -> Result<(), RaftError> {
        let candidate_id = self.leader_id.unwrap_or_else(|| {
            self.nodes
                .iter()
                .find(|(_, node)| node.replica_role.can_be_leader())
                .map(|(node_id, _)| *node_id)
                .unwrap_or_default()
        });
        RaftCluster::campaign(self, candidate_id, forced)
    }

    fn release_memory(&mut self) -> Result<bool, RaftError> {
        RaftCluster::release_memory(self)
    }

    fn trigger_snapshot(&mut self) -> Result<SnapshotMetadata, RaftError> {
        RaftCluster::trigger_snapshot(self)
    }

    fn complete_snapshot_trigger(&mut self, snapshot_id: &str) -> Result<(), RaftError> {
        RaftCluster::complete_snapshot_trigger(self, snapshot_id)
    }
}

#[cfg(test)]
mod node_snapshot_storage_tests {
    use super::*;

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn node_identity_uses_the_directory_slot() {
        assert_eq!(std::mem::size_of::<Node>(), 144);

        let cluster = RaftCluster::new(
            5,
            Config::default(),
            vec![Peer {
                node_id: 7,
                raft_addr: String::new(),
                snapshot_addr: String::new(),
                role: ReplicaRole::Voter,
                auto_promote: false,
            }],
        )
        .expect("cluster");
        let mut encoded = serde_json::to_value(&cluster).expect("serialize cluster");
        assert_eq!(encoded["nodes"]["7"]["id"], serde_json::json!(7));

        let decoded: RaftCluster =
            serde_json::from_value(encoded.clone()).expect("deserialize cluster");
        assert_eq!(decoded, cluster);

        encoded["nodes"]["7"]["id"] = serde_json::json!(8);
        let error = serde_json::from_value::<RaftCluster>(encoded)
            .expect_err("mismatched node identity must be rejected");
        assert!(error
            .to_string()
            .contains("node id 8 does not match directory key 7"));
    }

    #[test]
    fn retained_applied_bytes_exclude_the_unapplied_tail() {
        let mut node = Node::new(ReplicaRole::Voter, false);
        node.append_entry(Arc::new(LogEntry {
            log_id: LogId { term: 1, index: 1 },
            payload: vec![1; 3],
            is_command: false,
        }));
        node.append_entry(Arc::new(LogEntry {
            log_id: LogId { term: 1, index: 2 },
            payload: vec![2; 5],
            is_command: false,
        }));

        node.advance_commit(1);
        assert_eq!(node.retained_log_bytes(), 8);
        assert_eq!(node.retained_applied_log_bytes(), 3);

        node.advance_commit(2);
        assert_eq!(node.retained_applied_log_bytes(), 8);
        node.discard_log_through(1);
        assert_eq!(node.retained_applied_log_bytes(), 5);
    }

    #[test]
    fn rejected_apply_index_keeps_its_wire_shape() {
        let mut node = Node::new(ReplicaRole::Voter, false);
        node.rejected_apply_index = std::num::NonZeroU64::new(9);

        let mut encoded = serde_json::to_value(&node).expect("serialize node");
        assert_eq!(encoded["rejected_apply_index"], serde_json::json!(9));

        let decoded: Node = serde_json::from_value(encoded.clone()).expect("deserialize node");
        assert_eq!(decoded.rejected_apply_index(), Some(9));

        encoded["rejected_apply_index"] = serde_json::json!(0);
        assert!(serde_json::from_value::<Node>(encoded).is_err());
    }

    #[test]
    fn snapshot_metadata_stays_absent_until_install_and_keeps_its_wire_shape() {
        let mut node = Node::new(ReplicaRole::Voter, false);
        assert!(node.installed_snapshot.is_none());

        let metadata = SnapshotMetadata {
            snapshot_id: "snapshot-7".to_string(),
            last_log_id: LogId { term: 3, index: 7 },
            membership: vec![1, 2, 3],
            members: Vec::new(),
            payload_bytes: 4_096,
        };
        node.installed_snapshot = Some(stored_snapshot_metadata(metadata.clone()));

        let encoded = serde_json::to_value(&node).expect("serialize node");
        assert_eq!(
            encoded.get("installed_snapshot"),
            Some(&serde_json::to_value(&metadata).expect("serialize metadata"))
        );

        let decoded: Node = serde_json::from_value(encoded).expect("deserialize node");
        assert_eq!(
            decoded
                .installed_snapshot
                .as_ref()
                .map(|snapshot| &snapshot.meta),
            Some(&metadata)
        );
    }
}

#[cfg(test)]
mod compact_map_tests {
    use super::*;

    #[test]
    fn compact_map_keeps_ordered_map_behavior_and_wire_shape() {
        let mut map = CompactMap::from_sorted_iter([(1_u64, 10_u64)]);
        assert_eq!(map.insert(3, 30), None);
        assert_eq!(map.insert(2, 20), None);
        assert_eq!(map.insert(2, 21), Some(20));
        assert_eq!(map.get(&2), Some(&21));
        assert_eq!(*map.get_or_insert_with(3, || 99), 30);
        *map.get_or_insert_with(4, || 40) = 41;
        assert_eq!(map.len(), 4);
        assert!(map.contains_key(&4));
        assert_eq!(map[&3], 30);
        assert_eq!(map.keys().copied().collect::<Vec<_>>(), vec![1, 2, 3, 4]);
        assert_eq!(
            map.values().copied().collect::<Vec<_>>(),
            vec![10, 21, 30, 41]
        );

        *map.get_mut(&3).expect("third entry") = 31;
        let ranged: Vec<_> = map
            .range((
                std::ops::Bound::Excluded(1),
                std::ops::Bound::Included(3),
            ))
            .map(|(key, value)| (*key, *value))
            .collect();
        assert_eq!(ranged, vec![(2, 21), (3, 31)]);

        let encoded = serde_json::to_string(&map).expect("serialize compact map");
        assert_eq!(encoded, r#"{"1":10,"2":21,"3":31,"4":41}"#);
        let decoded: CompactMap<u64, u64> =
            serde_json::from_str(&encoded).expect("deserialize compact map");
        assert_eq!(decoded, map);
        assert_eq!(
            decoded.iter().map(|(key, _)| *key).collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );

        assert_eq!(map.remove(&2), Some(21));
        assert_eq!(
            map.iter().map(|(key, _)| *key).collect::<Vec<_>>(),
            vec![1, 3, 4]
        );
    }
}

#[cfg(test)]
mod shared_pipeline_limit_tests {
    use super::*;

    fn peer(node_id: NodeId) -> Peer {
        Peer {
            node_id,
            raft_addr: String::new(),
            snapshot_addr: String::new(),
            role: ReplicaRole::Voter,
            auto_promote: false,
        }
    }

    fn custom_config() -> Config {
        Config::default().with_pipeline_limits(PipelineLimits {
            max_inflights_replicate: 7,
            ..PipelineLimits::default()
        })
    }

    fn share(cluster: &RaftCluster, left: NodeId, right: NodeId) -> bool {
        cluster.peer_pipelines[&left]
            .shares_limit_allocation_with(&cluster.peer_pipelines[&right])
    }

    #[test]
    fn custom_limits_share_one_allocation_across_every_peer_creation_path() {
        let mut cluster = RaftCluster::new(
            31,
            custom_config(),
            vec![peer(1), peer(2), peer(3)],
        )
        .expect("cluster");
        assert!(share(&cluster, 1, 2));
        assert!(share(&cluster, 1, 3));

        cluster.start().expect("start");
        cluster.add_peer(peer(4)).expect("add peer");
        assert!(share(&cluster, 1, 4));

        cluster.peer_pipelines.remove(&2);
        cluster.refresh_replication_pipelines();
        assert!(share(&cluster, 1, 2));

        cluster.peer_pipelines.remove(&3);
        cluster.reset_replication_pipelines_for_leader(1);
        assert!(share(&cluster, 1, 3));
    }
}

#[cfg(test)]
mod lease_quorum_rewrite_tests {
    use super::*;

    /// The quorum check exactly as it was before it stopped allocating, kept here
    /// to compare against rather than trusting a reading of the rewrite.
    ///
    /// It collects the acknowledgements and builds a `Membership` to look them up
    /// in, which is what the rewrite removed; what it decides must not have
    /// changed.
    fn as_it_was(cluster: &RaftCluster) -> bool {
        let Some(leader_id) = cluster.leader_id else {
            return false;
        };
        if !cluster
            .nodes
            .get(&leader_id)
            .map(|node| {
                node.healthy
                    && node.replica_role.can_be_leader()
                    && cluster.leader_lease_elapsed_ms < cluster.config.leader_lease_ms
            })
            .unwrap_or(false)
        {
            return false;
        }
        let mut acknowledgements = vec![leader_id];
        acknowledgements.extend(cluster.leader_lease_confirmations.iter().filter_map(
            |(node_id, confirmation)| {
                let node = cluster.nodes.get(node_id)?;
                (confirmation.epoch == cluster.leader_lease_epoch
                    && confirmation.role == node.replica_role
                    && confirmation.elapsed_ms < confirmation.duration_ms
                    && node.replica_role.participates_in_quorum()
                    && !(cluster.ignore_witness && node.replica_role == ReplicaRole::Witness))
                    .then_some(*node_id)
            },
        ));
        cluster
            .membership()
            .quorum_reached_with_witness_policy(acknowledgements, cluster.ignore_witness)
    }

    fn peer_with(node_id: NodeId, role: ReplicaRole) -> Peer {
        Peer {
            node_id,
            raft_addr: format!("127.0.0.1:{}", 60_000 + node_id),
            snapshot_addr: format!("127.0.0.1:{}", 61_000 + node_id),
            role,
            auto_promote: false,
        }
    }

    #[test]
    fn the_rewritten_quorum_check_agrees_with_the_one_it_replaced() {
        use ReplicaRole::{Learner, Voter, Witness};
        let shapes: Vec<Vec<ReplicaRole>> = vec![
            vec![Voter],
            vec![Voter, Voter, Voter],
            vec![Voter, Voter, Voter, Witness],
            vec![Voter, Witness, Witness],
            vec![Voter, Voter, Learner, Witness],
            vec![Voter, Voter, Voter, Witness, Witness],
            vec![Voter, Learner, Learner],
            // Two voters need two votes, so a witness is the difference between
            // reaching quorum and not. Without this shape, mutating the witness
            // policy in the rewrite changed no answer in any of the 720 states
            // the matrix held, and the mutant survived.
            vec![Voter, Voter, Witness],
        ];
        let mut compared = 0usize;
        let mut disagreements = Vec::new();
        for shape in &shapes {
            for health_mask in 0..(1u32 << shape.len()) {
                for ignore_witness in [false, true] {
                    for confirmations in 0..5u8 {
                        let peers: Vec<Peer> = shape
                            .iter()
                            .enumerate()
                            .map(|(index, role)| peer_with(index as NodeId + 1, *role))
                            .collect();
                        let mut cluster =
                            RaftCluster::new(11, Config::default(), peers).expect("cluster");
                        let _ = cluster.start();
                        cluster.ignore_witness = ignore_witness;
                        let ids: Vec<NodeId> = cluster.nodes.keys().copied().collect();
                        for (index, id) in ids.iter().enumerate() {
                            let role = cluster.nodes[id].replica_role;
                            if let Some(node) = cluster.nodes.get_mut(id) {
                                node.healthy = health_mask & (1 << index) != 0;
                            }
                            // Four confirmation shapes: none, all good, all stale
                            // by epoch, and every other one expired by elapsed.
                            let confirmation = match confirmations {
                                0 => None,
                                1 => Some(LeaderLeaseConfirmation {
                                    role,
                                    epoch: cluster.leader_lease_epoch,
                                    confirmation_epoch: cluster.leader_lease_epoch,
                                    duration_ms: 500,
                                    elapsed_ms: 1,
                                }),
                                2 => Some(LeaderLeaseConfirmation {
                                    role,
                                    epoch: cluster.leader_lease_epoch.wrapping_add(7),
                                    confirmation_epoch: cluster.leader_lease_epoch,
                                    duration_ms: 500,
                                    elapsed_ms: 1,
                                }),
                                3 => Some(LeaderLeaseConfirmation {
                                    role,
                                    epoch: cluster.leader_lease_epoch,
                                    confirmation_epoch: cluster.leader_lease_epoch,
                                    duration_ms: 500,
                                    elapsed_ms: if index % 2 == 0 { 1 } else { 500 },
                                }),
                                // Only the witnesses confirm. With the voters
                                // silent, a witness vote is the only one beyond
                                // the leader's, so whether it counts decides the
                                // answer -- which is what makes a mutation of the
                                // witness policy visible.
                                _ => (role == Witness).then_some(LeaderLeaseConfirmation {
                                    role,
                                    epoch: cluster.leader_lease_epoch,
                                    confirmation_epoch: cluster.leader_lease_epoch,
                                    duration_ms: 500,
                                    elapsed_ms: 1,
                                }),
                            };
                            match confirmation {
                                Some(confirmation) => {
                                    cluster
                                        .leader_lease_confirmations
                                        .insert(*id, confirmation);
                                }
                                None => {
                                    cluster.leader_lease_confirmations.remove(id);
                                }
                            }
                        }
                        let rewritten = cluster.leader_lease_quorum_reached();
                        let reference = as_it_was(&cluster);
                        compared += 1;
                        if rewritten != reference {
                            disagreements.push(format!(
                                "{shape:?} health={health_mask:#b} ignore_witness={ignore_witness} \
                                 confirmations={confirmations}: rewritten={rewritten} \
                                 reference={reference}"
                            ));
                        }
                    }
                }
            }
        }
        assert!(
            disagreements.is_empty(),
            "{} of {compared} states disagree, first few:\n  {}",
            disagreements.len(),
            disagreements
                .iter()
                .take(5)
                .cloned()
                .collect::<Vec<_>>()
                .join("\n  ")
        );
        // The control: a comparison that never ran would also report no
        // disagreements. Exact rather than a lower bound, because the number is
        // derived -- every health mask of every shape, under both witness
        // policies, with four confirmation shapes:
        //
        //   (2 + 8 + 16 + 8 + 16 + 32 + 8 + 8) * 2 * 5 = 980
        //
        // A shape added or removed changes it, which is the point: the count has
        // to be re-derived rather than drifting quietly. I first guessed 1,000
        // here and the control fired on its own arithmetic; the matrix then grew
        // from 720 to 980 because a mutation survived the smaller one.
        assert_eq!(
            compared, 980,
            "the state matrix is no longer the size its derivation says"
        );
    }

    #[test]
    fn the_states_compared_are_not_all_the_same_answer() {
        // If every state in the matrix above answered the same way, the agreement
        // would be worth nothing. This asserts the matrix reaches both answers.
        use ReplicaRole::{Voter, Witness};
        let peers = vec![
            peer_with(1, Voter),
            peer_with(2, Voter),
            peer_with(3, Voter),
            peer_with(4, Witness),
        ];
        let mut cluster = RaftCluster::new(12, Config::default(), peers).expect("cluster");
        let _ = cluster.start();

        // A healthy leader alone is not a quorum of three voters.
        for id in cluster.nodes.keys().copied().collect::<Vec<_>>() {
            if let Some(node) = cluster.nodes.get_mut(&id) {
                node.healthy = true;
            }
        }
        cluster.leader_lease_confirmations.clear();
        assert!(
            !cluster.leader_lease_quorum_reached(),
            "one acknowledgement out of three voters was counted as a quorum"
        );

        // With the other voters confirming, it is.
        let epoch = cluster.leader_lease_epoch;
        for id in [2, 3] {
            cluster.leader_lease_confirmations.insert(
                id,
                LeaderLeaseConfirmation {
                    role: ReplicaRole::Voter,
                    epoch,
                    confirmation_epoch: epoch,
                    duration_ms: 500,
                    elapsed_ms: 1,
                },
            );
        }
        assert!(
            cluster.leader_lease_quorum_reached(),
            "a leader and two confirming voters is a quorum of three and was refused"
        );
    }
}

#[cfg(test)]
mod live_quorum_tests {
    use super::*;

    fn peer_with(node_id: NodeId, role: ReplicaRole) -> Peer {
        Peer {
            node_id,
            raft_addr: format!("127.0.0.1:{}", 62_000 + node_id),
            snapshot_addr: format!("127.0.0.1:{}", 63_000 + node_id),
            role,
            auto_promote: false,
        }
    }

    /// A cluster with the given roles, every node healthy unless `healthy` says
    /// otherwise, and a leader if the first node is a voter.
    fn cluster_with(roles: &[ReplicaRole], healthy: &[bool], ignore_witness: bool) -> RaftCluster {
        let peers: Vec<Peer> = roles
            .iter()
            .enumerate()
            .map(|(index, role)| peer_with(index as NodeId + 1, *role))
            .collect();
        let mut cluster = RaftCluster::new(21, Config::default(), peers).expect("cluster");
        let _ = cluster.start();
        cluster.ignore_witness = ignore_witness;
        let ids: Vec<NodeId> = cluster.nodes.keys().copied().collect();
        for (index, id) in ids.iter().enumerate() {
            if let Some(node) = cluster.nodes.get_mut(id) {
                node.healthy = healthy.get(index).copied().unwrap_or(true);
            }
        }
        cluster
    }

    #[test]
    fn a_live_quorum_counts_witnesses_exactly_when_the_policy_says_to() {
        use ReplicaRole::{Voter, Witness};

        // Two voters and two witnesses. Counting the witnesses, a quorum is three
        // of the four participants; ignoring them it is two of the two voters.
        //
        // The state that tells the policies apart for the *size* is two live
        // participants: three is needed when witnesses count, two when they do not.
        // That is the case nothing covered -- planting the wrong policy into
        // `has_live_quorum` left 180 tests green, and this is what fails now.
        let roles = [Voter, Voter, Witness, Witness];

        // One voter and one witness healthy: two live of a quorum of three.
        let two_live = cluster_with(&roles, &[true, false, true, false], false);
        assert!(
            !two_live.has_live_quorum(),
            "two live participants is not a quorum of three"
        );

        // A third one healthy makes it three, which is the quorum.
        let three_live = cluster_with(&roles, &[true, true, true, false], false);
        assert!(
            three_live.has_live_quorum(),
            "three live participants is a quorum of three"
        );

        // And the policy changes the answer on one single state, which is what
        // makes it a policy rather than a constant: one healthy voter and both
        // witnesses healthy is three live of three when witnesses count, and one
        // live of two when they do not.
        let health = [true, false, true, true];
        assert!(
            cluster_with(&roles, &health, false).has_live_quorum(),
            "counting witnesses, three live of a quorum of three is a quorum"
        );
        assert!(
            !cluster_with(&roles, &health, true).has_live_quorum(),
            "ignoring witnesses, one live voter is not a quorum of two"
        );
    }

    #[test]
    fn a_live_quorum_needs_the_nodes_to_be_healthy() {
        use ReplicaRole::Voter;
        let roles = [Voter, Voter, Voter];
        assert!(
            cluster_with(&roles, &[true, true, false], false).has_live_quorum(),
            "two healthy voters of three is a quorum"
        );
        assert!(
            !cluster_with(&roles, &[true, false, false], false).has_live_quorum(),
            "one healthy voter of three is not a quorum"
        );
    }
}

#[cfg(test)]
mod lagging_peer_catchup_tests {
    use super::*;

    fn peer(node_id: NodeId) -> Peer {
        Peer {
            node_id,
            raft_addr: String::new(),
            snapshot_addr: String::new(),
            role: ReplicaRole::Voter,
            auto_promote: false,
        }
    }

    #[test]
    fn automatic_catchup_visits_more_than_one_stack_chunk() {
        let peers = (1..=67).map(peer).collect();
        let mut cluster = RaftCluster::new(81, Config::default(), peers).expect("cluster");
        cluster.start().expect("start");

        for node_id in 2..=34 {
            cluster
                .set_node_healthy(node_id, false)
                .expect("pause follower");
        }
        cluster
            .propose(b"recover-many".to_vec())
            .expect("append with a live quorum");
        for node_id in 2..=34 {
            cluster
                .set_node_healthy(node_id, true)
                .expect("resume follower");
        }

        let mut errors = Vec::new();
        let recovered = cluster.catch_up_lagging_peers(|node_id, error| {
            errors.push((node_id, error.to_string()));
        });

        assert!(errors.is_empty(), "unexpected catch-up errors: {errors:?}");
        assert_eq!(recovered, 33);
        for node_id in 2..=34 {
            assert_eq!(
                cluster.nodes[&node_id].match_index(),
                cluster.last_log_index,
                "node {node_id} was skipped"
            );
        }
    }

    #[test]
    fn automatic_catchup_counts_only_completed_peers() {
        let config = Config::default().with_pipeline_limits(PipelineLimits {
            max_replicate_batch_entries: 3,
            ..PipelineLimits::default()
        });
        let mut cluster =
            RaftCluster::new(82, config, (1..=3).map(peer).collect()).expect("cluster");
        cluster.start().expect("start");
        cluster.set_node_healthy(2, false).expect("pause follower");
        for value in 0..8_u8 {
            cluster.propose(vec![value]).expect("propose");
        }
        cluster.set_node_healthy(2, true).expect("resume follower");

        assert_eq!(cluster.catch_up_lagging_peers(|_, _| {}), 0);
        assert_eq!(cluster.catch_up_lagging_peers(|_, _| {}), 0);
        assert_eq!(cluster.catch_up_lagging_peers(|_, _| {}), 1);
        assert_eq!(
            cluster.nodes[&2].match_index(),
            cluster.last_log_index,
            "the third bounded round completes the peer"
        );
    }
}
