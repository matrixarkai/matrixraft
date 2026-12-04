// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

// WAL persistence/runtime structs and segmented WAL helpers.
// Split from src/lib.rs to keep the crate facade small and focused.

const MAX_RETAINED_WAL_ENCODE_BYTES: usize = 1024 * 1024;
const ACTIVE_SEGMENT_HOT_WINDOW: Duration = Duration::from_secs(1);

std::thread_local! {
    static WAL_ENCODE_SCRATCH: std::cell::RefCell<Vec<u8>> = const {
        std::cell::RefCell::new(Vec::new())
    };
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApplySnapshotFence {
    pub applied_index: LogIndex,
    pub commit_index: LogIndex,
    pub installed_snapshot_index: LogIndex,
    pub first_retained_log_index: LogIndex,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct StorageApplyFence {
    pub group_id: GroupId,
    pub node_id: NodeId,
    pub committed_index: LogIndex,
    pub applied_index: LogIndex,
    pub durable_applied_index: LogIndex,
    pub storage_flushed_index: LogIndex,
    pub installed_snapshot_index: LogIndex,
    pub first_retained_log_index: LogIndex,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DurabilityParityReport {
    pub ready: bool,
    pub hard_state_persisted: bool,
    pub wal_record_valid: bool,
    pub segmented_wal_recovered: bool,
    pub corrupt_tail_truncated: bool,
    pub snapshot_install_valid: bool,
    pub snapshot_floor_preserved: bool,
    pub snapshot_tail_catchup_valid: bool,
    pub apply_snapshot_fence_valid: bool,
    pub storage_apply_fence_valid: bool,
    pub blockers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LocalRaftWal {
    pub max_records_per_segment: usize,
    segments: Vec<WalSegment>,
    next_segment_id: u64,
}

impl LocalRaftWal {
    /// The highest committed index any record has persisted.
    ///
    /// Read off the records rather than stored, so an existing WAL document
    /// loads unchanged and there is no second copy of the truth to drift.
    /// Records are appended in order, so the last one carrying a committed
    /// index carries the highest -- which is the invariant `append` enforces.
    ///
    /// The walk back over earlier segments is belt-and-braces: `append` reads
    /// this before it rolls the segment, so the last segment always holds the
    /// previous record and the loop never needs a second one. A plant that
    /// limits it to the active segment survives the suite for that reason, and
    /// is reported rather than given a contorted test.
    fn persisted_commit_index(&self) -> LogIndex {
        self.segments
            .iter()
            .rev()
            .flat_map(|segment| segment.records.iter().rev())
            .filter_map(|record| record.hard_state.committed.as_ref())
            .map(|committed| committed.index)
            .next()
            .unwrap_or_default()
    }
}

impl LocalRaftWal {
    pub fn new(max_records_per_segment: usize) -> Result<Self, RaftError> {
        if max_records_per_segment == 0 {
            return Err(RaftError::InvalidRequest(
                "max_records_per_segment must be greater than zero".to_string(),
            ));
        }
        Ok(Self {
            max_records_per_segment,
            segments: vec![WalSegment {
                segment_id: 0,
                first_index: 0,
                last_index: 0,
                records: Vec::new(),
                record_count: 0,
                sealed: false,
            }],
            next_segment_id: 1,
        })
    }

    pub fn append(&mut self, mut record: WalRecord) -> Result<String, RaftError> {
        // The persisted committed index only ever moves forward.
        //
        // Recovery reads the latest valid record, so a record carrying a lower
        // committed index than one already persisted un-commits entries that
        // were committed -- and it inverts the segment's own bounds, leaving
        // `first_index..=last_index` meaningless. Measured before this guard
        // existed: appending 10 and then 4 left the segment reading
        // `(first 10, last 4)` and recovery reading 4.
        //
        // Only the committed index is guarded. The record index that sets the
        // segment bounds falls back to the last ENTRY index when a record
        // carries no committed index, and that may legitimately move back: a
        // record whose entries end lower than the previous record's is a
        // truncation, and a truncated segment should say so.
        if let Some(committed) = record.hard_state.committed.as_ref() {
            let persisted = self.persisted_commit_index();
            if committed.index < persisted {
                return Err(RaftError::Storage(format!(
                    "wal record commits index {} below the persisted {persisted}",
                    committed.index
                )));
            }
        }
        record.checksum = matrixraft_wal_checksum(&record);
        if self
            .segments
            .last()
            .map(|segment| segment.records.len() >= self.max_records_per_segment)
            .unwrap_or(true)
        {
            if let Some(segment) = self.segments.last_mut() {
                segment.sealed = true;
            }
            self.segments.push(WalSegment {
                segment_id: self.next_segment_id,
                first_index: 0,
                last_index: 0,
                records: Vec::new(),
                record_count: 0,
                sealed: false,
            });
            self.next_segment_id += 1;
        }

        let checksum = record.checksum.clone();
        let record_index = record
            .hard_state
            .committed
            .as_ref()
            .map(|log_id| log_id.index)
            .or_else(|| record.entries.last().map(|entry| entry.log_id.index))
            .unwrap_or_default();
        let segment = self
            .segments
            .last_mut()
            .ok_or_else(|| RaftError::Storage("WAL has no active segment".to_string()))?;
        if segment.records.is_empty() {
            segment.first_index = record_index;
        }
        segment.last_index = record_index;
        segment.records.push(record);
        segment.record_count = segment.records.len() as u64;
        Ok(checksum)
    }

    pub fn segments(&self) -> &[WalSegment] {
        &self.segments
    }

    pub fn records(&self) -> Vec<WalRecord> {
        self.segments
            .iter()
            .flat_map(|segment| segment.records.iter().cloned())
            .collect()
    }

    pub fn retained_log_range(&self) -> LogRetainedRange {
        wal_retained_range(&self.segments)
    }

    pub fn segment_index(&self) -> Vec<WalSegmentIndex> {
        self.segments
            .iter()
            .map(|segment| WalSegmentIndex {
                segment_id: segment.segment_id,
                first_log_index: segment.first_index,
                last_log_index: segment.last_index,
                record_count: segment.record_count,
                sealed: segment.sealed,
                bytes: 0,
            })
            .collect()
    }

    pub fn recover(&mut self) -> Result<WalRecoveryReport, RaftError> {
        let mut records = self.records();
        let original_len = records.len();
        while matches!(records.last(), Some(record) if !matrixraft_wal_checksum_valid(record)) {
            records.pop();
        }
        let recovered = matrixraft_recover_latest_wal_record(&records).ok();
        let truncated_corrupt_tail = records.len() != original_len;
        if truncated_corrupt_tail {
            self.rebuild_from_records(records.clone())?;
        }
        Ok(WalRecoveryReport {
            recovered,
            truncated_corrupt_tail,
            surviving_records: records.len(),
            removed_records: original_len.saturating_sub(records.len()),
            segments_scanned: self.segments.len() as u64,
            checksum_format: Some(matrixraft_wal_checksum_format()),
            retained_range: Some(wal_retained_range(&self.segments)),
        })
    }

    pub fn corrupt_tail_for_test(&mut self) -> Result<(), RaftError> {
        let record = self
            .segments
            .last_mut()
            .and_then(|segment| segment.records.last_mut())
            .ok_or_else(|| RaftError::Storage("WAL has no tail record".to_string()))?;
        record.checksum = "corrupt-tail".to_string();
        Ok(())
    }

    fn rebuild_from_records(&mut self, records: Vec<WalRecord>) -> Result<(), RaftError> {
        let max_records_per_segment = self.max_records_per_segment;
        *self = LocalRaftWal::new(max_records_per_segment)?;
        for record in records {
            self.append(record)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PersistentRaftWalOptions {
    pub dir: PathBuf,
    pub max_records_per_segment: usize,
    pub max_segment_bytes: u64,
    pub min_keep_segments: usize,
    pub fsync_on_append: bool,
}

impl PersistentRaftWalOptions {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            // Ten thousand was right while a segment roll rewrote the whole
            // retained log: rolling was expensive, so rolling rarely was the
            // only sane choice, and halving this doubled the total cost.
            // Rolls are cheap now. Decoded records are read from the segment
            // file only when an inspection or compaction asks for them, so this
            // controls file granularity rather than resident record memory.
            max_records_per_segment: 1_000,
            max_segment_bytes: 64 * 1024 * 1024,
            min_keep_segments: 2,
            fsync_on_append: true,
        }
    }

    pub fn validate(&self) -> Result<(), RaftError> {
        if self.max_records_per_segment == 0 {
            return Err(RaftError::InvalidRequest(
                "max_records_per_segment must be greater than zero".to_string(),
            ));
        }
        if self.max_segment_bytes == 0 {
            return Err(RaftError::InvalidRequest(
                "max_segment_bytes must be greater than zero".to_string(),
            ));
        }
        if self.min_keep_segments == 0 {
            return Err(RaftError::InvalidRequest(
                "min_keep_segments must be greater than zero".to_string(),
            ));
        }
        Ok(())
    }
}

const DEFAULT_SLOW_FSYNC_THRESHOLD_MS: u64 = 10;

#[derive(Debug)]
struct WalActivityState {
    released_segment_count: u64,
    slow_fsync_threshold_ms: u64,
    slow_fsync_count: u64,
    consecutive_slow_fsync_count: u64,
    max_fsync_elapsed_ms: u64,
    compacted_after_slow_fsync_count: u64,
    inject_next_fsync_delay_ms: Option<u64>,
    fsync_count: u64,
}

impl Default for WalActivityState {
    fn default() -> Self {
        Self {
            released_segment_count: 0,
            slow_fsync_threshold_ms: DEFAULT_SLOW_FSYNC_THRESHOLD_MS,
            slow_fsync_count: 0,
            consecutive_slow_fsync_count: 0,
            max_fsync_elapsed_ms: 0,
            compacted_after_slow_fsync_count: 0,
            inject_next_fsync_delay_ms: None,
            fsync_count: 0,
        }
    }
}

#[cfg(target_pointer_width = "64")]
const _: () = assert!(std::mem::size_of::<WalActivityState>() <= 72);

#[derive(Debug)]
pub struct PersistentRaftWal {
    options: PersistentRaftWalOptions,
    segments: Vec<WalSegment>,
    /// The active segment, opened on the first operation that needs it.
    ///
    /// An idle group still holds its directory lock, which is the descriptor
    /// that protects its writer ownership. Keeping the segment open as well
    /// doubled the descriptor cost before the group had written anything.
    /// A second write inside [`ACTIVE_SEGMENT_HOT_WINDOW`] marks the segment as
    /// hot and keeps it open, so steady-state appends do not pay an open syscall
    /// per record. A lone write closes it again, and the runtime releases a hot
    /// handle after the window goes quiet.
    active_segment: Option<File>,
    /// The end of the most recent write operation.
    last_segment_use: Option<Instant>,
    /// The directory's writer lock, held for exactly as long as this handle.
    ///
    /// Never read. It exists so that closing it -- which happens when this
    /// struct drops -- releases the lock, which is what lets a caller reopen a
    /// directory it has finished with. `tests/persistent_wal.rs` depends on
    /// that, and so does every restart path.
    _directory_lock: File,
    next_segment_id: u64,
    truncated_corrupt_tail: bool,
    /// Reopening a segment cannot establish which bytes its previous writer synced.
    active_segment_needs_sync: bool,
    /// Counters and test controls do not cost every untouched group their full
    /// width. `None` represents the documented defaults and zero activity,
    /// trimming 64 bytes from each idle WAL while keeping the active shape
    /// behind one pointer.
    activity: Option<Box<WalActivityState>>,
    /// How long this writer believes the active segment is, or `None` when it
    /// has not written to this segment yet. A written frame is never empty, so
    /// the nonzero option niche keeps this state to one word.
    ///
    /// The append path already stats the file to decide whether to roll, so
    /// comparing that length against what the last append left costs nothing.
    /// What it buys is that a second writer on the same directory stops being
    /// SILENT: two `PersistentRaftWal`s on one `dir` each keep their own segment
    /// state and write the same filenames, so one overwrites the other's
    /// segment and recovery sees well-formed files with records missing.
    /// Measured before this: six appends through two handles recovered as three
    /// records, with `truncated_corrupt_tail = false`.
    ///
    /// This does **not** make a directory safe to share -- that wants a file
    /// lock, which needs a dependency this crate does not carry. It turns a
    /// silent loss into an error naming both lengths, which is the part that
    /// needs no dependency.
    expected_active_len: Option<std::num::NonZeroU64>,
    /// What the active segment's records already describe, as
    /// (first index, last index, term at the last index). `None` means the
    /// segment is empty, so the next record has to be stored whole.
    active_covered: Option<(LogIndex, LogIndex, Term)>,
}

/// The file inside a WAL directory that carries its writer lock.
///
/// A plain name rather than a dotfile, so that an operator listing the
/// directory sees it, and so that it sorts away from the `*.wal` segments the
/// recovery scan looks for.
pub const WAL_DIRECTORY_LOCK_FILE: &str = "LOCK";

/// Takes the directory's writer lock, or reports who already has it.
///
/// **Why a lock at all.** Two `PersistentRaftWal` handles on one directory each
/// keep their own segment state in memory and write the same filenames, so one
/// overwrites the other's segment. Every file is left individually well-formed,
/// so recovery has nothing to flag: measured before this existed, six appends
/// through two handles recovered as **three records with
/// `truncated_corrupt_tail: false`**. For a durability component, silent loss is
/// the worst shape a bug can take.
///
/// **Why this mechanism.** `File::try_lock` is an advisory whole-file lock --
/// `flock` on Unix -- and it has the three properties this needs:
///
/// * it does not block, so a second writer is told immediately rather than
///   waiting on a holder that may never let go;
/// * the kernel releases it when the holding process dies, so a crash leaves no
///   lock to clean up by hand. The `LOCK` file stays behind; the lock does not;
/// * it is held per open file description, so **two handles inside one process
///   conflict as well** -- which is the case that was actually measured, and the
///   one a POSIX record lock (`fcntl`) would miss, since those are per process.
///
/// It costs one `open` and one `flock` per WAL open and nothing at all per
/// append, which is the only hot path here.
fn lock_wal_directory(dir: &Path) -> Result<File, RaftError> {
    let path = dir.join(WAL_DIRECTORY_LOCK_FILE);
    // Not `truncate`: the file's contents are never read, and emptying it would
    // be a write to a directory this handle has not yet been granted.
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        // Through the shared helper, because this is now the FIRST file a WAL
        // open touches: descriptor exhaustion surfaces here rather than at the
        // segment, and the host needs the same explanation either way.
        .map_err(|err| {
            wal_file_error(
                &format!("failed to open WAL lock file {}", path.display()),
                &err,
            )
        })?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        // The two cases are kept apart because they call for different actions:
        // another writer is a deployment mistake, an I/O error is a sick disk.
        Err(TryLockError::WouldBlock) => Err(RaftError::Storage(format!(
            "WAL directory {} is already open for writing by another handle; its lock file {} is held",
            dir.display(),
            path.display()
        ))),
        Err(TryLockError::Error(err)) => Err(RaftError::Storage(format!(
            "failed to lock WAL directory {} through {}: {err}",
            dir.display(),
            path.display()
        ))),
    }
}

impl PersistentRaftWal {
    pub fn open(options: PersistentRaftWalOptions) -> Result<Self, RaftError> {
        Ok(Self::open_inner(options, false)?.0)
    }

    /// Opens the WAL and hands back what [`Self::recover`] would have reported,
    /// having read the directory once instead of twice.
    ///
    /// `open` then `recover` reads the segment directory, decides which segment is
    /// active and opens it for appending -- and then does all three again, because
    /// `recover` repeats every step `open` just took and adds only the fold over
    /// the records it re-read. Traced, creating one group opened its WAL file four
    /// times and scanned the directory twice.
    ///
    /// That is worth removing because creating groups is **system** time, not
    /// computation: sampled over 16,384 of them the process spent 0.05s in user
    /// code and 4.30s in the kernel, so the cost is the syscalls themselves and the
    /// lever is making fewer of them. At 65,536 groups creation is most of a
    /// bring-up.
    ///
    /// This is not a fast path with a condition attached, which is the version of
    /// this change that could lose data: a flag saying "nothing to recover" is
    /// wrong the moment something clears it late. It is the same work done once, so
    /// `single_pass_open_tests` can assert the two routes agree field for field on
    /// a populated and a corrupt directory, not only on an empty one.
    pub fn open_recovered(
        options: PersistentRaftWalOptions,
    ) -> Result<(Self, WalRecoveryReport), RaftError> {
        let (wal, report) = Self::open_inner(options, true)?;
        match report {
            Some(report) => Ok((wal, report)),
            // Unreachable: `want_report` was true. Not an `expect`, because a
            // panic in a WAL open is a worse outcome than an error a caller can
            // see and act on.
            None => Err(RaftError::Storage(
                "WAL opened without the recovery report it was asked for".to_string(),
            )),
        }
    }

    fn open_inner(
        options: PersistentRaftWalOptions,
        want_report: bool,
    ) -> Result<(Self, Option<WalRecoveryReport>), RaftError> {
        options.validate()?;
        fs::create_dir_all(&options.dir).map_err(|err| {
            RaftError::Storage(format!(
                "failed to create WAL directory {}: {err}",
                options.dir.display()
            ))
        })?;
        // Before anything is read, and certainly before anything is written: a
        // second writer must be turned away while the directory still looks
        // exactly as the first one left it.
        let directory_lock = lock_wal_directory(&options.dir)?;
        let (mut segments, truncated_corrupt_tail) = read_wal_segments_from_dir(&options.dir)?;
        // Read off here, before the empty-segment push and before sealing drops
        // any records out of memory: this is what the directory held. `recover`
        // takes its `original_len` from `record_count`, which releasing does not
        // touch, so the two agree.
        let (original_len, stored) = if want_report {
            (
                segments
                    .iter()
                    .map(|segment| segment.record_count)
                    .sum::<u64>() as usize,
                segments
                    .iter()
                    .flat_map(|segment| segment.records.iter().cloned())
                    .collect::<Vec<_>>(),
            )
        } else {
            // Not paid by a caller that did not ask: `open` on a large WAL would
            // otherwise clone every record to build a report nobody reads.
            (0, Vec::new())
        };
        if segments.is_empty() {
            segments.push(WalSegment {
                segment_id: 0,
                first_index: 0,
                last_index: 0,
                records: Vec::new(),
                record_count: 0,
                sealed: false,
            });
            // Deliberately not `write_wal_segment_file` here. For a segment with no
            // records that call creates an empty file, writes nothing and skips the
            // fsync -- and the `open_segment_for_append` below opens the same path
            // with `O_CREAT`, so it creates the file anyway. Two opens of one path
            // where one will do, on the hot path of creating a store's groups.
            //
            // Nothing depended on the file existing first. That function's own note
            // says so: a crash before the first append leaves either no file, which
            // the next open writes again, or an empty one, which is the same state.
            // `O_CREAT` reaches the second of those without the extra open.
        }
        let active_id = segments
            .last()
            .map(|segment| segment.segment_id)
            .unwrap_or(0);
        for segment in segments.iter_mut() {
            segment.sealed = segment.segment_id != active_id;
        }
        let active_segment = open_segment_for_append(&options.dir, active_id)?;
        let next_segment_id = active_id + 1;
        let mut wal = Self {
            options,
            segments,
            active_segment: Some(active_segment),
            last_segment_use: None,
            _directory_lock: directory_lock,
            next_segment_id,
            truncated_corrupt_tail,
            active_segment_needs_sync: true,
            activity: None,
            expected_active_len: None,
            active_covered: None,
        };
        wal.active_covered = wal.covered_from_segments();
        // Coverage has been folded, so the decoded records have served their
        // purpose in memory. The files remain the source of truth for lazy
        // inspection and compaction.
        wal.release_segment_records();
        // The scan above was the only reason an idle WAL needed its segment
        // descriptor. Its directory lock remains held; the segment is opened
        // again on the first read or write and then retained.
        wal.active_segment = None;
        let report = want_report.then(|| {
            let (surviving_records, recovered) = matrixraft_recover_from_wal_records(&stored);
            WalRecoveryReport {
                recovered,
                truncated_corrupt_tail: wal.truncated_corrupt_tail,
                surviving_records,
                removed_records: original_len.saturating_sub(surviving_records),
                segments_scanned: wal.segments.len() as u64,
                checksum_format: Some(matrixraft_wal_checksum_format()),
                retained_range: Some(wal_retained_range(&wal.segments)),
            }
        });
        Ok((wal, report))
    }

    fn open_active_segment(&mut self) -> Result<&mut File, RaftError> {
        if self.active_segment.is_none() {
            let segment_id = self
                .segments
                .last()
                .map(|segment| segment.segment_id)
                .unwrap_or_default();
            self.active_segment = Some(open_segment_for_append(&self.options.dir, segment_id)?);
        }
        self.active_segment
            .as_mut()
            .ok_or_else(|| RaftError::Storage("WAL active segment did not open".to_string()))
    }

    fn active_segment_was_recently_used(&self) -> bool {
        self.last_segment_use
            .is_some_and(|used| used.elapsed() < ACTIVE_SEGMENT_HOT_WINDOW)
    }

    fn finish_segment_operation(&mut self, keep_open: bool) {
        self.last_segment_use = Some(Instant::now());
        if !keep_open {
            self.active_segment = None;
        }
    }

    /// Releases a retained segment after its write stream has gone quiet.
    ///
    /// Returns whether a descriptor was released. The directory ownership lock
    /// is unaffected, so another writer still cannot open this WAL.
    pub fn release_idle_segment_descriptor(&mut self) -> bool {
        let idle = self
            .last_segment_use
            .is_some_and(|used| used.elapsed() >= ACTIVE_SEGMENT_HOT_WINDOW);
        if idle && self.active_segment.is_some() {
            self.active_segment = None;
            return true;
        }
        false
    }

    /// Advances coverage using the record just appended. The whole-log case
    /// resets it; a delta only moves the far end.
    fn advance_active_covered(&mut self, record: &WalRecord) {
        let last = record.entries.last();
        if record.entries_are_delta {
            if let (Some((first_index, _, _)), Some(last)) = (self.active_covered, last) {
                self.active_covered = Some((first_index, last.log_id.index, last.log_id.term));
            }
            return;
        }
        self.active_covered = match (record.entries.first(), last) {
            (Some(first), Some(last)) => {
                Some((first.log_id.index, last.log_id.index, last.log_id.term))
            }
            _ => None,
        };
    }

    /// Turns a whole-log record into the delta this segment can store, or
    /// returns it whole when a delta would not be sound.
    fn delta_record(&self, record: &WalRecord) -> WalRecord {
        let Some((first_index, last_index, last_term)) = self.active_covered else {
            return whole_record(record);
        };
        let Some(base) =
            matrixraft_wal_delta_base(&record.entries, first_index, last_index, last_term)
        else {
            return whole_record(record);
        };
        let mut delta = record.clone();
        delta.entries = record.entries[base..].to_vec();
        delta.entries_are_delta = true;
        delta.checksum = matrixraft_wal_checksum(&delta);
        delta
    }

    /// Rebuilds what the retained records already cover, by folding what is
    /// already on disk, so an appended-to WAL keeps writing deltas after a
    /// reopen.
    ///
    /// This folds every segment rather than only the active one: a segment's
    /// first record is now a delta against the segment before it, so the active
    /// segment on its own no longer describes the whole log.
    /// Reads back a segment's records.
    ///
    /// Decoded records are released once they are on disk, so anything that
    /// needs them -- compaction, or a caller asking for the whole log -- reads
    /// them from the file that already holds them.
    fn segment_records(&self, segment: &WalSegment) -> Result<Vec<WalRecord>, RaftError> {
        if segment.record_count == 0 || !segment.records.is_empty() {
            return Ok(segment.records.clone());
        }
        if self
            .segments
            .last()
            .is_some_and(|active| active.segment_id == segment.segment_id)
        {
            if let Some(active_segment) = self.active_segment.as_ref() {
                if let Ok(bytes) = read_open_wal_segment(active_segment) {
                    return decode_wal_segment_records(&bytes);
                }
            }
        }
        let (records, _, _) =
            read_wal_segment_file(&wal_segment_path(&self.options.dir, segment.segment_id))?;
        Ok(records)
    }

    /// Drops decoded records after their segment files have been read or
    /// written.
    ///
    /// Every retained record is already in its segment file before this runs,
    /// so this loses nothing. Holding decoded copies made resident memory grow
    /// with the number and payload size of active-segment records.
    fn release_segment_records(&mut self) {
        for segment in self.segments.iter_mut() {
            if !segment.records.is_empty() {
                segment.records = Vec::new();
            }
        }
    }

    /// How many records are retained, without materialising any of them.
    fn retained_record_count(&self) -> u64 {
        self.segments
            .iter()
            .map(|segment| segment.record_count)
            .sum()
    }

    fn covered_from_segments(&self) -> Option<(LogIndex, LogIndex, Term)> {
        let mut entries: Vec<LogEntry> = Vec::new();
        for segment in &self.segments {
            let records = self.segment_records(segment).ok()?;
            entries = matrixraft_fold_wal_entries_from(entries, records.iter());
        }
        let first = entries.first()?;
        let last = entries.last()?;
        Some((first.log_id.index, last.log_id.index, last.log_id.term))
    }

    fn activity_mut(&mut self) -> &mut WalActivityState {
        self.activity
            .get_or_insert_with(|| Box::new(WalActivityState::default()))
    }

    fn slow_fsync_threshold_ms(&self) -> u64 {
        self.activity.as_ref().map_or(
            DEFAULT_SLOW_FSYNC_THRESHOLD_MS,
            |state| state.slow_fsync_threshold_ms,
        )
    }

    /// Fsyncs the active segment and records what it cost.
    fn fsync_active_segment(&mut self) -> Result<(u64, bool), RaftError> {
        let started = Instant::now();
        let injected_delay_ms = self
            .activity
            .as_mut()
            .and_then(|state| state.inject_next_fsync_delay_ms.take());
        if let Some(delay_ms) = injected_delay_ms {
            thread::sleep(Duration::from_millis(delay_ms));
        }
        self.open_active_segment()?
            .sync_data()
            .map_err(|err| RaftError::Storage(format!("failed to fsync WAL record: {err}")))?;
        self.active_segment_needs_sync = false;
        let elapsed_ms: u64 = started.elapsed().as_millis().try_into().unwrap_or(u64::MAX);
        let state = self.activity_mut();
        state.fsync_count += 1;
        state.max_fsync_elapsed_ms = state.max_fsync_elapsed_ms.max(elapsed_ms);
        let slow = state.slow_fsync_threshold_ms > 0
            && elapsed_ms >= state.slow_fsync_threshold_ms;
        if slow {
            state.slow_fsync_count += 1;
            state.consecutive_slow_fsync_count += 1;
        } else {
            state.consecutive_slow_fsync_count = 0;
        }
        Ok((elapsed_ms, slow))
    }

    /// How many times this WAL has fsynced.
    pub fn fsync_count(&self) -> u64 {
        self.activity.as_ref().map_or(0, |state| state.fsync_count)
    }

    /// Appends several records and fsyncs once for all of them.
    ///
    /// A durable append is its fsync and very little else: 224 appends per
    /// second with `fsync_on_append`, against 85,014 with it off. Appending one
    /// record at a time therefore caps a group at a few hundred entries per
    /// second however fast the rest of it is.
    ///
    /// Every record is durable when this returns and none before, which is the
    /// trade group commit makes. A caller must not acknowledge any record in
    /// the batch until this returns, exactly as it must not acknowledge a
    /// single append before `append` returns.
    ///
    /// A torn tail is no more dangerous than it already was: records are
    /// line-delimited and recovery stops at the first record whose checksum
    /// does not validate, so a batch interrupted by a crash truncates at
    /// whatever was written whole.
    pub fn append_batch(
        &mut self,
        records: Vec<WalRecord>,
    ) -> Result<Vec<WalWriteReport>, RaftError> {
        if records.is_empty() {
            return Ok(Vec::new());
        }
        let keep_open = self.active_segment_was_recently_used();
        let result = (|| {
            let mut reports = Vec::with_capacity(records.len());
            for record in records {
                let active_records = self
                    .segments
                    .last()
                    .map(|segment| segment.record_count as usize)
                    .unwrap_or_default();
                let rolling_by_count = active_records >= self.options.max_records_per_segment;
                let stored = self.delta_record(&record);
                // Deferred deliberately: one fsync covers the whole batch, below.
                let report = self
                    .write_record_core(stored, active_records, rolling_by_count, false, true)?
                    .ok_or_else(|| {
                        RaftError::Storage("WAL write report was not constructed".to_string())
                    })?;
                reports.push(report);
            }
            if self.options.fsync_on_append {
                let (elapsed_ms, slow) = self.fsync_active_segment()?;
                if let Some(last) = reports.last_mut() {
                    last.fsync_on_append = true;
                    last.fsync_elapsed_ms = elapsed_ms;
                    last.slow_fsync_observed = slow;
                }
            }
            Ok(reports)
        })();
        self.finish_segment_operation(keep_open);
        result
    }

    pub fn set_slow_fsync_threshold_ms(&mut self, threshold_ms: u64) {
        if threshold_ms != DEFAULT_SLOW_FSYNC_THRESHOLD_MS || self.activity.is_some() {
            self.activity_mut().slow_fsync_threshold_ms = threshold_ms;
        }
    }

    pub fn inject_next_fsync_delay_for_test(&mut self, delay_ms: u64) {
        self.activity_mut().inject_next_fsync_delay_ms = Some(delay_ms);
    }

    /// What the active segment already describes, for a caller that wants to
    /// build the delta itself rather than hand over the whole log.
    pub fn active_coverage(&self) -> Option<(LogIndex, LogIndex, Term)> {
        self.active_covered
    }

    /// Appends a record the caller builds on demand.
    ///
    /// `build` is handed the coverage the record should be written against, or
    /// `None` when a whole-log record is required -- at the very start of the
    /// log, before anything is covered. A roll no longer forces one: the new
    /// segment opens with the delta, and compaction materialises the whole
    /// record at the boundary it actually moves. Callers that can produce a
    /// delta cheaply should use this instead of [`Self::append`], which has to
    /// be given the whole log every time.
    pub fn append_built<F>(&mut self, mut build: F) -> Result<WalWriteReport, RaftError>
    where
        F: FnMut(
            Option<(LogIndex, LogIndex, Term)>,
        ) -> Result<WalRecord, RaftError>,
    {
        let active_records = self
            .segments
            .last()
            .map(|segment| segment.record_count as usize)
            .unwrap_or_default();
        let rolling_by_count = active_records >= self.options.max_records_per_segment;
        let record = build(self.active_covered)?;
        self.write_record(
            record,
            active_records,
            rolling_by_count,
            self.options.fsync_on_append,
        )
    }

    /// Appends a record without constructing the caller-facing write report.
    ///
    /// The node runtime needs only success or failure before acknowledging a
    /// durable operation. Building the full report there would allocate its
    /// checksum and checksum-format strings only to drop them immediately.
    pub(crate) fn append_built_without_report<F>(&mut self, mut build: F) -> Result<(), RaftError>
    where
        F: FnMut(
            Option<(LogIndex, LogIndex, Term)>,
        ) -> Result<WalRecord, RaftError>,
    {
        let active_records = self
            .segments
            .last()
            .map(|segment| segment.record_count as usize)
            .unwrap_or_default();
        let rolling_by_count = active_records >= self.options.max_records_per_segment;
        let record = build(self.active_covered)?;
        let keep_open = self.active_segment_was_recently_used();
        let result = self
            .write_record_core(
                record,
                active_records,
                rolling_by_count,
                self.options.fsync_on_append,
                false,
            )
            .map(drop);
        self.finish_segment_operation(keep_open);
        result
    }

    pub fn append(&mut self, record: WalRecord) -> Result<String, RaftError> {
        Ok(self.append_with_report(record)?.checksum)
    }

    pub fn append_with_report(
        &mut self,
        record: WalRecord,
    ) -> Result<WalWriteReport, RaftError> {
        let active_records = self
            .segments
            .last()
            .map(|segment| segment.record_count as usize)
            .unwrap_or_default();
        let rolling_by_count = active_records >= self.options.max_records_per_segment;
        let stored = self.delta_record(&record);
        self.write_record(
            stored,
            active_records,
            rolling_by_count,
            self.options.fsync_on_append,
        )
    }

    /// Writes a record that has already been reduced to what will be stored.
    ///
    /// Rolling a segment no longer rewrites the record whole. A segment used to
    /// open with the entire retained log so that it could be read without
    /// reading any other, which cost a copy of the log at every roll and made N
    /// appends cost about N^2/2S entries. Compaction materialises that record
    /// instead, at the one moment the boundary it protects actually moves.
    fn write_record(
        &mut self,
        record: WalRecord,
        active_records: usize,
        rolling_by_count: bool,
        fsync: bool,
    ) -> Result<WalWriteReport, RaftError> {
        let keep_open = self.active_segment_was_recently_used();
        let result = self
            .write_record_core(record, active_records, rolling_by_count, fsync, true)
            .and_then(|report| {
                report.ok_or_else(|| {
                    RaftError::Storage("WAL write report was not constructed".to_string())
                })
            });
        self.finish_segment_operation(keep_open);
        result
    }

    fn write_record_core(
        &mut self,
        record: WalRecord,
        active_records: usize,
        rolling_by_count: bool,
        fsync: bool,
        include_report: bool,
    ) -> Result<Option<WalWriteReport>, RaftError> {
        let hard_state_persisted = matrixraft_validate_hard_state_persistence(&record).is_ok();
        let active_len = self
            .open_active_segment()?
            .metadata()
            .map_err(|err| {
                RaftError::Storage(format!("failed to read WAL active segment metadata: {err}"))
            })?
            .len();
        // The length this writer left behind, if it has written here. A
        // mismatch means the file moved under it -- another writer on the same
        // directory -- and carrying on would silently drop records.
        if let Some(expected) = self.expected_active_len.map(std::num::NonZeroU64::get) {
            if active_len != expected {
                return Err(RaftError::Storage(format!(
                    "WAL active segment is {active_len} bytes but this writer left it at {expected}: another writer is using {}",
                    self.options.dir.display()
                )));
            }
        }
        let (record_bytes, segment_rolled) = with_encoded_wal_record(&record, |encoded| {
            // The frame carries its own length, so there is no delimiter to add.
            // The JSON form needed a newline and counted it here.
            let record_bytes = encoded.len() as u64;

            let mut segment_rolled = false;
            // `active_records > 0` is what decides where a record larger than
            // `max_segment_bytes` goes. Without it the WAL rolls a segment it has
            // just created and is still empty, and the record lands in the second
            // one -- measured as segments=2 against segments=1 for the same
            // 13,825 bytes, so a wasted segment per oversized record. The whole
            // suite stayed green without it, which is why `tests/segment_bound.rs`
            // now pins it.
            if rolling_by_count
                || (active_records > 0
                    && active_len + record_bytes > self.options.max_segment_bytes)
            {
                self.roll_segment()?;
                segment_rolled = true;
            }

            self.active_segment_needs_sync = true;
            self.open_active_segment()?
                .write_all(encoded)
                .map_err(|err| RaftError::Storage(format!("failed to append WAL record: {err}")))?;
            Ok((record_bytes, segment_rolled))
        })?;
        // After a roll `active_len` describes the PREVIOUS segment, so the
        // expectation is only computable when this append stayed put. A roll
        // reassigns `active_segment` and clears it, and the next append adopts
        // whatever it finds there.
        self.expected_active_len = if segment_rolled {
            None
        } else {
            std::num::NonZeroU64::new(active_len + record_bytes)
        };
        let mut fsync_elapsed_ms = 0;
        let mut slow_fsync_observed = false;
        if fsync {
            let observed = self.fsync_active_segment()?;
            fsync_elapsed_ms = observed.0;
            slow_fsync_observed = observed.1;
        }
        let checksum = include_report.then(|| record.checksum.clone());
        let record_index = wal_record_index(&record);
        let segment = self
            .segments
            .last_mut()
            .ok_or_else(|| RaftError::Storage("WAL has no active segment".to_string()))?;
        if segment.record_count == 0 {
            segment.first_index = record_index;
        }
        segment.last_index = record_index;
        segment.record_count = segment.record_count.saturating_add(1);
        let segment_id = segment.segment_id;
        self.advance_active_covered(&record);
        Ok(checksum.map(|checksum| WalWriteReport {
            segment_id,
            log_index: record_index,
            checksum,
            checksum_format: matrixraft_wal_checksum_format(),
            bytes_written: record_bytes,
            fsync_on_append: fsync,
            fsync_elapsed_ms,
            slow_fsync_threshold_ms: self.slow_fsync_threshold_ms(),
            slow_fsync_observed,
            segment_rolled,
            hard_state_persisted,
            retained_range: wal_retained_range(&self.segments),
        }))
    }

    pub fn recover(&mut self) -> Result<WalRecoveryReport, RaftError> {
        let (segments, truncated_corrupt_tail) = read_wal_segments_from_dir(&self.options.dir)?;
        // Counting used to clone every retained record, payloads included.
        let original_len = self.retained_record_count() as usize;
        let stored: Vec<_> = segments
            .iter()
            .flat_map(|segment| segment.records.iter().cloned())
            .collect();
        // One streaming pass rather than a whole-log record per stored record.
        let (surviving_records, recovered) = matrixraft_recover_from_wal_records(&stored);
        self.segments = if segments.is_empty() {
            vec![WalSegment {
                segment_id: 0,
                first_index: 0,
                last_index: 0,
                records: Vec::new(),
                record_count: 0,
                sealed: false,
            }]
        } else {
            segments
        };
        let active_id = self
            .segments
            .last()
            .map(|segment| segment.segment_id)
            .unwrap_or(0);
        for segment in self.segments.iter_mut() {
            segment.sealed = segment.segment_id != active_id;
        }
        self.active_segment = Some(open_segment_for_append(&self.options.dir, active_id)?);
        self.last_segment_use = None;
        self.expected_active_len = None;
        self.active_segment_needs_sync = true;
        self.next_segment_id = active_id + 1;
        self.active_covered = self.covered_from_segments();
        self.release_segment_records();
        self.active_segment = None;
        let observed_corrupt_tail = self.truncated_corrupt_tail || truncated_corrupt_tail;
        self.truncated_corrupt_tail = observed_corrupt_tail;
        Ok(WalRecoveryReport {
            recovered,
            truncated_corrupt_tail: observed_corrupt_tail,
            surviving_records,
            removed_records: original_len.saturating_sub(surviving_records),
            segments_scanned: self.segments.len() as u64,
            checksum_format: Some(matrixraft_wal_checksum_format()),
            retained_range: Some(wal_retained_range(&self.segments)),
        })
    }

    /// Read a retained inclusive log range without repairing files or changing
    /// writer state. The shared borrow excludes append and compaction.
    ///
    /// A zero byte limit is unbounded. Otherwise entries cost payload bytes
    /// plus 24 bytes, and the entry crossing the limit is included for progress.
    pub fn read_log_entries(&self, from: LogIndex, to: LogIndex, limit_bytes: usize) -> Result<Vec<LogEntry>, RaftError> {
        if from == 0 || from > to {
            return Err(RaftError::InvalidRequest("invalid WAL read range".to_string()));
        }
        let mut selected: Vec<LogEntry> = Vec::new();
        for segment in &self.segments {
            let records = matrixraft_read_wal_segment_file(
                &wal_segment_path(&self.options.dir, segment.segment_id))?;
            if records.len() as u64 != segment.record_count {
                return Err(RaftError::Storage("WAL read encountered an incomplete segment".to_string()));
            }
            for record in records {
                if !matrixraft_wal_checksum_valid(&record) {
                    return Err(RaftError::Storage("WAL read encountered an invalid checksum".to_string()));
                }
                if !record.entries_are_delta {
                    selected.clear();
                } else if let Some(first) = record.entries.first() {
                    selected.retain(|entry| entry.log_id.index < first.log_id.index);
                }
                let mut bytes = selected.iter().fold(0usize, |total, entry|
                    total.saturating_add(24usize.saturating_add(entry.payload.len())));
                for entry in record.entries {
                    if entry.log_id.index < from || entry.log_id.index > to {
                        continue;
                    }
                    if limit_bytes != 0 && bytes >= limit_bytes {
                        break;
                    }
                    bytes = bytes.saturating_add(24usize.saturating_add(entry.payload.len()));
                    selected.push(entry);
                }
            }
        }
        let selected_bytes = selected.iter().fold(0usize, |total, entry|
            total.saturating_add(24usize.saturating_add(entry.payload.len())));
        let last_required = if limit_bytes == 0 || selected_bytes < limit_bytes { to } else {
            selected.last().map(|entry| entry.log_id.index).unwrap_or(to)
        };
        if selected.first().map(|entry| entry.log_id.index) != Some(from)
            || selected.last().map(|entry| entry.log_id.index) != Some(last_required)
            || selected.windows(2).any(|pair| pair[0].log_id.index.checked_add(1) != Some(pair[1].log_id.index)) {
            return Err(RaftError::Storage("requested WAL range is not retained".to_string()));
        }
        Ok(selected)
    }

    pub fn compact_through(&mut self, log_index: LogIndex) -> Result<u64, RaftError> {
        if self.segments.len() <= self.options.min_keep_segments {
            return Ok(0);
        }
        let removable_count = self
            .segments
            .len()
            .saturating_sub(self.options.min_keep_segments);
        let removable_ids: Vec<_> = self
            .segments
            .iter()
            .take(removable_count)
            .filter(|segment| segment.last_index > 0 && segment.last_index <= log_index)
            .map(|segment| segment.segment_id)
            .collect();
        // A surviving segment can now open with a delta against a segment that
        // is about to be deleted. Turn it back into a whole record, and write it
        // before anything is removed: a crash between the two leaves the base
        // still on disk, and recovery folds it exactly as it did before.
        if !removable_ids.is_empty() {
            self.materialize_first_surviving_record(&removable_ids)?;
        }
        for segment_id in &removable_ids {
            let path = wal_segment_path(&self.options.dir, *segment_id);
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(RaftError::Storage(format!(
                        "failed to remove compacted WAL segment {}: {err}",
                        path.display()
                    )));
                }
            }
        }
        if !removable_ids.is_empty() {
            self.segments
                .retain(|segment| removable_ids.binary_search(&segment.segment_id).is_err());
            let removed = removable_ids.len() as u64;
            let activity = self.activity_mut();
            activity.released_segment_count += removed;
            if activity.slow_fsync_count > 0 {
                activity.compacted_after_slow_fsync_count += removed;
            }
        }
        Ok(removable_ids.len() as u64)
    }

    /// Turns the first surviving record into a whole one when compaction is
    /// about to delete the records it is a delta against.
    ///
    /// This is the cost that used to be paid at every segment roll. It is paid
    /// here instead, once per compaction that actually removes something, which
    /// is the only point where a segment stops having its base on disk.
    fn materialize_first_surviving_record(
        &mut self,
        removable_ids: &[u64],
    ) -> Result<(), RaftError> {
        let Some(position) = self
            .segments
            .iter()
            .position(|segment| removable_ids.binary_search(&segment.segment_id).is_err())
        else {
            return Ok(());
        };
        // The survivor is usually sealed, so its records are on disk rather
        // than in memory.
        let mut survivor = self.segment_records(&self.segments[position])?;
        match survivor.first() {
            Some(first) if first.entries_are_delta => {}
            _ => return Ok(()),
        }
        // Fold the segments that are about to be deleted one at a time, so
        // compaction never holds all of them at once.
        let mut entries: Vec<LogEntry> = Vec::new();
        for segment in &self.segments[..position] {
            let records = self.segment_records(segment)?;
            entries = matrixraft_fold_wal_entries_from(entries, records.iter());
        }
        let head = survivor[0].clone();
        entries = matrixraft_fold_wal_entries_from(entries, std::iter::once(&head));

        survivor[0].entries = entries;
        survivor[0].entries_are_delta = false;
        survivor[0].checksum = matrixraft_wal_checksum(&survivor[0]);

        let mut segment = self.segments[position].clone();
        segment.records = survivor;
        write_wal_segment_file(&self.options.dir, &segment)?;
        if position + 1 == self.segments.len() {
            // Materialization is this writer's own rewrite, not an external
            // append. Keep the length guard aligned with the durable result.
            let length = fs::metadata(wal_segment_path(&self.options.dir, segment.segment_id))
                .map_err(|err| wal_file_error("failed to read materialized WAL length", &err))?
                .len();
            self.expected_active_len = std::num::NonZeroU64::new(length);
        }
        Ok(())
    }

    pub fn compact_through_with_fence(
        &mut self,
        log_index: LogIndex,
        fence: &StorageApplyFence,
    ) -> Result<WalCompactionReport, RaftError> {
        if let Err(error) = matrixraft_validate_storage_apply_fence(fence) {
            return Ok(WalCompactionReport {
                requested_log_index: log_index,
                released_segments: 0,
                retained_range: self.retained_log_range(),
                fence_valid: false,
                blocker: Some(error.to_string()),
            });
        }
        if fence.durable_applied_index < log_index || fence.storage_flushed_index < log_index {
            return Ok(WalCompactionReport {
                requested_log_index: log_index,
                released_segments: 0,
                retained_range: self.retained_log_range(),
                fence_valid: false,
                blocker: Some("compaction fence is behind requested log index".to_string()),
            });
        }
        let released_segments = self.compact_through(log_index)?;
        Ok(WalCompactionReport {
            requested_log_index: log_index,
            released_segments,
            retained_range: self.retained_log_range(),
            fence_valid: true,
            blocker: None,
        })
    }

    pub fn status(&self) -> WalLifecycleStatus {
        // `status` is polled routinely, and this used to clone the entire
        // WAL on each call just to read its length.
        let total_records = self.retained_record_count();
        let total_bytes = self
            .segments
            .iter()
            .map(|segment| {
                fs::metadata(wal_segment_path(&self.options.dir, segment.segment_id))
                    .map(|metadata| metadata.len())
                    .unwrap_or_default()
            })
            .sum();
        let active_segment_bytes = self
            .segments
            .last()
            .and_then(|segment| {
                fs::metadata(wal_segment_path(&self.options.dir, segment.segment_id)).ok()
            })
            .map(|metadata| metadata.len())
            .unwrap_or_default();
        WalLifecycleStatus {
            segment_count: self.segments.len() as u64,
            active_segment_id: self
                .segments
                .last()
                .map(|segment| segment.segment_id)
                .unwrap_or(0),
            first_retained_segment_id: self
                .segments
                .first()
                .map(|segment| segment.segment_id)
                .unwrap_or(0),
            last_retained_segment_id: self
                .segments
                .last()
                .map(|segment| segment.segment_id)
                .unwrap_or(0),
            total_bytes,
            active_segment_bytes,
            total_records,
            first_sequence: self
                .segments
                .first()
                .map(|segment| segment.segment_id)
                .unwrap_or(0),
            last_sequence: self
                .segments
                .last()
                .map(|segment| segment.segment_id)
                .unwrap_or(0),
            first_log_index: self
                .segments
                .first()
                .map(|segment| segment.first_index)
                .unwrap_or(0),
            last_log_index: self
                .segments
                .last()
                .map(|segment| segment.last_index)
                .unwrap_or(0),
            released_segment_count: self
                .activity
                .as_ref()
                .map_or(0, |state| state.released_segment_count),
            slow_fsync_backpressure_observed: self
                .activity
                .as_ref()
                .is_some_and(|state| state.slow_fsync_count > 0),
            fsync_count: self.activity.as_ref().map_or(0, |state| state.fsync_count),
            slow_fsync_threshold_ms: self.slow_fsync_threshold_ms(),
            slow_fsync_count: self
                .activity
                .as_ref()
                .map_or(0, |state| state.slow_fsync_count),
            consecutive_slow_fsync_count: self
                .activity
                .as_ref()
                .map_or(0, |state| state.consecutive_slow_fsync_count),
            max_fsync_elapsed_ms: self
                .activity
                .as_ref()
                .map_or(0, |state| state.max_fsync_elapsed_ms),
            compacted_after_slow_fsync_count: self
                .activity
                .as_ref()
                .map_or(0, |state| state.compacted_after_slow_fsync_count),
        }
    }

    pub fn segments(&self) -> &[WalSegment] {
        &self.segments
    }

    pub fn segment_index(&self) -> Vec<WalSegmentIndex> {
        wal_segment_index(&self.options.dir, &self.segments)
    }

    pub fn retained_log_range(&self) -> LogRetainedRange {
        wal_retained_range(&self.segments)
    }

    pub fn checksum_format(&self) -> WalChecksumFormat {
        matrixraft_wal_checksum_format()
    }

    /// Every retained record, each folded to the whole log it describes.
    ///
    /// **This costs about N^2/2 entries for an N-record WAL**, because that is
    /// what it is being asked for: a record per step, each carrying the log as
    /// it stood then. A few thousand records is enough for that to be a
    /// gigabyte.
    ///
    /// Almost nothing wants that. For the log as it ends up, use
    /// [`Self::latest_record`]; for how many records are retained, use
    /// [`Self::status`], which materialises nothing. Segments are read back from
    /// disk, so this is not even free at small sizes; a segment that
    /// cannot be read yields an empty result rather than a partial one, and
    /// [`Self::try_records`] returns the error instead.
    pub fn records(&self) -> Vec<WalRecord> {
        self.try_records().unwrap_or_default()
    }

    /// [`Self::records`], with the read failure surfaced.
    pub fn try_records(&self) -> Result<Vec<WalRecord>, RaftError> {
        let mut stored: Vec<WalRecord> = Vec::with_capacity(self.retained_record_count() as usize);
        for segment in &self.segments {
            stored.extend(self.segment_records(segment)?);
        }
        Ok(matrixraft_fold_wal_records(&stored))
    }

    /// The log as the retained records leave it.
    ///
    /// The cheap form of [`Self::records`]`.last()`: it folds once and builds
    /// one record, rather than building one per stored record and discarding
    /// all but the last. Decoded records are not kept resident, so like
    /// [`Self::records`] this reads them back from disk; a segment that
    /// cannot be read yields `None` rather than a fold of a partial prefix.
    pub fn latest_record(&self) -> Option<WalRecord> {
        let mut stored: Vec<WalRecord> =
            Vec::with_capacity(self.retained_record_count() as usize);
        for segment in &self.segments {
            stored.extend(self.segment_records(segment).ok()?);
        }
        matrixraft_fold_wal_latest_record(&stored)
    }

    /// Appends a frame header that promises more bytes than follow it.
    ///
    /// The JSON form of this wrote half an object. The framed equivalent is a
    /// length that overruns the file, which is what a crash between a write and
    /// its barrier actually leaves behind.
    pub fn corrupt_tail_for_test(&mut self) -> Result<(), RaftError> {
        let mut torn = Vec::new();
        torn.extend_from_slice(&4096u32.to_le_bytes());
        torn.extend_from_slice(&0u32.to_le_bytes());
        torn.extend_from_slice(b"not a whole frame");
        self.active_segment_needs_sync = true;
        let active_segment = self.open_active_segment()?;
        active_segment
            .seek(SeekFrom::End(0))
            .and_then(|_| active_segment.write_all(&torn))
            .and_then(|_| active_segment.flush())
            .map_err(|err| RaftError::Storage(format!("failed to corrupt WAL tail: {err}")))?;
        Ok(())
    }

    fn roll_segment(&mut self) -> Result<(), RaftError> {
        if self.active_segment_needs_sync {
            self.open_active_segment()?
                .sync_data()
                .map_err(|err| wal_file_error("failed to fsync sealed WAL segment", &err))?;
            self.active_segment_needs_sync = false;
        }
        let segment_id = self.next_segment_id;
        let segment = WalSegment {
            segment_id,
            first_index: 0,
            last_index: 0,
            records: Vec::new(),
            record_count: 0,
            sealed: false,
        };
        write_wal_segment_file(&self.options.dir, &segment)?;
        if let Some(previous) = self.segments.last_mut() {
            previous.sealed = true;
        }
        self.next_segment_id += 1;
        self.active_segment = None;
        self.expected_active_len = None;
        self.segments.push(segment);
        Ok(())
    }
}

pub type FileRaftWal = PersistentRaftWal;

/// The complete durable-log operations a node runtime needs after open.
///
/// A backend owns its record format and shared resources. The runtime owns one
/// handle per replica and drives it for every durable promise, recovery query,
/// and fenced compaction.
pub trait MatrixRaftWalBackend: Send {
    /// Read durable retained entries without changing storage or writer state.
    /// Zero means no byte cap; a positive cap includes the crossing entry.
    fn read_log_entries(&self, _from: LogIndex, _to: LogIndex, _limit_bytes: usize) -> Result<Vec<LogEntry>, RaftError> {
        Err(RaftError::Storage("WAL backend does not support log range reads".to_string()))
    }
    /// Whether a compaction attempt can release storage at this frontier.
    /// Backends without a cheap preflight retain the unconditional path.
    fn has_reclaimable_segments(&self, _log_index: LogIndex) -> bool {
        true
    }
    fn active_coverage(&self) -> Option<(LogIndex, LogIndex, Term)>;
    fn append_record(&mut self, record: WalRecord) -> Result<(), RaftError>;
    fn compact_through_with_fence(
        &mut self,
        log_index: LogIndex,
        fence: &StorageApplyFence,
    ) -> Result<WalCompactionReport, RaftError>;
    fn status(&self) -> WalLifecycleStatus;
    fn release_idle_segment_descriptor(&mut self) -> bool;
}

enum MatrixRaftWalHandleKind {
    File(PersistentRaftWal),
    Custom(Box<dyn MatrixRaftWalBackend>),
}

/// One runtime-owned WAL handle.
///
/// The built-in file WAL stays inline so the ordinary path keeps one heap
/// allocation per group. A custom backend is boxed behind the same handle.
pub struct MatrixRaftWalHandle {
    kind: MatrixRaftWalHandleKind,
}

impl std::fmt::Debug for MatrixRaftWalHandle {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MatrixRaftWalHandle")
            .field(
                "kind",
                &match &self.kind {
                    MatrixRaftWalHandleKind::File(_) => "file",
                    MatrixRaftWalHandleKind::Custom(_) => "custom",
                },
            )
            .finish()
    }
}

impl MatrixRaftWalHandle {
    fn read_log_entries(&self, from: LogIndex, to: LogIndex, limit_bytes: usize) -> Result<Vec<LogEntry>, RaftError> {
        self.backend().read_log_entries(from, to, limit_bytes)
    }
    fn has_reclaimable_segments(&self, log_index: LogIndex) -> bool {
        self.backend().has_reclaimable_segments(log_index)
    }

    pub fn file(wal: PersistentRaftWal) -> Self {
        Self {
            kind: MatrixRaftWalHandleKind::File(wal),
        }
    }

    pub fn custom(wal: Box<dyn MatrixRaftWalBackend>) -> Self {
        Self {
            kind: MatrixRaftWalHandleKind::Custom(wal),
        }
    }

    fn backend(&self) -> &dyn MatrixRaftWalBackend {
        match &self.kind {
            MatrixRaftWalHandleKind::File(wal) => wal,
            MatrixRaftWalHandleKind::Custom(wal) => wal.as_ref(),
        }
    }

    fn backend_mut(&mut self) -> &mut dyn MatrixRaftWalBackend {
        match &mut self.kind {
            MatrixRaftWalHandleKind::File(wal) => wal,
            MatrixRaftWalHandleKind::Custom(wal) => wal.as_mut(),
        }
    }

    fn active_coverage(&self) -> Option<(LogIndex, LogIndex, Term)> {
        self.backend().active_coverage()
    }

    fn append_record(&mut self, record: WalRecord) -> Result<(), RaftError> {
        self.backend_mut().append_record(record)
    }

    fn compact_through_with_fence(
        &mut self,
        log_index: LogIndex,
        fence: &StorageApplyFence,
    ) -> Result<WalCompactionReport, RaftError> {
        self.backend_mut()
            .compact_through_with_fence(log_index, fence)
    }

    fn status(&self) -> WalLifecycleStatus {
        self.backend().status()
    }

    fn release_idle_segment_descriptor(&mut self) -> bool {
        self.backend_mut().release_idle_segment_descriptor()
    }
}

impl MatrixRaftWalBackend for PersistentRaftWal {
    fn read_log_entries(&self, from: LogIndex, to: LogIndex, limit_bytes: usize) -> Result<Vec<LogEntry>, RaftError> {
        PersistentRaftWal::read_log_entries(self, from, to, limit_bytes)
    }
    fn has_reclaimable_segments(&self, log_index: LogIndex) -> bool {
        let removable = self.segments.len().saturating_sub(self.options.min_keep_segments);
        self.segments.iter().take(removable)
            .any(|segment| segment.last_index > 0 && segment.last_index <= log_index)
    }

    fn active_coverage(&self) -> Option<(LogIndex, LogIndex, Term)> {
        PersistentRaftWal::active_coverage(self)
    }

    fn append_record(&mut self, record: WalRecord) -> Result<(), RaftError> {
        let mut record = Some(record);
        self.append_built_without_report(|_| {
            record.take().ok_or_else(|| {
                RaftError::Storage("WAL append requested its record more than once".to_string())
            })
        })
    }

    fn compact_through_with_fence(
        &mut self,
        log_index: LogIndex,
        fence: &StorageApplyFence,
    ) -> Result<WalCompactionReport, RaftError> {
        PersistentRaftWal::compact_through_with_fence(self, log_index, fence)
    }

    fn status(&self) -> WalLifecycleStatus {
        PersistentRaftWal::status(self)
    }

    fn release_idle_segment_descriptor(&mut self) -> bool {
        PersistentRaftWal::release_idle_segment_descriptor(self)
    }
}

#[derive(Debug, Clone)]
pub struct MatrixRaftWalOpenOptions {
    pub group_id: GroupId,
    pub node_id: NodeId,
    pub wal: PersistentRaftWalOptions,
}

/// A storage provider shared by all replicas assigned to one node creator.
pub trait MatrixRaftWalStorage: Send + Sync {
    fn open(
        &self,
        options: MatrixRaftWalOpenOptions,
    ) -> Result<(MatrixRaftWalHandle, WalRecoveryReport), RaftError>;
}

/// Limits for one provider-owned atomic WAL commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MatrixRaftWalBatchOptions {
    pub max_records: usize,
    pub max_bytes: usize,
    pub queue_depth: usize,
    pub max_wait: Duration,
}

impl Default for MatrixRaftWalBatchOptions {
    fn default() -> Self {
        Self {
            max_records: 256,
            max_bytes: 64 * 1024,
            queue_depth: 1_024,
            max_wait: Duration::from_micros(200),
        }
    }
}

impl MatrixRaftWalBatchOptions {
    fn validate(self) -> Result<Self, RaftError> {
        if self.max_records == 0 {
            return Err(RaftError::InvalidRequest(
                "WAL batch max_records must be greater than zero".to_string(),
            ));
        }
        if self.max_bytes == 0 {
            return Err(RaftError::InvalidRequest(
                "WAL batch max_bytes must be greater than zero".to_string(),
            ));
        }
        if self.queue_depth == 0 {
            return Err(RaftError::InvalidRequest(
                "WAL batch queue_depth must be greater than zero".to_string(),
            ));
        }
        Ok(self)
    }
}

/// One complete record in a shared provider commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatrixRaftWalBatchRecord {
    pub record: WalRecord,
}

impl MatrixRaftWalBatchRecord {
    pub fn new(record: WalRecord) -> Self {
        Self { record }
    }

    pub fn group_id(&self) -> GroupId {
        self.record.group_id
    }

    pub fn node_id(&self) -> NodeId {
        self.record.node_id
    }
}

/// Commits records from several replicas as one durable storage operation.
///
/// Returning `Ok` promises that every record is durable. Returning an error
/// fails every waiting submitter; a sink must not report partial success.
pub trait MatrixRaftWalBatchSink: Send + Sync + 'static {
    fn commit(&self, records: &[MatrixRaftWalBatchRecord]) -> Result<(), RaftError>;
}

struct MatrixRaftWalBatchRequest {
    record: MatrixRaftWalBatchRecord,
    bytes: usize,
    reply: mpsc::SyncSender<Result<(), RaftError>>,
}

struct MatrixRaftWalBatchCoordinatorInner {
    sender: mpsc::SyncSender<Option<MatrixRaftWalBatchRequest>>,
    worker: Mutex<Option<thread::JoinHandle<()>>>,
}

impl Drop for MatrixRaftWalBatchCoordinatorInner {
    fn drop(&mut self) {
        let _ = self.sender.send(None);
        if let Ok(worker) = self.worker.get_mut() {
            if let Some(worker) = worker.take() {
                let _ = worker.join();
            }
        }
    }
}

/// Bounded shared commit coordinator for provider-backed WAL handles.
///
/// Each submitter blocks until its batch has committed. Concurrent runtime
/// workers can therefore combine records from different groups without
/// acknowledging any group before the provider's atomic commit succeeds.
#[derive(Clone)]
pub struct MatrixRaftWalBatchCoordinator {
    inner: Arc<MatrixRaftWalBatchCoordinatorInner>,
}

impl std::fmt::Debug for MatrixRaftWalBatchCoordinator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("MatrixRaftWalBatchCoordinator")
            .finish_non_exhaustive()
    }
}

impl MatrixRaftWalBatchCoordinator {
    pub fn start(
        options: MatrixRaftWalBatchOptions,
        sink: Arc<dyn MatrixRaftWalBatchSink>,
    ) -> Result<Self, RaftError> {
        let options = options.validate()?;
        let (sender, receiver) = mpsc::sync_channel(options.queue_depth);
        let worker = thread::Builder::new()
            .name("matrixraft-wal-batch".to_string())
            .spawn(move || matrixraft_wal_batch_loop(options, sink, receiver))
            .map_err(|error| {
                RaftError::Transport(format!("failed to spawn WAL batch worker: {error}"))
            })?;
        Ok(Self {
            inner: Arc::new(MatrixRaftWalBatchCoordinatorInner {
                sender,
                worker: Mutex::new(Some(worker)),
            }),
        })
    }

    pub fn submit(&self, record: WalRecord) -> Result<(), RaftError> {
        let bytes = crate::wal_binary::framed_record_len(&record)?;
        let (reply, result) = mpsc::sync_channel(1);
        self.inner
            .sender
            .send(Some(MatrixRaftWalBatchRequest {
                record: MatrixRaftWalBatchRecord::new(record),
                bytes,
                reply,
            }))
            .map_err(|_| RaftError::Storage("WAL batch worker is unavailable".to_string()))?;
        result
            .recv()
            .map_err(|_| RaftError::Storage("WAL batch worker stopped before commit".to_string()))?
    }
}

fn matrixraft_wal_batch_loop(
    options: MatrixRaftWalBatchOptions,
    sink: Arc<dyn MatrixRaftWalBatchSink>,
    receiver: mpsc::Receiver<Option<MatrixRaftWalBatchRequest>>,
) {
    let mut pending = None;
    let mut stopping = false;
    let mut records = Vec::with_capacity(options.max_records);
    let mut replies = Vec::with_capacity(options.max_records);
    while !stopping {
        let first = match pending.take() {
            Some(request) => request,
            None => match receiver.recv() {
                Ok(Some(request)) => request,
                Ok(None) | Err(_) => break,
            },
        };
        let mut bytes = first.bytes;
        records.push(first.record);
        replies.push(first.reply);
        let started = Instant::now();

        while records.len() < options.max_records && bytes < options.max_bytes {
            let next = if options.max_wait.is_zero() {
                match receiver.try_recv() {
                    Ok(command) => Ok(command),
                    Err(mpsc::TryRecvError::Empty) => break,
                    Err(mpsc::TryRecvError::Disconnected) => {
                        stopping = true;
                        break;
                    }
                }
            } else {
                let elapsed = started.elapsed();
                if elapsed >= options.max_wait {
                    break;
                }
                receiver
                    .recv_timeout(options.max_wait.saturating_sub(elapsed))
                    .map_err(|error| match error {
                        mpsc::RecvTimeoutError::Timeout => mpsc::TryRecvError::Empty,
                        mpsc::RecvTimeoutError::Disconnected => mpsc::TryRecvError::Disconnected,
                    })
            };
            match next {
                Ok(Some(request)) => {
                    if bytes.saturating_add(request.bytes) > options.max_bytes {
                        pending = Some(request);
                        break;
                    }
                    bytes = bytes.saturating_add(request.bytes);
                    records.push(request.record);
                    replies.push(request.reply);
                }
                Ok(None) => {
                    stopping = true;
                    break;
                }
                Err(mpsc::TryRecvError::Empty) => break,
                Err(mpsc::TryRecvError::Disconnected) => {
                    stopping = true;
                    break;
                }
            }
        }

        let committed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            sink.commit(&records)
        }))
        .unwrap_or_else(|_| Err(RaftError::Storage("WAL batch sink panicked".to_string())));
        records.clear();
        for reply in replies.drain(..) {
            let _ = reply.send(committed.clone());
        }
    }
}

/// The built-in segmented file storage provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct MatrixRaftFileWalStorage;

impl MatrixRaftWalStorage for MatrixRaftFileWalStorage {
    fn open(
        &self,
        options: MatrixRaftWalOpenOptions,
    ) -> Result<(MatrixRaftWalHandle, WalRecoveryReport), RaftError> {
        let (wal, report) = PersistentRaftWal::open_recovered(options.wal)?;
        Ok((MatrixRaftWalHandle::file(wal), report))
    }
}

fn whole_record(record: &WalRecord) -> WalRecord {
    let mut whole = record.clone();
    whole.entries_are_delta = false;
    whole.checksum = matrixraft_wal_checksum(&whole);
    whole
}

fn with_encoded_wal_record<T>(
    record: &WalRecord,
    use_encoded: impl FnOnce(&[u8]) -> Result<T, RaftError>,
) -> Result<T, RaftError> {
    WAL_ENCODE_SCRATCH.with(|scratch| {
        let mut scratch = scratch.borrow_mut();
        crate::wal_binary::encode_framed_into(record, &mut scratch)?;
        let result = use_encoded(&scratch);
        if scratch.capacity() > MAX_RETAINED_WAL_ENCODE_BYTES {
            *scratch = Vec::new();
        }
        result
    })
}

/// Every whole record a segment file holds, without repairing it.
///
/// Deliberately not the recovery reader. That one truncates a torn tail as it
/// goes, because a WAL being opened has to end in a state it can keep appending
/// to -- an inspector has to leave the file exactly as it found it. This stops
/// at the first frame that is not whole and reports what came before it.
///
/// Reads either shape: a framed segment, or a newline-delimited one written
/// before the frame existed.
pub fn matrixraft_read_wal_segment_file(path: &Path) -> Result<Vec<WalRecord>, RaftError> {
    let bytes = fs::read(path).map_err(|err| wal_file_error("failed to read WAL segment", &err))?;
    decode_wal_segment_records(&bytes)
}

fn decode_wal_segment_records(bytes: &[u8]) -> Result<Vec<WalRecord>, RaftError> {
    let mut records = Vec::new();
    let Some(digest_kind) = crate::wal_binary::FrameDigest::from_segment(bytes) else {
        for line in bytes.split(|byte| *byte == b'\n') {
            if line.is_empty() {
                continue;
            }
            let Ok(record) = serde_json::from_slice::<WalRecord>(line) else {
                break;
            };
            records.push(record);
        }
        return Ok(records);
    };
    let mut offset = crate::wal_binary::SEGMENT_MAGIC.len();
    while offset < bytes.len() {
        match crate::wal_binary::decode_framed(&bytes[offset..], digest_kind)? {
            Some((record, used)) => {
                offset += used;
                records.push(record);
            }
            None => break,
        }
    }
    Ok(records)
}

/// Reads a segment through the descriptor the writer already owns, without
/// moving its append cursor or consuming another descriptor.
fn read_open_wal_segment(file: &File) -> std::io::Result<Vec<u8>> {
    let len = file.metadata()?.len() as usize;
    let mut bytes = vec![0; len];
    #[cfg(unix)]
    {
        use std::os::unix::fs::FileExt;
        file.read_exact_at(&mut bytes, 0)?;
        Ok(bytes)
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileExt;
        let mut offset = 0;
        while offset < bytes.len() {
            let read = file.seek_read(&mut bytes[offset..], offset as u64)?;
            if read == 0 {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "WAL segment shortened during positional read",
                ));
            }
            offset += read;
        }
        Ok(bytes)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = bytes;
        Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "positional WAL reads are unsupported on this platform",
        ))
    }
}

/// Replaces a segment file with these records, framed.
///
/// The counterpart of [`matrixraft_read_wal_segment_file`], for a caller that
/// has read a segment, changed something, and wants it back on disk in the
/// shape the WAL reads.
pub fn matrixraft_write_wal_segment_file(
    path: &Path,
    records: &[WalRecord],
) -> Result<(), RaftError> {
    let mut file =
        File::create(path).map_err(|err| wal_file_error("failed to create WAL segment", &err))?;
    file.write_all(crate::wal_binary::SEGMENT_MAGIC)
        .map_err(|err| wal_file_error("failed to write WAL segment", &err))?;
    for record in records {
        let encoded = crate::wal_binary::encode_framed(record)?;
        file.write_all(&encoded)
            .map_err(|err| wal_file_error("failed to write WAL segment", &err))?;
    }
    file.sync_data()
        .map_err(|err| wal_file_error("failed to fsync WAL segment", &err))
}

fn wal_segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!("{segment_id:020}.wal"))
}

fn wal_record_index(record: &WalRecord) -> LogIndex {
    record
        .hard_state
        .committed
        .as_ref()
        .map(|log_id| log_id.index)
        .or_else(|| record.entries.last().map(|entry| entry.log_id.index))
        .unwrap_or_default()
}

fn wal_retained_range(segments: &[WalSegment]) -> LogRetainedRange {
    LogRetainedRange {
        first_log_index: segments
            .iter()
            .find(|segment| segment.first_index > 0)
            .map(|segment| segment.first_index)
            .unwrap_or_default(),
        last_log_index: segments
            .iter()
            .rev()
            .find(|segment| segment.last_index > 0)
            .map(|segment| segment.last_index)
            .unwrap_or_default(),
        first_segment_id: segments
            .first()
            .map(|segment| segment.segment_id)
            .unwrap_or(0),
        last_segment_id: segments
            .last()
            .map(|segment| segment.segment_id)
            .unwrap_or(0),
        record_count: segments.iter().map(|segment| segment.record_count).sum(),
    }
}

fn wal_segment_index(dir: &Path, segments: &[WalSegment]) -> Vec<WalSegmentIndex> {
    segments
        .iter()
        .map(|segment| WalSegmentIndex {
            segment_id: segment.segment_id,
            first_log_index: segment.first_index,
            last_log_index: segment.last_index,
            record_count: segment.record_count,
            sealed: segment.sealed,
            bytes: fs::metadata(wal_segment_path(dir, segment.segment_id))
                .map(|metadata| metadata.len())
                .unwrap_or_default(),
        })
        .collect()
}

/// Turns a WAL file error into a `RaftError`, saying what descriptor
/// exhaustion means to a store that hosts many groups.
///
/// Every group holds its WAL directory lock open, and an active group also
/// holds its segment, so a process meets `EMFILE` on an ordinary open once it
/// passes `RLIMIT_NOFILE`. The OS message -- "Too many open files" -- is true and
/// unhelpful: it names the symptom, on whichever group happened to be the one
/// over the line, and says nothing about the group count being the cause.
/// Measured before this existed: 300 groups under a 150-descriptor limit fail
/// with `failed to read WAL directory: Too many open files (os error 24)`,
/// which is all a host was given.
///
/// Nothing is read from `/proc` to enrich it. The soft limit and the current
/// descriptor count both sit behind an `open`, so the clause that would want
/// them is exactly the one that could never obtain them.
fn wal_file_error(context: &str, err: &std::io::Error) -> RaftError {
    // EMFILE (this process is out of descriptors) and ENFILE (the host is).
    // Matched on the raw code because `io::ErrorKind` has no stable variant
    // for either.
    if !matches!(err.raw_os_error(), Some(23) | Some(24)) {
        return RaftError::Storage(format!("{context}: {err}"));
    }
    RaftError::Storage(format!(
        "{context}: {err}. Every raft group holds its own WAL open -- its active \
         segment and its directory lock -- so this process pays about two file \
         descriptors per group: raise RLIMIT_NOFILE above twice the number of \
         groups it hosts."
    ))
}

#[cfg(test)]
mod wal_file_error_tests {
    // This file is `include!`d into the crate root, so it carries no imports of
    // its own: the names it uses are the including file's. A nested module is
    // the one place that stops being true.
    use super::RaftError;

    #[test]
    fn an_ordinary_io_error_keeps_its_own_message() {
        let err = std::io::Error::new(std::io::ErrorKind::NotFound, "no such file");
        let RaftError::Storage(message) = super::wal_file_error("failed to open WAL segment", &err)
        else {
            panic!("expected a storage error");
        };
        assert_eq!(message, "failed to open WAL segment: no such file");
        // The explanation is for descriptor exhaustion only. Without this the
        // integration test would pass against a suffix glued on every error.
        assert!(
            !message.contains("file descriptor per group"),
            "an unrelated error was given the descriptor explanation: {message}"
        );
    }

    #[test]
    fn descriptor_exhaustion_names_the_group_count_as_the_cause() {
        for code in [23, 24] {
            let err = std::io::Error::from_raw_os_error(code);
            let RaftError::Storage(message) =
                super::wal_file_error("failed to read WAL directory", &err)
            else {
                panic!("expected a storage error");
            };
            assert!(
                message.starts_with("failed to read WAL directory: "),
                "os error {code} lost its context: {message}"
            );
            assert!(
                message.contains("two file descriptors per group"),
                "os error {code} was not explained: {message}"
            );
            assert!(
                message.contains("RLIMIT_NOFILE"),
                "os error {code} does not name the knob: {message}"
            );
            // A host reads this. It shipped with ten literal spaces in the
            // middle of it, because the line continuations in the format
            // string were eaten before they reached the source -- and every
            // assertion above passed anyway, since each only asks whether a
            // phrase is present.
            assert!(
                !message.contains("  "),
                "the message has a run of spaces in it: {message:?}"
            );
        }
    }
}

#[cfg(test)]
mod wal_resident_record_tests {
    use super::{
        matrixraft_wal_checksum, ApplySnapshotFence, HardState, LogEntry, LogId, Membership,
        PersistentRaftWal, PersistentRaftWalOptions, WalRecord,
    };
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    fn test_dir() -> PathBuf {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        std::env::temp_dir().join(format!(
            "matrixraft-wal-resident-records-{}-{nonce}",
            std::process::id()
        ))
    }

    fn record(index: u64) -> WalRecord {
        let log_id = LogId { term: 1, index };
        let mut record = WalRecord {
            group_id: 9,
            node_id: 1,
            hard_state: HardState {
                current_term: 1,
                voted_for: Some(1),
                committed: Some(log_id.clone()),
            },
            membership: Membership {
                group_id: 9,
                voters: vec![1, 2, 3],
                learners: Vec::new(),
                witnesses: Vec::new(),
                epoch: 1,
            },
            entries: (1..=index)
                .map(|entry_index| LogEntry {
                    log_id: LogId {
                        term: 1,
                        index: entry_index,
                    },
                    payload: vec![entry_index as u8; 256],
                    is_command: false,
                })
                .collect(),
            entries_are_delta: false,
            installed_snapshot: None,
            apply_snapshot_fence: ApplySnapshotFence {
                applied_index: index,
                commit_index: index,
                installed_snapshot_index: 0,
                first_retained_log_index: 1,
            },
            checksum: String::new(),
        };
        record.checksum = matrixraft_wal_checksum(&record);
        record
    }

    #[test]
    fn persistent_segments_read_decoded_records_lazily() {
        let dir = test_dir();
        let options = PersistentRaftWalOptions {
            dir: dir.clone(),
            max_records_per_segment: 2,
            max_segment_bytes: 64 * 1024 * 1024,
            min_keep_segments: 2,
            fsync_on_append: false,
        };
        let mut wal = PersistentRaftWal::open(options.clone()).expect("open WAL");
        for index in 1..=5 {
            wal.append_with_report(record(index)).expect("append record");
        }

        assert_eq!(
            wal.segments
                .iter()
                .map(|segment| segment.record_count)
                .sum::<u64>(),
            5
        );
        assert!(
            wal.segments
                .iter()
                .all(|segment| segment.records.is_empty()),
            "successful appends retained decoded records"
        );
        assert_eq!(wal.records().len(), 5);
        assert_eq!(
            wal.latest_record()
                .expect("latest record")
                .entries
                .len(),
            5
        );
        drop(wal);

        let reopened = PersistentRaftWal::open(options).expect("reopen WAL");
        assert!(
            reopened
                .segments
                .iter()
                .all(|segment| segment.records.is_empty()),
            "open retained decoded records"
        );
        assert_eq!(reopened.records().len(), 5);
        drop(reopened);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn idle_wal_keeps_one_segment_slot_on_open_and_reopen() {
        let dir = test_dir();
        let options = PersistentRaftWalOptions {
            dir: dir.clone(),
            max_records_per_segment: 1_000,
            max_segment_bytes: 64 * 1024 * 1024,
            min_keep_segments: 2,
            fsync_on_append: false,
        };

        let wal = PersistentRaftWal::open(options.clone()).expect("open fresh WAL");
        assert_eq!(wal.segments.len(), 1);
        assert_eq!(wal.segments.capacity(), 1);
        drop(wal);

        let reopened = PersistentRaftWal::open(options).expect("reopen idle WAL");
        assert_eq!(reopened.segments.len(), 1);
        assert_eq!(reopened.segments.capacity(), 1);
        drop(reopened);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn idle_wal_materializes_activity_only_when_a_default_changes() {
        let dir = test_dir();
        let mut wal = PersistentRaftWal::open(PersistentRaftWalOptions {
            dir: dir.clone(),
            max_records_per_segment: 1_000,
            max_segment_bytes: 64 * 1024 * 1024,
            min_keep_segments: 2,
            fsync_on_append: false,
        })
        .expect("open fresh WAL");

        assert!(wal.activity.is_none());
        let status = wal.status();
        assert_eq!(status.fsync_count, 0);
        assert_eq!(status.slow_fsync_threshold_ms, 10);
        assert_eq!(status.released_segment_count, 0);

        wal.set_slow_fsync_threshold_ms(10);
        assert!(wal.activity.is_none());

        wal.set_slow_fsync_threshold_ms(25);
        assert_eq!(
            wal.activity
                .as_ref()
                .map(|activity| activity.slow_fsync_threshold_ms),
            Some(25)
        );
        assert_eq!(wal.status().slow_fsync_threshold_ms, 25);

        drop(wal);
        let _ = std::fs::remove_dir_all(dir);
    }
}

/// The newline-delimited reader, kept for segments written before the frame.
fn read_legacy_json_segment(
    path: &Path,
    bytes: &[u8],
) -> Result<(Vec<WalRecord>, bool), RaftError> {
    let mut records = Vec::new();
    let mut valid_end_offset = 0u64;
    let mut current_offset = 0u64;
    let mut truncated = false;
    for line in bytes.split(|byte| *byte == b'\n') {
        current_offset += line.len() as u64 + 1;
        if line.is_empty() {
            valid_end_offset = current_offset;
            continue;
        }
        let Ok(record) = serde_json::from_slice::<WalRecord>(line) else {
            truncated = true;
            break;
        };
        if !matrixraft_wal_checksum_valid(&record) {
            truncated = true;
            break;
        }
        valid_end_offset = current_offset;
        records.push(record);
    }
    if truncated {
        truncate_wal_segment(path, valid_end_offset)?;
    }
    Ok((records, truncated))
}

fn truncate_wal_segment(path: &Path, valid_end_offset: u64) -> Result<(), RaftError> {
    let file = OpenOptions::new()
        .write(true)
        .open(path)
        .map_err(|err| wal_file_error("failed to reopen WAL segment", &err))?;
    file.set_len(valid_end_offset)
        .map_err(|err| RaftError::Storage(format!("failed to truncate WAL segment: {err}")))?;
    file.sync_data()
        .map_err(|err| RaftError::Storage(format!("failed to fsync truncated WAL: {err}")))
}

/// Opens the active segment for appending frames, converting it first if it was
/// written as JSON by an earlier build.
///
/// The conversion is what keeps a file from ever holding both shapes. Only the
/// active segment is ever appended to, so converting it here is enough: a
/// sealed legacy segment stays readable through the legacy arm and is rewritten
/// in the new shape the next time compaction touches it.
fn open_segment_for_append(dir: &Path, segment_id: u64) -> Result<File, RaftError> {
    let path = wal_segment_path(dir, segment_id);
    let existing = fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0);
    if existing > 0 {
        let current = fs::read(&path)
            .map(|bytes| bytes.starts_with(crate::wal_binary::SEGMENT_MAGIC))
            .unwrap_or(false);
        if !current {
            // Whatever shape it is in -- JSON from before the frame, or a frame
            // with the older digest -- read it with the reader that recognises
            // all of them and write it back in the current one.
            //
            // Reading it as JSON unconditionally, which is what this did while
            // there was only one framed shape, would parse a framed segment as
            // zero records and rewrite the file empty. That is silent data
            // loss, and it is the whole reason the magic carries a version.
            let records = matrixraft_read_wal_segment_file(&path)?;
            let converted = WalSegment {
                segment_id,
                first_index: records.first().map(wal_record_index).unwrap_or_default(),
                last_index: records.last().map(wal_record_index).unwrap_or_default(),
                record_count: records.len() as u64,
                records,
                sealed: false,
            };
            write_wal_segment_file(dir, &converted)?;
        }
    }
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .read(true)
        .open(&path)
        .map_err(|err| wal_file_error("failed to open WAL segment", &err))?;
    if fs::metadata(&path).map(|meta| meta.len()).unwrap_or(0) == 0 {
        file.write_all(crate::wal_binary::SEGMENT_MAGIC)
            .and_then(|_| file.flush())
            .map_err(|err| RaftError::Storage(format!("failed to write WAL magic: {err}")))?;
    }
    Ok(file)
}

fn write_wal_segment_file(dir: &Path, segment: &WalSegment) -> Result<(), RaftError> {
    let mut file = File::create(wal_segment_path(dir, segment.segment_id))
        .map_err(|err| wal_file_error("failed to create WAL segment", &err))?;
    // The magic goes down even for a segment with no records: it is what tells a
    // later reader this file is framed rather than newline-delimited, and an
    // empty file would otherwise be indistinguishable from a legacy one.
    file.write_all(crate::wal_binary::SEGMENT_MAGIC)
        .map_err(|err| RaftError::Storage(format!("failed to write WAL segment: {err}")))?;
    for record in &segment.records {
        let encoded = crate::wal_binary::encode_framed(record)?;
        file.write_all(&encoded)
            .map_err(|err| RaftError::Storage(format!("failed to write WAL segment: {err}")))?;
    }
    if segment.records.is_empty() {
        // Nothing durable to protect, so no fsync. An empty segment is written
        // exactly once per WAL, when it is first opened, which makes this an
        // fsync paid once per group at creation for zero records -- and
        // creating the groups is already the larger half of bringing a store
        // up. A crash before the first append leaves either no file, which
        // `open` writes again, or an empty one, which is what this call would
        // have made durable. Either way the next open is in the same state.
        //
        // Not a weakening of the append path: `fsync_on_append` still fsyncs
        // every record, and every other caller of this function passes a
        // segment that has records in it.
        return Ok(());
    }
    file.sync_data()
        .map_err(|err| wal_file_error("failed to fsync WAL segment", &err))
}

fn read_wal_segments_from_dir(dir: &Path) -> Result<(Vec<WalSegment>, bool), RaftError> {
    let mut files = fs::read_dir(dir)
        .map_err(|err| wal_file_error("failed to read WAL directory", &err))?
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let path = entry.path();
            let segment_id = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.parse::<u64>().ok())?;
            (path.extension().and_then(|ext| ext.to_str()) == Some("wal"))
                .then_some((segment_id, path))
        })
        .collect::<Vec<_>>();
    files.sort_by_key(|(segment_id, _)| *segment_id);

    // A fresh or one-segment WAL is the common idle-group shape. Starting from
    // an empty vector makes the first push reserve four 64-byte segment slots,
    // so every such group retains three unused slots. Size this directory's
    // index from what the scan found, keeping one slot for the fresh-WAL push.
    let mut segments = Vec::with_capacity(files.len().max(1));
    let mut truncated_corrupt_tail = false;
    let last_file_index = files.len().saturating_sub(1);
    for (file_position, (segment_id, path)) in files.into_iter().enumerate() {
        let (records, truncated, _legacy) = read_wal_segment_file(&path)?;
        truncated_corrupt_tail |= truncated;
        let first_index = records.first().map(wal_record_index).unwrap_or_default();
        let last_index = records.last().map(wal_record_index).unwrap_or_default();
        segments.push(WalSegment {
            segment_id,
            first_index,
            last_index,
            record_count: records.len() as u64,
            records,
            sealed: file_position != last_file_index,
        });
    }
    Ok((segments, truncated_corrupt_tail))
}

/// Reads a segment, framed or newline-delimited.
///
/// A segment written by this build starts with `crate::wal_binary::SEGMENT_MAGIC`; one written
/// before it starts with `{`, because it is a JSON object per line. Those are
/// the only two shapes, and the first byte separates them -- which is why the
/// magic is chosen not to be `{`.
///
/// The legacy arm exists so a WAL already on disk still recovers. It is a read
/// path only: nothing appends a frame to a newline-delimited file, because the
/// active segment is converted before the first append reaches it.
fn read_wal_segment_file(path: &Path) -> Result<(Vec<WalRecord>, bool, bool), RaftError> {
    let bytes = fs::read(path).map_err(|err| wal_file_error("failed to open WAL segment", &err))?;
    let Some(digest_kind) = crate::wal_binary::FrameDigest::from_segment(&bytes) else {
        let (records, truncated) = read_legacy_json_segment(path, &bytes)?;
        return Ok((records, truncated, true));
    };
    // A framed segment in the older shape is reported as legacy for the same
    // reason a JSON one is: it reads correctly, and it has to be rewritten
    // before anything is appended, so that no file ever holds two shapes.
    let outdated = digest_kind != crate::wal_binary::FrameDigest::Crc32c;

    let mut records = Vec::new();
    let mut offset = crate::wal_binary::SEGMENT_MAGIC.len();
    let mut valid_end_offset = offset as u64;
    let mut truncated = false;
    while offset < bytes.len() {
        match crate::wal_binary::decode_framed(&bytes[offset..], digest_kind)? {
            Some((record, used)) => {
                if !matrixraft_wal_checksum_valid(&record) {
                    truncated = true;
                    break;
                }
                offset += used;
                valid_end_offset = offset as u64;
                records.push(record);
            }
            // An incomplete or shredded frame is a torn tail: keep what came
            // before it and cut the file back to the last whole record, which
            // is the answer the newline reader gave for a half-written line.
            None => {
                truncated = true;
                break;
            }
        }
    }
    if truncated {
        truncate_wal_segment(path, valid_end_offset)?;
    }
    Ok((records, truncated, outdated))
}
