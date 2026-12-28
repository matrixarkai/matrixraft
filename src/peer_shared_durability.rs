// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI

use super::storage_error;
use crate::RaftError;
use std::{
    fs::File,
    os::unix::fs::MetadataExt,
    path::Path,
    sync::{
        atomic::{AtomicU64, Ordering},
        Condvar, Mutex,
    },
    time::Duration,
};

type BarrierResult = Result<(), rustix::io::Errno>;

#[derive(Default)]
struct Batch {
    participants: usize,
    completed: u64,
    failure: Option<rustix::io::Errno>,
}

/// Coalesces concurrent peer WAL barriers on one Linux filesystem.
///
/// Batches of multiple writers use one filesystem-wide `syncfs`. A lone
/// writer syncs its WAL file. Use a dedicated, local WAL
/// filesystem to avoid flushing unrelated writes. The window bounds how long
/// the first caller waits to collect peers, excluding scheduling and I/O time.
pub struct SharedWalDurability {
    filesystem: File,
    device: u64,
    window: Duration,
    max_batch: usize,
    batch: Mutex<Batch>,
    ready: Condvar,
    barriers: AtomicU64,
    #[cfg(test)]
    fail_sync: std::sync::atomic::AtomicBool,
}

impl SharedWalDurability {
    /// Open a coordinator for the filesystem containing `wal_directory`.
    pub fn new(
        wal_directory: &Path,
        window: Duration,
        max_batch: usize,
    ) -> Result<Self, RaftError> {
        if max_batch == 0 {
            return Err(super::invalid(
                "shared WAL durability batch must be nonzero",
            ));
        }
        let filesystem = File::open(wal_directory).map_err(storage_error)?;
        let metadata = filesystem.metadata().map_err(storage_error)?;
        if !metadata.is_dir() {
            return Err(super::invalid("shared WAL durability requires a directory"));
        }
        Ok(Self {
            filesystem,
            device: metadata.dev(),
            window,
            max_batch,
            batch: Mutex::default(),
            ready: Condvar::new(),
            barriers: AtomicU64::new(0),
            #[cfg(test)]
            fail_sync: std::sync::atomic::AtomicBool::new(false),
        })
    }

    /// Number of file and filesystem sync attempts issued by this coordinator.
    pub fn barriers(&self) -> u64 {
        self.barriers.load(Ordering::Relaxed)
    }

    pub(super) fn check_device(&self, device: u64) -> Result<(), RaftError> {
        if device != self.device {
            return Err(super::invalid("peer WAL is on a different filesystem"));
        }
        Ok(())
    }

    pub(super) fn sync(&self, wal: &File) -> Result<(), RaftError> {
        self.sync_with(|participants| self.flush((participants == 1).then_some(wal)))
    }

    pub(super) fn sync_filesystem(&self) -> Result<(), RaftError> {
        self.sync_with(|_| self.flush(None))
    }

    pub(super) fn sync_staged(&self, single_wal: Option<&File>) -> Result<(), RaftError> {
        let batch = self.batch.lock().map_err(storage_error)?;
        let mut batch = self
            .ready
            .wait_while(batch, |batch| batch.participants != 0)
            .map_err(storage_error)?;
        if let Some(error) = batch.failure {
            return Err(storage_error(error));
        }
        self.barriers.fetch_add(1, Ordering::Relaxed);
        let result = self.flush(single_wal);
        batch.failure = result.err();
        result.map_err(storage_error)
    }

    fn flush(&self, single_wal: Option<&File>) -> BarrierResult {
        #[cfg(test)]
        if self.fail_sync.load(Ordering::Relaxed) {
            return Err(rustix::io::Errno::IO);
        }
        match single_wal {
            Some(wal) => rustix::fs::fsync(wal),
            None => rustix::fs::syncfs(&self.filesystem),
        }
    }

    pub(super) fn capacity(&self) -> usize {
        self.max_batch
    }

    #[cfg(test)]
    pub(super) fn fail_sync_for_test(&self) {
        self.fail_sync.store(true, Ordering::Relaxed);
    }

    fn sync_with(&self, flush: impl FnOnce(usize) -> BarrierResult) -> Result<(), RaftError> {
        let batch = self.batch.lock().map_err(storage_error)?;
        let mut batch = self
            .ready
            .wait_while(batch, |batch| batch.participants == self.max_batch)
            .map_err(storage_error)?;
        if let Some(error) = batch.failure {
            return Err(storage_error(error));
        }
        if batch.participants != 0 {
            let previous = batch.completed;
            batch.participants += 1;
            if batch.participants == self.max_batch {
                self.ready.notify_all();
            }
            let batch = self
                .ready
                .wait_while(batch, |batch| {
                    batch.completed == previous && batch.failure.is_none()
                })
                .map_err(storage_error)?;
            // A later batch can fail before this waiter reacquires the lock.
            // A completed batch remains successful in that case.
            return if batch.completed != previous {
                Ok(())
            } else {
                Err(storage_error(
                    batch.failure.expect("failed shared WAL barrier"),
                ))
            };
        }

        batch.participants = 1;
        let (mut batch, _) = self
            .ready
            .wait_timeout_while(batch, self.window, |batch| {
                batch.participants < self.max_batch
            })
            .map_err(storage_error)?;
        self.barriers.fetch_add(1, Ordering::Relaxed);
        let result = flush(batch.participants);
        match result {
            Ok(()) => batch.completed = batch.completed.wrapping_add(1),
            Err(error) => batch.failure = Some(error),
        }
        batch.participants = 0;
        self.ready.notify_all();
        result.map_err(storage_error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Barrier, thread};

    #[test]
    fn a_partial_batch_flushes_after_the_collection_window() {
        let directory = tempfile::tempdir().unwrap();
        let shared = SharedWalDurability::new(directory.path(), Duration::ZERO, 4).unwrap();
        shared
            .sync_with(|participants| {
                assert_eq!(participants, 1);
                Ok(())
            })
            .unwrap();
        assert_eq!(shared.barriers(), 1);
    }

    #[test]
    fn a_failed_barrier_fails_every_waiter_and_latches_the_error() {
        let directory = tempfile::tempdir().unwrap();
        let shared = SharedWalDurability::new(directory.path(), Duration::from_secs(5), 2).unwrap();
        let start = Barrier::new(2);
        let expected = storage_error(rustix::io::Errno::IO).to_string();
        thread::scope(|scope| {
            let callers = [0, 1].map(|_| {
                scope.spawn(|| {
                    start.wait();
                    shared.sync_with(|participants| {
                        assert_eq!(participants, 2);
                        Err(rustix::io::Errno::IO)
                    })
                })
            });
            for caller in callers {
                assert_eq!(caller.join().unwrap().unwrap_err().to_string(), expected);
            }
        });
        assert_eq!(
            shared
                .sync_with(|_| panic!("failed coordinator attempted another sync"))
                .unwrap_err()
                .to_string(),
            expected
        );
        assert_eq!(shared.barriers(), 1);
    }
}
