// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use super::*;
use std::time::Duration;

const MAX_GRANT: Duration = Duration::from_secs(1);

pub(super) struct Fence {
    deadline: Option<Duration>,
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
        Ok(Self { deadline })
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
