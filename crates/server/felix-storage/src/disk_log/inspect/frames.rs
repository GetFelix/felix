//! A Raft shard's directory: its frame log, and the small files an open of
//! the copy reads beside it.

use std::path::Path;

use super::{Action, ShardReport, Startup};
use crate::disk_log::{VoteFile, carried_floor, durable_mark, engine_marker};
use crate::log::LogConfig;
use crate::raft_copy::copy_file;
use crate::raft_log::frame_store::{FrameStoreConfig, epochs, saved_committed};
use crate::raft_log::{frame_log, purged_point, snapshot};
use crate::{Result, StorageError};

/// What the Raft copy in `dir` holds and what an open would do with it.
///
/// # Errors
/// When a file does not read or decode, which an open refuses too, or when
/// the copy has no log.
pub(super) fn inspect(dir: &Path, label: &str, config: &LogConfig) -> Result<ShardReport> {
    engine_marker::refuse_record_raft_log(dir)?;
    let copy = copy_file::load(dir)?;
    snapshot::read(dir)?;
    purged_point(dir)?;
    carried_floor::load(dir)?;
    VoteFile::open(dir)?;
    saved_committed(dir)?;
    let frames = FrameStoreConfig::from(config).frames;
    let mut report = frame_log::examine(dir, label, &frames, epochs(dir)?)?;
    if copy.is_some() && report.segments.is_empty() {
        return Err(StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} holds a Raft copy whose log is gone", dir.display()),
        )));
    }
    if copy.is_some() && durable_mark::left_poisoned(dir)? {
        report.actions = vec![Action::ReplaceCopy];
        if report.startup == Startup::Clean {
            report.startup = Startup::Repair;
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests;
