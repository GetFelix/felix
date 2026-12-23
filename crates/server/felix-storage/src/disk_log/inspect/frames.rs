//! A Raft shard's directory: its frame log, and the small files an open of
//! the copy reads beside it.

use std::path::Path;

use super::{Action, ShardReport, Startup};
use crate::disk_log::{VoteFile, carried_floor, durable_mark, engine_marker, producers};
use crate::encryption::Keyring;
use crate::error::{Corruption, CorruptionKind, CorruptionSite};
use crate::log::Index;
use crate::log::LogConfig;
use crate::raft_copy::{check_files, copy_file};
use crate::raft_log::frame_store::{FrameStoreConfig, epochs, saved_committed};
use crate::raft_log::{frame_log, missing_entries, purged_point, snapshot};
use crate::{Result, StorageError};

/// What the Raft copy in `dir` holds and what an open would do with it. A
/// sealed file whose key `config` does not hold is checked as far as it can
/// be and named in [`ShardReport::unchecked`].
///
/// # Errors
/// When a file does not read or decode, which an open refuses too, or when
/// the copy has no log.
pub(super) fn inspect(dir: &Path, label: &str, config: &LogConfig) -> Result<ShardReport> {
    engine_marker::refuse_record_raft_log(dir)?;
    engine_marker::claimed_for_raft(dir, label)?;
    let copy = copy_file::load(dir)?;
    let keyring = config.keyring();
    let keys = keyring.as_deref();
    if let Err(err) = Keyring::load(dir) {
        return Err(StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("the keyring in {} does not load: {err}", dir.display()),
        )));
    }
    let mut unchecked = Vec::new();
    check_files(dir)?;
    if keys.is_none() && producers::forgotten_sealed_in(dir)? {
        unchecked.push(producers::forgotten_file_name().to_string());
    } else {
        producers::load_forgotten(dir, keys)?;
    }
    if keys.is_none() && carried_floor::sealed_in(dir)? {
        unchecked.push(carried_floor::FILE_NAME.to_string());
    } else {
        carried_floor::load(dir, keys)?;
    }
    VoteFile::open(dir)?;
    saved_committed(dir)?;
    let frames = FrameStoreConfig::from(config).frames;
    let gaps = epochs(dir)?;
    let (mut report, next) = frame_log::examine(dir, label, &frames, gaps.clone())?;
    report.unchecked.append(&mut unchecked);
    if copy.is_some() && report.segments.is_empty() {
        return Err(StorageError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("{} holds a Raft copy whose log is gone", dir.display()),
        )));
    }
    // In the order opposite to a purge's, which stores the snapshot, then
    // the id, then removes segments: on a live volume one that runs meanwhile
    // leaves no hole here.
    let purged = purged_point(dir)?.map(|id| id.index);
    let snapshot = if keys.is_none() && snapshot::sealed_in(dir)? {
        report.unchecked.push(snapshot::FILE_NAME.to_string());
        // What it covers is not known, so only the log and the id are compared.
        purged
    } else {
        snapshot::read(dir, keys)?
            .and_then(|stored| stored.last)
            .map(|id| id.index)
    };
    // The frames open over a hole; the member that reads them does not.
    if !matches!(report.startup, Startup::Refuse(_))
        && let (Some(first), Some(next)) = (report.segments.first(), next)
        && let Some((needed, found)) =
            missing_entries(dir, (Index::new(first.id), next), purged, snapshot, &gaps)?
    {
        report.startup = Startup::Refuse(Corruption {
            kind: CorruptionKind::EntriesMissing {
                first: needed.get(),
                last: found.get() - 1,
            },
            site: CorruptionSite {
                shard: Some(label.to_owned()),
                segment: Some(first.id),
                position: Some(0),
            },
        });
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
