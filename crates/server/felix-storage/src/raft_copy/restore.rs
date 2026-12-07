//! Cutting a stopped Raft copy back to a backup point, for `felix-broker
//! restore-point`.
//!
//! The point is one past the furthest entry the leader acknowledged, which
//! can be past its commit index while a write answered on a written
//! majority or the lease waits for its commit, and past what this copy
//! saved as committed. After the cut the copy ends at the point and saves
//! it as committed, since the operator chose to restore that state, so a
//! re-form reads the point as the end the copy vouches for. See
//! `docs/per-shard-raft.md`, "Restoring at a backup point".

use std::io;
use std::path::Path;

use super::{epoch_file, start};
use crate::disk_log::dir_lock::DirLock;
use crate::error::{Result, StorageError};
use crate::log::{LogConfig, Offset};
use crate::raft_log::{FrameStore, FrameStoreConfig, generation_of, snapshot};

/// Cut the Raft copy in `dir` back to `point`: entries from `point` on go
/// through the truncation path and the saved commit is set to the entry
/// below it, raised or lowered. Offline only, with no member open on `dir`.
///
/// `term` is the term the point records for the entry below it. The cut is
/// refused, with nothing written, when that entry is of another term: the
/// copy's leader lost the entry and a later leader wrote over it.
///
/// Also refused, with nothing written, when the copy holds state past the
/// point that no cut can take back: a stored snapshot or purged id at or
/// past it, a retention floor past it, a re-form that started at or past
/// it, or a re-form start that did not finish. The saved vote is kept: it
/// names a term, never an index, and the re-form after a restore starts a
/// new epoch whatever it is. Running it again, after a crash part way or
/// once it finished, is a no-op.
pub async fn restore_copy(
    dir: &Path,
    label: &str,
    point: Offset,
    term: Option<u64>,
    config: LogConfig,
) -> Result<()> {
    // Before the checks, so the copy cut is the one checked.
    crate::io::create_dir_all_durable(dir)?;
    let lock = DirLock::take(dir)?;
    let refuse = |why: String| {
        StorageError::Io(io::Error::other(format!(
            "{label}: cannot cut the Raft copy in {} back to {point}: {why}",
            dir.display()
        )))
    };
    if start::building(dir)? {
        return Err(refuse("a re-form start did not finish here".to_string()));
    }
    // Before the open, which can repair a torn tail and settle files: a
    // refused copy is left as it was found. An entry takes at least one
    // offset, so the entry at the point has an index at or below it, and
    // anything past that index is certainly past the entry. `cut_to` checks
    // again against the exact index.
    if let Some(why) = past_the_point(dir, point, point)? {
        return Err(refuse(why));
    }
    let log = FrameStore::open_holding(dir, label, FrameStoreConfig::from(&config), lock)?;
    let cut = cut_to(&log, dir, point, term, refuse).await;
    log.close().await?;
    cut
}

/// [`restore_copy`] on the opened log: the point is an offset, and only the
/// log can say which entry starts there, so every check below reads the
/// index it finds.
async fn cut_to(
    log: &FrameStore,
    dir: &Path,
    point: Offset,
    term: Option<u64>,
    refuse: impl Fn(String) -> StorageError,
) -> Result<()> {
    let at = log.index_at_point(point);
    // A point below the log is past nothing it holds, but a snapshot or a
    // purge may say why: checked from index 0, either refuses.
    let checked = match &at {
        Err(StorageError::OutsideLog { offset, base, .. }) if offset < base => 0,
        Err(_) => return at.map(drop),
        Ok(at) => *at,
    };
    if let Some(why) = past_the_point(dir, checked, point)? {
        return Err(refuse(why));
    }
    let at = at?;
    match term {
        Some(term) => {
            let generation = generation_of(term).map_err(StorageError::Io)?;
            let purged = id_below(dir, at)?;
            log.restore_to(at, Some(generation), purged).await
        }
        None => log.restore_to(at, None, None).await,
    }
}

/// The generation of the purged or snapshot id at `point - 1`, an index,
/// if `dir` stores one there. A log that starts at the point has no record
/// to read.
fn id_below(dir: &Path, point: u64) -> io::Result<Option<u64>> {
    let Some(last) = point.checked_sub(1) else {
        return Ok(None);
    };
    if let Some(purged) = crate::raft_log::purged_point(dir)?
        && purged.index == last
    {
        return generation_of(purged.term).map(Some);
    }
    match snapshot::read(dir)?.and_then(|stored| stored.last) {
        Some(id) if id.index == last => generation_of(id.term).map(Some),
        _ => Ok(None),
    }
}

/// Why `dir` cannot be cut back to the entry at index `point`, which
/// starts at offset `offset`, if it cannot.
fn past_the_point(dir: &Path, point: u64, offset: Offset) -> io::Result<Option<String>> {
    // A snapshot holds the state as of its index, and the entries it
    // covers may be purged, so the state at the point is gone.
    if let Some(id) = snapshot::read(dir)?.and_then(|stored| stored.last)
        && id.index >= point
    {
        return Ok(Some(format!(
            "its snapshot covers index {}; copy it again before it snapshots past the point",
            id.index
        )));
    }
    if let Some(purged) = crate::raft_log::purged_point(dir)?
        && purged.index >= point
    {
        return Ok(Some(format!(
            "it purged its log through index {}",
            purged.index
        )));
    }
    if let Some(floor) = crate::disk_log::carried_floor::load(dir)?
        && floor.floor > offset
    {
        return Ok(Some(format!(
            "retention trimmed it to {}, past the point",
            floor.floor
        )));
    }
    if let Some(top) = epoch_file::load(dir)?.and_then(|file| file.bases.last().cloned())
        && top.first_index >= point
    {
        return Ok(Some(format!(
            "it re-formed at index {} after the point was taken",
            top.first_index
        )));
    }
    Ok(None)
}
