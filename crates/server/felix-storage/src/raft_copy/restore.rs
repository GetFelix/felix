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
use crate::encryption::OpenKeyring;
use crate::error::{Result, StorageError};
use crate::log::Index;
use crate::log::{LogConfig, Offset};
use crate::raft_log::{FrameStore, FrameStoreConfig, SnapshotEnd, generation_of, snapshot};

/// Cut the Raft copy in `dir`, under the data root `root`, back to `point`: entries from `point` on go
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
///
/// `ends` reads the offset after a stored snapshot from its data, as the
/// group's snapshot store does; `None` for data that carries none.
pub async fn restore_copy(
    root: &Path,
    dir: &Path,
    label: &str,
    point: Offset,
    term: Option<u64>,
    config: LogConfig,
    ends: Option<SnapshotEnd>,
) -> Result<()> {
    // Before the checks, so the copy cut is the one checked.
    crate::io::create_dir_all_durable(dir)?;
    let lock = DirLock::take(dir)?;
    // Before the keyring is made: the root's marker precedes any sealed byte.
    // One status read for both: a tenant turning from unknown to encrypting
    // between two reads would make a keyring before the marker.
    let status = config.tenant_status();
    super::judge::mark_sealing_if(root, LogConfig::may_seal_as(status.as_ref())).await?;
    let config = config.keyed_in_as(dir, status)?;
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
    // refused copy is left as it was found. Only offsets are compared here,
    // since after the offset-rule marker an index can be past the offset
    // its entry starts at. `cut_to` checks again against the exact index.
    if let Some(why) = ends_past_the_point(dir, config.keyring().as_deref(), point, ends)? {
        return Err(refuse(why));
    }
    let log = FrameStore::open_holding(dir, label, FrameStoreConfig::from(&config), lock)?;
    let cut = cut_to(&log, dir, config.keyring().as_deref(), point, term, refuse).await;
    log.close().await?;
    cut
}

/// [`restore_copy`] on the opened log: the point is an offset, and only the
/// log can say which entry starts there, so every check below reads the
/// index it finds.
async fn cut_to(
    log: &FrameStore,
    dir: &Path,
    keys: Option<&OpenKeyring>,
    point: Offset,
    term: Option<u64>,
    refuse: impl Fn(String) -> StorageError,
) -> Result<()> {
    let at = log.index_at_point(point);
    // A point below the log is past nothing it holds, but a snapshot or a
    // purge may say why: checked from index 0, either refuses.
    let checked = match &at {
        Err(StorageError::OutsideLog { offset, base, .. }) if offset < base => Index::ZERO,
        Err(_) => return at.map(drop),
        Ok(at) => *at,
    };
    if let Some(why) = past_the_point(dir, keys, checked, point)? {
        return Err(refuse(why));
    }
    let at = at?;
    match term {
        Some(term) => {
            let generation = generation_of(term).map_err(StorageError::Io)?;
            let purged = id_below(dir, keys, at)?;
            log.restore_to(at, Some(generation), purged).await
        }
        None => log.restore_to(at, None, None).await,
    }
}

/// The generation of the newest purged or snapshot id below `point`, an
/// index, if `dir` stores one. It stands in for the entries the log no
/// longer holds when the term check walks past the log's start.
fn id_below(dir: &Path, keys: Option<&OpenKeyring>, point: Index) -> io::Result<Option<u64>> {
    let purged = crate::raft_log::purged_point(dir)?.map(|id| (id.index, id.term));
    let snapshot = snapshot::read(dir, keys)?
        .and_then(|stored| stored.last)
        .map(|id| (id.index, id.term));
    [purged, snapshot]
        .into_iter()
        .flatten()
        .filter(|(index, _)| *index < point)
        .max()
        .map(|(_, term)| generation_of(term))
        .transpose()
}

/// Why `dir` cannot be cut back to offset `point`, from what it saved past
/// the log: a snapshot or purged entry that ends past the point holds the
/// entry the cut starts at.
fn ends_past_the_point(
    dir: &Path,
    keys: Option<&OpenKeyring>,
    point: Offset,
    ends: Option<SnapshotEnd>,
) -> io::Result<Option<String>> {
    if let Some((id, end)) = snapshot::end_in(dir, keys, ends)?
        && end > point
    {
        return Ok(Some(covered(id.index)));
    }
    if let Some((index, end)) = crate::raft_log::purged_end(dir)?
        && end > point
    {
        return Ok(Some(purged_through(index)));
    }
    floor_past(dir, keys, point)
}

fn covered(index: Index) -> String {
    format!("its snapshot covers index {index}; copy it again before it snapshots past the point")
}

fn purged_through(index: Index) -> String {
    format!("it purged its log through index {index}")
}

/// Why retention keeps `dir` from going back to offset `point`, if it does.
fn floor_past(dir: &Path, keys: Option<&OpenKeyring>, point: Offset) -> io::Result<Option<String>> {
    Ok(crate::disk_log::carried_floor::load(dir, keys)?
        .filter(|floor| floor.floor > point)
        .map(|floor| format!("retention trimmed it to {}, past the point", floor.floor)))
}

/// Why `dir` cannot be cut back to the entry at index `point`, which
/// starts at offset `offset`, if it cannot.
fn past_the_point(
    dir: &Path,
    keys: Option<&OpenKeyring>,
    point: Index,
    offset: Offset,
) -> io::Result<Option<String>> {
    // A snapshot holds the state as of its index, and the entries it
    // covers may be purged, so the state at the point is gone.
    if let Some(id) = snapshot::read(dir, keys)?.and_then(|stored| stored.last)
        && id.index >= point
    {
        return Ok(Some(covered(id.index)));
    }
    if let Some(purged) = crate::raft_log::purged_point(dir)?
        && purged.index >= point
    {
        return Ok(Some(purged_through(purged.index)));
    }
    if let Some(why) = floor_past(dir, keys, offset)? {
        return Ok(Some(why));
    }
    if let Some(top) = epoch_file::load(dir)?.and_then(|file| file.bases.last().cloned())
        && top.first_index >= point.get()
    {
        return Ok(Some(format!(
            "it re-formed at index {} after the point was taken",
            top.first_index
        )));
    }
    Ok(None)
}
