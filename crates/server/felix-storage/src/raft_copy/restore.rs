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

use super::{copy_file, epoch_file, start};
use crate::disk_log::carried_floor;
use crate::disk_log::dir_lock::DirLock;
use crate::disk_log::inspect::{Action, ShardReport, Startup, inspect_shard};
use crate::encryption::OpenKeyring;
use crate::error::{Result, StorageError};
use crate::log::Index;
use crate::log::{LogConfig, Offset};
use crate::raft_log::{
    FrameStore, FrameStoreConfig, SnapshotEnd, frame_log, generation_of, snapshot,
};

/// Cut the Raft copy in `dir`, under the data root `root`, back to `point`: entries from `point` on go
/// through the truncation path and the saved commit is set to the entry
/// below it, raised or lowered. Offline only, with no member open on `dir`.
///
/// Refused, with nothing written, when [`check_copy`] refuses it: it reads
/// the whole copy first. The saved vote is kept: it names a term, never an
/// index, and the re-form after a restore starts a new epoch whatever it is.
/// Running it again, after a crash part way or once it finished, is a no-op.
///
/// # Errors
/// Why the copy cannot be cut, or could not be.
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
    let config = match config.keyed_in_as(dir, status) {
        Ok(keyed) => keyed,
        // Offline backup restores load keys from `tenant_keys` without a live
        // control-plane answer: plaintext tenants absent from `tenant_keys`
        // report `UnknownTenantKey`, and pre-key plaintext shards of encrypting
        // tenants report `Unanswered`. Cut them in plaintext as they lie; any
        // sealed files without a keyring are still refused by `judge` below.
        Err(err)
            if err
                .get_ref()
                .and_then(|inner| inner.downcast_ref::<crate::encryption::ShardKeyringError>())
                .is_some_and(|e| {
                    matches!(
                        e.error,
                        crate::encryption::KeyringError::Unanswered(_)
                            | crate::encryption::KeyringError::UnknownTenantKey(_)
                    )
                }) =>
        {
            config.clone()
        }
        Err(err) => return Err(err.into()),
    };
    let config = judged(&config);
    // Before the open, which can repair a torn tail and settle files: a
    // refused copy is left as it was found.
    let cut = judge(dir, label, point, term, &config, ends)?;
    // No member ever opened here, so there is no log. The open below would
    // start one that names no copy, which no broker opens.
    if copy_file::load(dir)?.is_none() {
        return Ok(());
    }
    let log = FrameStore::open_holding(dir, label, FrameStoreConfig::from(&config), lock)?;
    let done = match log.index_at_point(point) {
        Ok(at) if at == cut.at => log.restore_to(at, cut.below).await,
        // Cutting anywhere but where the check looked would drop or keep
        // entries it never judged.
        Ok(at) => Err(refused(
            dir,
            label,
            point,
            format!(
                "the check read the cut at index {}, the log at {at}",
                cut.at
            ),
        )),
        Err(err) => Err(err),
    };
    log.close().await?;
    done
}

/// Whether `dir` holds a `keyring` file or any sealed snapshot, carried floor,
/// or segment frame. Strictly read-only.
pub fn has_sealed_files(dir: &Path) -> io::Result<bool> {
    if crate::encryption::Keyring::load(dir)
        .map_err(|err| io::Error::other(err.to_string()))?
        .is_some()
        || snapshot::sealed_in(dir)?
        || carried_floor::sealed_in(dir)?
    {
        return Ok(true);
    }
    let report = inspect_shard(dir, &LogConfig::default()).map_err(|err| match err {
        StorageError::Io(io) => io,
        other => io::Error::other(other),
    })?;
    Ok(!report.unchecked.is_empty())
}

/// Whether [`restore_copy`] would cut the copy in `dir` back to `point`,
/// found by reading alone, for a copy just made. The two share one decision:
/// a copy this passes is one the restore cuts, with the same `config`.
///
/// `term` is the term the point records for the entry below it. A copy whose
/// entry there is of another term is refused: its leader lost the entry and a
/// later leader wrote over it.
///
/// Also refused: a copy a broker would not open, as its `raft-copy` file is
/// missing, another file does not decode, a disk error poisoned it or a
/// change of its log did not finish; one whose snapshot, purged id and log
/// leave entries out; one with a damaged record anywhere; and state past the
/// point that no cut can take back. That is a stored snapshot or purged id at
/// or past it, a retention floor past it, or a re-form that started at or
/// past it.
///
/// It makes no keyring and writes nothing to `dir`. When `config.keys` is
/// unset and `config.keyrings` and `config.tenant` are set, it opens any
/// existing `keyring` in `dir` read-only without rewrapping it; a sealed copy
/// is refused unless its keys are available.
///
/// `ends` reads the offset after a stored snapshot from its data, as the
/// group's snapshot store does; `None` for data that carries none.
///
/// # Errors
/// Why the copy cannot be cut, or cannot be read.
pub fn check_copy(
    dir: &Path,
    label: &str,
    point: Offset,
    term: Option<u64>,
    config: &LogConfig,
    ends: Option<SnapshotEnd>,
) -> Result<()> {
    let config = config.keyed_read_only(dir)?;
    judge(dir, label, point, term, &judged(&config), ends).map(drop)
}

/// `config` as the cut opens the copy: the judge has read every segment in
/// full by then, so the open need not.
fn judged(config: &LogConfig) -> LogConfig {
    LogConfig {
        verify_all_on_open: false,
        ..config.clone()
    }
}

fn refused(dir: &Path, label: &str, point: Offset, why: String) -> StorageError {
    StorageError::Io(io::Error::other(format!(
        "{label}: cannot cut the Raft copy in {} back to {point}: {why}",
        dir.display()
    )))
}

/// Copying again or an earlier point does not help, so this says neither.
const ENCRYPTED: &str = "it is encrypted, and no encryption key was supplied (configure \
                         FELIX_ENCRYPTION_ROOT_KEY_FILE or FELIX_ENCRYPTION_TRANSIT_ADDR, and \
                         include tenant_keys and controlplane_group in the directory)";

/// Where a copy is cut.
struct Cut {
    at: Index,
    /// The generation of the newest purged or snapshot id below `at`.
    below: Option<u64>,
}

/// Where `point` cuts the copy in `dir`, or why it cannot. Reads only.
fn judge(
    dir: &Path,
    label: &str,
    point: Offset,
    term: Option<u64>,
    config: &LogConfig,
    ends: Option<SnapshotEnd>,
) -> Result<Cut> {
    let refuse = |why: String| refused(dir, label, point, why);
    if start::building(dir)? {
        return Err(refuse("a re-form start did not finish here".to_string()));
    }
    if start::replaces_log(dir)? {
        return Err(refuse(
            "it is part way through replacing its log with another member's".to_string(),
        ));
    }
    let keyring = config.keyring();
    let keys = keyring.as_deref();
    if keys.is_none() && (snapshot::sealed_in(dir)? || carried_floor::sealed_in(dir)?) {
        return Err(StorageError::Unsupported(ENCRYPTED));
    }
    // By offset first, for a clear reason when the copy lies wholly past the
    // point. The exact index is checked below: after the offset-rule marker
    // an index can be past the offset its entry starts at.
    if let Some(why) = ends_past_the_point(dir, keys, point, ends)? {
        return Err(refuse(why));
    }
    let report = inspect_shard(dir, config)?;
    // A broker takes such a directory for another engine's and leaves the
    // shard unserved.
    if !report.segments.is_empty() && copy_file::load(dir)?.is_none() {
        return Err(refuse(
            "its `raft-copy` file is missing, so no broker opens it".to_string(),
        ));
    }
    if let Startup::Refuse(detail) = report.startup {
        return Err(refuse(detail.to_string()));
    }
    if report.actions.contains(&Action::ReplaceCopy) {
        return Err(refuse(
            "a disk error poisoned it, so a member replaces it instead of opening it; copy \
             another member's"
                .to_string(),
        ));
    }
    let damaged = report
        .segments
        .iter()
        .find(|segment| segment.damage.as_ref().is_some_and(|damage| !damage.tail));
    if let Some(segment) = damaged {
        return Err(refuse(format!("segment {} is damaged", segment.id)));
    }
    if keys.is_none() && !report.unchecked.is_empty() {
        return Err(StorageError::Unsupported(ENCRYPTED));
    }
    let (at, generations) =
        entries_ending_at(dir, label, point, config, &report)?.map_err(refuse)?;
    if let Some(why) = past_the_point(dir, keys, at, point)? {
        return Err(refuse(why));
    }
    let below = id_below(dir, keys, at)?;
    if let Some(term) = term {
        let expect = generation_of(term).map_err(StorageError::Io)?;
        // The ids speak only for the entry below the log's first.
        let at_start = report
            .segments
            .first()
            .is_some_and(|first| first.base_offset == Some(point));
        if !generations.contains(&expect) && !(at_start && below == Some(expect)) {
            return Err(refuse(format!(
                "no entry of the point's term {term} ends there; this copy holds another \
                 leader's entries"
            )));
        }
    }
    Ok(Cut { at, below })
}

/// Where `point` cuts the log `report` describes, and the generations of the
/// entries that end there: one that holds records, then any blanks above it.
/// None of them when the log or an epoch starts at the point. The inner error
/// says why no cut can end there.
#[allow(clippy::type_complexity)]
fn entries_ending_at(
    dir: &Path,
    label: &str,
    point: Offset,
    config: &LogConfig,
    report: &ShardReport,
) -> Result<std::result::Result<(Index, Vec<u64>), String>> {
    // A shard nothing was written to: the cut opens an empty log.
    if report.segments.is_empty() && point == 0 {
        return Ok(Ok((Index::ZERO, Vec::new())));
    }
    let around: Vec<(Index, Offset)> = report
        .segments
        .iter()
        .filter_map(|segment| {
            let (base, next) = (segment.base_offset?, segment.next_offset?);
            (base <= point && point <= next).then_some((Index::new(segment.id), base))
        })
        .collect();
    let Some(&(first, _)) = around.first() else {
        let base = report.segments.first().and_then(|s| s.base_offset);
        let next = report.segments.last().and_then(|s| s.next_offset);
        return Ok(Err(match (base, next) {
            (Some(base), _) if point < base => {
                format!("it starts at offset {base}, past the point")
            }
            (_, Some(next)) if point > next => {
                format!("it ends at offset {next}, before the point")
            }
            _ => "a re-form left a gap there".to_string(),
        }));
    };
    let firsts: Vec<Index> = around.iter().map(|&(first, _)| first).collect();
    let frames = FrameStoreConfig::from(config).frames;
    let entries = frame_log::entries_ending_at(dir, label, &frames, &firsts, point)?;
    // With no entry ending there, the segment starts at the point: the log
    // or an epoch does.
    if entries.is_empty() && !around.iter().any(|&(_, base)| base == point) {
        return Ok(Err(format!("offset {point} is not where an entry starts")));
    }
    let at = entries.last().map_or(first, |(index, _)| index.next());
    let generations = entries.into_iter().map(|(_, generation)| generation);
    Ok(Ok((at, generations.collect())))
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
    Ok(carried_floor::load(dir, keys)?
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
