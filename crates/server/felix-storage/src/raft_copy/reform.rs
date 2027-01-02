//! What a re-form reads from a broker's copies of a shard: the reservations
//! it must pad above, and what each kept copy can vouch for as committed.
//!
//! Kept directories are evidence and are never opened, since an open
//! repairs a torn tail and rewrites the saved commit. They are read here the
//! way an open would read them, and nothing is written. See
//! `docs/per-shard-raft.md`, "Keeping the re-form floor".

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};

use super::epoch_file::{self, EpochFile};
use super::judge::{KeptCopy, kept_copies};
use super::rotated_by::{self, RotatedBy};
use crate::disk_log::CarriedFloor;
use crate::log::Index;
use crate::raft_log::{LogPoint, held, reserved};

/// One kept copy as a re-form reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct KeptLog {
    pub(crate) path: std::path::PathBuf,
    /// The copy id it held, if it had one.
    pub(crate) copy: Option<u64>,
    /// The last index it holds as an open reads it (a tail that does not
    /// decode is cut), or its purged id if that is
    /// higher. None for a directory with neither.
    pub(crate) last: Option<u64>,
    /// The last index it can vouch for as committed: its saved commit, cut
    /// to the last entry that decodes as an open cuts it, or its purged id
    /// if that is higher. None when it saved no commit and purged nothing, or
    /// when the entry there is not the committed one's, which an open would
    /// not take either.
    pub(crate) committed: Option<u64>,
}

/// Every copy rotations moved aside from `dir`, read as [`KeptLog`]s. A
/// directory that cannot be read is an error, never skipped.
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "the re-form apply step, not built yet, calls it")
)]
pub(crate) fn kept_logs(dir: &Path, index_spacing_bytes: u64) -> io::Result<Vec<KeptLog>> {
    kept_copies(dir)?
        .into_iter()
        .map(|KeptCopy { path, copy }| {
            let mut kept = read_kept(&path, index_spacing_bytes)?;
            kept.copy = copy;
            Ok(kept)
        })
        .collect()
}

/// [`KeptLog`] for one directory. Its copy id is left `None`.
pub(crate) fn read_kept(path: &Path, index_spacing_bytes: u64) -> io::Result<KeptLog> {
    let label = path.display().to_string();
    let held = held::read(path, &label, index_spacing_bytes)?;
    let (saved, generation) = super::commit_id::load(path)?;
    let tail = held.last.map_or(Index::ZERO, Index::next);
    // openraft saves a commit behind the call, so a relaxed copy's saved
    // commit can name an entry its last sync never covered.
    let lowered = saved > tail;
    let committed = match saved.min(tail).prev() {
        None => None,
        // Below every record: purged, so committed, as an open reads it.
        Some(index) if held.lowest.is_none_or(|lowest| index < lowest) => Some(index),
        // As an open: the entry must be the one the commit was saved for,
        // or, after a cut, an earlier entry of its log, never a later term.
        Some(index) => match held::generation_at(path, &label, index_spacing_bytes, index)? {
            Some(Some(found))
                if generation != 0 && (found == generation || (lowered && found < generation)) =>
            {
                Some(index)
            }
            _ => None,
        },
    };
    // Only committed entries are purged, so the purged id is committed even
    // when the saved commit is absent or below it, as an open reads it.
    let committed = committed.max(held.purged);
    Ok(KeptLog {
        path: path.to_path_buf(),
        copy: None,
        last: held.last.map(Index::get),
        committed: committed.map(Index::get),
    })
}

/// One copy of a shard as a re-form plan reads it: the current copy or a
/// kept one, read without opening. Every file it reads that does not decode
/// fails the read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CopyRead {
    pub(crate) path: PathBuf,
    /// Its copy id, if it has one.
    pub(crate) copy: Option<u64>,
    /// Its `raft-epoch`, `None` at epoch 0.
    pub(crate) epoch: Option<EpochFile>,
    /// Its last log id as a term and an index: the last entry, or the purged
    /// id if that is higher. The epoch is derived by the plan.
    pub(crate) last: Option<LogPoint>,
    /// The offset after `last`: no offset it holds reaches it. `None` from
    /// a broker that predates it, which reads as `last`'s index plus one.
    pub(crate) next_offset: Option<u64>,
    /// The index of its purged id: below it no term is read.
    pub(crate) purged: Option<u64>,
    /// Its saved commit's last index, cut as an open cuts it ([`KeptLog`]).
    pub(crate) committed: Option<u64>,
    /// The term of the vote it saved, `None` when it never voted.
    pub(crate) vote: Option<u64>,
    /// Its `raft-reserved`: the index it reserves through.
    pub(crate) reserved: Option<u64>,
    /// The next offset its `raft-reserved` reserves below. `None` from a
    /// broker that predates the offset, which reads as `reserved + 1`.
    pub(crate) reserved_offset: Option<u64>,
    /// The highest floor it holds, from its `raft-floor` or a trim record at
    /// or below its saved commit, with that trim's headers. A copy that
    /// installed a purge snapshot holds no trim record for its floor, so
    /// only `raft-floor` names it.
    pub(crate) floor: Option<CarriedFloor>,
    /// Why it was rotated; `None` for the current copy.
    pub(crate) rotated_by: Option<RotatedBy>,
    /// The term of the entry at each index the plan asked about, `None`
    /// where it holds none or the entry is purged.
    pub(crate) terms: BTreeMap<u64, Option<u64>>,
    /// The offset after the entry at each asked index it holds a term for.
    /// Missing from a broker that predates it, which reads as the index
    /// plus one.
    pub(crate) ends: BTreeMap<u64, u64>,
}

/// A broker's copies of one shard: the current one and every kept one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BrokerCopies {
    pub(crate) current: CopyRead,
    pub(crate) kept: Vec<CopyRead>,
}

/// Read the current copy in `dir` and every kept copy beside it, with the
/// term of each at `probes`.
#[cfg(test)]
pub(crate) fn read_copies(
    dir: &Path,
    index_spacing_bytes: u64,
    probes: &BTreeSet<u64>,
) -> io::Result<BrokerCopies> {
    read_copies_with_keys(dir, index_spacing_bytes, probes, None)
}

/// Read the current copy in `dir` and every kept copy beside it, opening
/// sealed whole-file state (such as `raft-floor`) under `keys` when given.
pub(crate) fn read_copies_with_keys(
    dir: &Path,
    index_spacing_bytes: u64,
    probes: &BTreeSet<u64>,
    keys: Option<&crate::encryption::OpenKeyring>,
) -> io::Result<BrokerCopies> {
    let mut current = read_copy_with_keys(dir, index_spacing_bytes, probes, keys)?;
    current.copy = super::copy_file::load(dir)?.map(|found| found.copy);
    let kept = kept_copies(dir)?
        .into_iter()
        .map(|KeptCopy { path, copy }| {
            let mut read = read_copy_with_keys(&path, index_spacing_bytes, probes, keys)?;
            read.copy = copy;
            read.rotated_by = Some(rotated_by::load(&path)?);
            Ok(read)
        })
        .collect::<io::Result<_>>()?;
    Ok(BrokerCopies { current, kept })
}

/// [`CopyRead`] for one directory, with its copy id and rotation reason
/// left `None`. A missing directory reads as an empty copy.
#[cfg(test)]
pub(crate) fn read_copy(
    path: &Path,
    index_spacing_bytes: u64,
    probes: &BTreeSet<u64>,
) -> io::Result<CopyRead> {
    read_copy_with_keys(path, index_spacing_bytes, probes, None)
}

/// [`read_copy`] opening sealed `raft-floor` under `keys` when given.
pub(crate) fn read_copy_with_keys(
    path: &Path,
    index_spacing_bytes: u64,
    probes: &BTreeSet<u64>,
    keys: Option<&crate::encryption::OpenKeyring>,
) -> io::Result<CopyRead> {
    let label = path.display().to_string();
    let named = |err: io::Error| io::Error::new(err.kind(), format!("{label}: {err}"));
    if !crate::fs::try_exists(path)? {
        return Ok(CopyRead {
            path: path.to_path_buf(),
            copy: None,
            epoch: None,
            last: None,
            next_offset: None,
            purged: None,
            committed: None,
            vote: None,
            reserved: None,
            reserved_offset: None,
            floor: None,
            rotated_by: None,
            terms: probes.iter().map(|index| (*index, None)).collect(),
            ends: BTreeMap::new(),
        });
    }
    // A half-built log is not evidence of anything: the start is run again
    // before the copy reports.
    if super::start::building(path)? {
        return Err(io::Error::other(format!(
            "{label}: a re-form start did not finish; run it again first"
        )));
    }
    let kept = read_kept(path, index_spacing_bytes)?;
    let held = held::read(path, &label, index_spacing_bytes)?;
    let epoch = epoch_file::load(path)?;
    let reservation = reserved::load_reservation(path)?;
    let mut purged = crate::raft_log::purged_point(path).map_err(named)?;
    let purged_end = crate::raft_log::purged_end(path)
        .map_err(named)?
        .map(|(_, end)| end);
    let vote = crate::disk_log::saved_vote_generation(path)
        .map_err(io::Error::other)?
        .checked_sub(1);
    // A base a learner pulled and no install purged over is hidden from its
    // log and refused by a start, so it reads as no entries, as an open
    // shows it, and is never counted or picked.
    if purged.is_none() && crate::raft_log::adopted::held(path)? {
        return Ok(CopyRead {
            path: path.to_path_buf(),
            copy: None,
            epoch,
            last: None,
            next_offset: None,
            purged: None,
            committed: None,
            vote,
            reserved: reservation.map(|r| r.index.get()),
            reserved_offset: reservation.map(|r| r.next_offset),
            floor: None,
            rotated_by: None,
            terms: probes.iter().map(|index| (*index, None)).collect(),
            ends: BTreeMap::new(),
        });
    }
    let mut last = match held.last_record {
        Some((index, generation)) if purged.is_none_or(|purged| index > purged.index) => {
            Some(LogPoint {
                index,
                term: term_of(generation, index.get(), &label)?,
            })
        }
        _ => purged,
    };
    // A start puts its first entry at the epoch's first index by purging up
    // to the end of the gap, and keeps its base below it. That purged id is
    // no entry: the copy's log is its base, read from its records (#2640).
    if let Some(top) = epoch.as_ref().and_then(|file| file.bases.last())
        && purged
            .is_some_and(|purged| purged.index.checked_next() == Some(Index::new(top.first_index)))
    {
        let base_last = top.base_last.map(|last| last.index);
        let record_last = held.last_record.map(|(index, _)| index.get());
        if record_last >= Some(top.first_index) {
            purged = None;
        } else if record_last == base_last {
            // Only a base that ends at its last record: a record in the gap,
            // or a base whose records are gone, keeps the purged id and
            // refuses as before.
            purged = None;
            last = match (top.base_last, held.last_record) {
                (Some(want), Some((index, generation))) => {
                    let term = term_of(generation, index.get(), &label)?;
                    if term != want.term {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!(
                                "{label}: the record at index {index} has term {term}, its base says {}",
                                want.term
                            ),
                        ));
                    }
                    Some(LogPoint { index, term })
                }
                _ => None,
            };
        }
    }
    let recorded = match kept.committed {
        Some(through) => held::trim_floor_with_keys(
            path,
            &label,
            index_spacing_bytes,
            Index::new(through),
            keys,
        )?,
        None => None,
    };
    let floor = [crate::disk_log::carried_floor::load(path, keys)?, recorded]
        .into_iter()
        .flatten()
        .max_by_key(|floor| floor.floor);
    // Where each held entry ends in offsets: from its frame, or for the
    // purged id from `raft-purged`, which keeps the offset after it.
    let end_at = |index: Index| -> io::Result<Option<u64>> {
        match purged {
            Some(purged) if index == purged.index => Ok(purged_end),
            Some(purged) if index < purged.index => Ok(None),
            _ => held::next_offset_at(path, &label, index_spacing_bytes, index),
        }
    };
    let mut terms = BTreeMap::new();
    let mut ends = BTreeMap::new();
    for &probe in probes {
        let index = Index::new(probe);
        let term = match purged {
            Some(purged) if index == purged.index => Some(purged.term),
            Some(purged) if index < purged.index => None,
            _ => match held::generation_at(path, &label, index_spacing_bytes, index)? {
                Some(generation) => Some(term_of(generation, probe, &label)?),
                None => None,
            },
        };
        if term.is_some()
            && let Some(end) = end_at(index)?
        {
            ends.insert(probe, end);
        }
        terms.insert(probe, term);
    }
    let next_offset = match last {
        Some(last)
            if held
                .last_record
                .is_some_and(|(index, _)| index == last.index) =>
        {
            held.last_end
        }
        Some(last) => end_at(last.index)?,
        None => None,
    };
    Ok(CopyRead {
        path: path.to_path_buf(),
        copy: None,
        epoch,
        last,
        next_offset,
        purged: purged.map(|purged| purged.index.get()),
        committed: kept.committed,
        vote,
        reserved: reservation.map(|r| r.index.get()),
        reserved_offset: reservation.map(|r| r.next_offset),
        floor,
        rotated_by: None,
        terms,
        ends,
    })
}

/// A record's term; one with no generation, or an unknown writer, has none
/// and fails the read.
fn term_of(generation: Option<u64>, index: u64, label: &str) -> io::Result<u64> {
    generation
        .and_then(crate::raft_log::term_of_generation)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("{label}: the record at index {index} has no term"),
            )
        })
}
