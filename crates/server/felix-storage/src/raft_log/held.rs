//! Which indexes a Raft log directory holds, read without opening the log.
//!
//! Opening a log can repair a torn tail, lower a commit and write its
//! marks, so a directory kept as evidence is read here instead: nothing is
//! created, truncated or synced. It is read as frames, one entry per frame
//! ([`frames`]).

use std::io;
use std::path::Path;

use super::purged;
use crate::disk_log::carried_floor::CarriedFloor;
use crate::log::Offset;

mod frames;

/// The records a directory holds, whether or not Raft still reads them as
/// entries: a purge drops whole segments, so the segment that holds the purged
/// id can keep records below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Held {
    /// Where the lowest segment that holds a record starts, which is the
    /// lowest record the directory physically has. None when no segment holds
    /// a record.
    pub(crate) lowest: Option<Offset>,
    /// The last record it holds, or the purged id if that is higher. None for
    /// a directory with neither.
    pub(crate) last: Option<Offset>,
    /// The purged id's index, which only committed entries reach.
    pub(crate) purged: Option<Offset>,
    /// The last record and the generation stamped on it, None when it is
    /// unstamped. None for a directory with no record.
    pub(crate) last_record: Option<(Offset, Option<u64>)>,
}

/// What the directory `dir` holds, read off its segments and its purged id.
/// A segment is scanned up to the durable mark as an open would, so an
/// unsynced tail reads as the torn tail it is. Damage elsewhere, or a purged
/// id that does not decode, is an error. Nothing is written.
pub(crate) fn read(dir: &Path, label: &str, index_spacing_bytes: u64) -> io::Result<Held> {
    let purged = purged::load(dir)?;
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    let frames::Ends { lowest, last } = frames::ends(&segments)?;
    let purged = purged.map(|purged| purged.index);
    Ok(Held {
        lowest,
        purged,
        last: last.map(|(index, _)| index).max(purged),
        last_record: last.map(|(index, generation)| (index, Some(generation))),
    })
}

/// The generation stamped on the record at `index` in `dir`, read the way
/// [`read`] reads: `None` when no segment holds that record up to its
/// durable mark, `Some(None)` when it is unstamped. Nothing is written.
pub(crate) fn generation_at(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    index: Offset,
) -> io::Result<Option<Option<u64>>> {
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    Ok(frames::generation_at(&segments, index)?.map(Some))
}

/// The highest floor set by a trim record in `dir` at or below `through`,
/// with that record's headers: the floor an open applies below its commit.
/// Read the way [`read`] reads. Nothing is written.
pub(crate) fn trim_floor(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    through: Offset,
) -> io::Result<Option<CarriedFloor>> {
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    frames::trim_floor(&segments, through)
}

/// The payload of every membership record in `dir` at or after `from`, by
/// index, read the way [`read`] reads. Every record is read, so this is for
/// a re-form's survey, not a hot path. Nothing is written.
pub(crate) fn memberships(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    from: Offset,
) -> io::Result<Vec<(Offset, bytes::Bytes)>> {
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    frames::memberships(&segments, from)
}
