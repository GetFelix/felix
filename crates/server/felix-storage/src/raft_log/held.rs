//! Which indexes a Raft log directory holds, read without opening the log.
//!
//! Opening a log can repair a torn tail, lower a commit and write its
//! marks, so a directory kept as evidence is read here instead: nothing is
//! created, truncated or synced. It is read as frames, one entry per frame
//! ([`frames`]).
//!
//! A sealed segment's frame headers are stored in the clear, so [`read`],
//! [`generation_at`] and [`next_offset_at`] read a sealed directory without
//! a key. [`memberships`] reads frame bodies without a key and refuses a
//! sealed segment as [`crate::CorruptionKind::SegmentKey`];
//! [`trim_floor_with_keys`] and [`memberships_with_keys`] take the shard's
//! keyring so re-form reads and surveys can open sealed segments.

use std::io;
use std::path::Path;

use super::purged;
use crate::disk_log::carried_floor::CarriedFloor;
use crate::encryption::OpenKeyring;
use crate::log::{Index, Offset};

mod frames;

/// The records a directory holds, whether or not Raft still reads them as
/// entries: a purge drops whole segments, so the segment that holds the purged
/// id can keep records below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Held {
    /// Where the lowest segment that holds a record starts, which is the
    /// lowest record the directory physically has. None when no segment holds
    /// a record.
    pub(crate) lowest: Option<Index>,
    /// The last record it holds, or the purged id if that is higher. None for
    /// a directory with neither.
    pub(crate) last: Option<Index>,
    /// The purged id's index, which only committed entries reach.
    pub(crate) purged: Option<Index>,
    /// The last record and the generation stamped on it, None when it is
    /// unstamped. None for a directory with no record.
    pub(crate) last_record: Option<(Index, Option<u64>)>,
    /// The offset after the last record, by the offset rule it was written
    /// under. None for a directory with no record.
    pub(crate) last_end: Option<Offset>,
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
    let last_end = last
        .map(|(index, _, end)| end.ok_or_else(|| past_offsets(label, index)))
        .transpose()?;
    Ok(Held {
        lowest,
        purged,
        last: last.map(|(index, _, _)| index).max(purged),
        last_record: last.map(|(index, generation, _)| (index, Some(generation))),
        last_end,
    })
}

/// The generation stamped on the record at `index` in `dir`, read the way
/// [`read`] reads: `None` when no segment holds that record up to its
/// durable mark, `Some(None)` when it is unstamped. Nothing is written.
pub(crate) fn generation_at(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    index: Index,
) -> io::Result<Option<Option<u64>>> {
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    Ok(frames::generation_at(&segments, index)?.map(Some))
}

/// The offset after the record at `index` in `dir`, by the offset rule it
/// was written under, read the way [`read`] reads: `None` when no segment
/// holds that record up to its durable mark. Nothing is written.
pub(crate) fn next_offset_at(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    index: Index,
) -> io::Result<Option<Offset>> {
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    frames::next_offset_at(&segments, index)?
        .map(|end| end.ok_or_else(|| past_offsets(label, index)))
        .transpose()
}

/// A record whose offsets run past `u64::MAX`, which no write gives out.
fn past_offsets(label: &str, index: Index) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{label}: the record at index {index} ends past the last offset"),
    )
}

/// The highest floor set by a trim record in `dir` at or below `through`,
/// with that record's headers: the floor an open applies below its commit.
/// Opens sealed segments under `keys`. Read the way [`read`] reads. Nothing
/// is written.
pub(crate) fn trim_floor_with_keys(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    through: Index,
    keys: Option<&OpenKeyring>,
) -> io::Result<Option<CarriedFloor>> {
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    frames::trim_floor(&segments, through, keys)
}

/// The payload of every membership record in `dir` at or after `from`, by
/// index, read the way [`read`] reads. Every record is read, so this is for
/// a re-form's survey, not a hot path. Nothing is written.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn memberships(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    from: Index,
) -> io::Result<Vec<(Index, bytes::Bytes)>> {
    memberships_with_keys(dir, label, index_spacing_bytes, from, None)
}

/// [`memberships`], opening sealed segments under `keys`.
pub(crate) fn memberships_with_keys(
    dir: &Path,
    label: &str,
    index_spacing_bytes: u64,
    from: Index,
    keys: Option<&OpenKeyring>,
) -> io::Result<Vec<(Index, bytes::Bytes)>> {
    let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
    frames::memberships(&segments, from, keys)
}
