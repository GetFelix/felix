//! Which indexes a Raft log directory holds, read without opening the log.
//!
//! Opening a `DiskLog` can repair a torn tail, lower a commit offset and
//! write its marks, so a directory kept as evidence is read here instead:
//! nothing is created, truncated or synced. A directory that holds a frame
//! log is read as frames, one entry per frame ([`frames`]).

use std::io;
use std::path::Path;

use super::purged;
use crate::disk_log::carried_floor::CarriedFloor;
use crate::disk_log::durable_mark;
use crate::log::{Offset, RecordMark};
use crate::segment::parse_segment_file_name;
use crate::segment::scan::{
    ScanOutcome, ScanStart, TailRepair, record_generation_at, scan_segment_with,
};
use crate::segment::{ReadBudget, SegmentReader, TrimRecords};

mod frames;

/// Whether `dir` holds a frame log: a frame segment, or the commit id only a
/// frame store writes. A directory with neither, a fresh or emptied one,
/// holds no log of either kind.
pub(crate) fn is_frame_log(dir: &Path) -> io::Result<bool> {
    if crate::fs::try_exists(dir.join(crate::raft_log::frame_store::COMMITTED_FILE))? {
        return Ok(true);
    }
    Ok(!crate::raft_log::frame_log::segment_firsts(dir)
        .map_err(io::Error::other)?
        .is_empty())
}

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
    if is_frame_log(dir)? {
        let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
        let frames::Ends { lowest, last } = frames::ends(&segments)?;
        let purged = purged.map(|purged| purged.index);
        return Ok(Held {
            lowest,
            purged,
            last: last.map(|(index, _)| index).max(purged),
            last_record: last.map(|(index, generation)| (index, Some(generation))),
        });
    }
    let listed = Segments::list(dir, label, index_spacing_bytes)?;
    let scan = |id: u64, path: &Path| listed.scan(id, path);
    let segments = &listed.files;
    let mut lowest = None;
    for (id, path) in segments {
        let scanned = scan(*id, path)?;
        if scanned.last_offset().is_some() {
            lowest = Some(scanned.header.base_offset);
            break;
        }
    }
    let mut last = None;
    for (id, path) in segments.iter().rev() {
        let scanned = scan(*id, path)?;
        if let Some(offset) = scanned.last_offset() {
            last = Some((offset, scanned.last_generation));
            break;
        }
    }
    let purged = purged.map(|purged| purged.index);
    Ok(Held {
        lowest,
        purged,
        last: last.map(|(offset, _)| offset).max(purged),
        last_record: last,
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
    if is_frame_log(dir)? {
        let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
        return Ok(frames::generation_at(&segments, index)?.map(Some));
    }
    let segments = Segments::list(dir, label, index_spacing_bytes)?;
    for (id, path) in segments.files.iter().rev() {
        let scanned = segments.scan(*id, path)?;
        if scanned.header.base_offset > index {
            continue;
        }
        if !scanned.last_offset().is_some_and(|last| last >= index) {
            return Ok(None);
        }
        let reader =
            SegmentReader::open(path, *id, scanned.header.base_offset).map_err(io::Error::other)?;
        let position = reader
            .position_of(&scanned.index, index, scanned.valid_bytes, label)
            .map_err(io::Error::other)?;
        return record_generation_at(path, *id, label, scanned.header.version, position)
            .map(Some)
            .map_err(io::Error::other);
    }
    Ok(None)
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
    if is_frame_log(dir)? {
        let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
        return frames::trim_floor(&segments, through);
    }
    let segments = Segments::list(dir, label, index_spacing_bytes)?;
    let mut highest: Option<CarriedFloor> = None;
    for (id, path) in &segments.files {
        let scanned = segments.scan(*id, path)?;
        let base = scanned.header.base_offset;
        if base > through {
            break;
        }
        let reader = SegmentReader::open(path, *id, base).map_err(io::Error::other)?;
        let mut budget = ReadBudget::unbounded().with_trims(TrimRecords::Only);
        let mut trims = Vec::new();
        reader
            .read_from(
                &scanned.index,
                base,
                scanned.valid_bytes,
                &mut budget,
                label,
                &mut trims,
            )
            .map_err(io::Error::other)?;
        for record in trims {
            if let RecordMark::Trim { floor } = record.mark
                && record.offset <= through
                && highest.as_ref().is_none_or(|held| floor > held.floor)
            {
                highest = Some(CarriedFloor {
                    offset: record.offset,
                    floor,
                    headers: record.payload,
                });
            }
        }
    }
    Ok(highest)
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
    if is_frame_log(dir)? {
        let segments = frames::FrameSegments::list(dir, label, index_spacing_bytes)?;
        return frames::memberships(&segments, from);
    }
    let segments = Segments::list(dir, label, index_spacing_bytes)?;
    let mut out = Vec::new();
    for (id, path) in &segments.files {
        let scanned = segments.scan(*id, path)?;
        if scanned.last_offset().is_none_or(|last| last < from) {
            continue;
        }
        let base = scanned.header.base_offset;
        let reader = SegmentReader::open(path, *id, base).map_err(io::Error::other)?;
        let mut budget = ReadBudget::unbounded().with_trims(TrimRecords::Include);
        let mut records = Vec::new();
        reader
            .read_from(
                &scanned.index,
                from.max(base),
                scanned.valid_bytes,
                &mut budget,
                label,
                &mut records,
            )
            .map_err(io::Error::other)?;
        out.extend(
            records
                .into_iter()
                .filter(|record| record.mark == RecordMark::Membership && record.offset >= from)
                .map(|record| (record.offset, record.payload)),
        );
    }
    Ok(out)
}

/// A directory's segment files, sorted, with what scanning one needs.
struct Segments<'a> {
    files: Vec<(u64, std::path::PathBuf)>,
    mark: Option<durable_mark::DurableMark>,
    label: &'a str,
    index_spacing_bytes: u64,
}

impl<'a> Segments<'a> {
    fn list(dir: &Path, label: &'a str, index_spacing_bytes: u64) -> io::Result<Self> {
        let mark = durable_mark::load(dir);
        let mut files = Vec::new();
        for entry in crate::fs::read_dir(dir)? {
            let entry = entry?;
            if let Some(id) = entry.file_name().to_str().and_then(parse_segment_file_name) {
                files.push((id, entry.path()));
            }
        }
        files.sort();
        Ok(Self {
            files,
            mark,
            label,
            index_spacing_bytes,
        })
    }

    /// Scanned up to the durable mark as an open would, so an unsynced tail
    /// reads as the torn tail it is.
    fn scan(&self, id: u64, path: &Path) -> io::Result<ScanOutcome> {
        scan_segment_with(
            path,
            id,
            self.label,
            self.index_spacing_bytes,
            ScanStart::Full,
            TailRepair {
                checksum_tail: false,
                unsynced_from: durable_mark::DurableMark::unsynced_from(self.mark, id),
            },
        )
        .map_err(io::Error::other)
    }
}
