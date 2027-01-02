//! [`super`]'s reads for a directory that holds a frame log.
//!
//! A frame segment is read the way [`FrameLog::open`] would take it: the
//! newest segment is skipped when its creation never finished, and a torn
//! tail ends what a segment holds. Nothing is cut or written.
//!
//! [`FrameLog::open`]: crate::raft_log::frame_log::FrameLog::open

use std::io;
use std::path::{Path, PathBuf};

use bytes::Bytes;

use crate::disk_log::carried_floor::CarriedFloor;
use crate::encryption::OpenKeyring;
use crate::log::{Index, Offset};
use crate::raft_log::frame_log::{segment_firsts, segment_path, unfinished};
use crate::segment::frame::reader::FrameReader;
use crate::segment::frame::scan::{FrameScan, scan_frames};
use crate::segment::frame::{Frame, FrameBody, FrameKind};
use crate::segment::scan::TailRepair;

/// A directory's frame segments, oldest first, with what scanning one needs.
pub(super) struct FrameSegments<'a> {
    files: Vec<(Index, PathBuf)>,
    label: &'a str,
    index_spacing_bytes: u64,
}

impl<'a> FrameSegments<'a> {
    pub(super) fn list(dir: &Path, label: &'a str, index_spacing_bytes: u64) -> io::Result<Self> {
        // Read as frames, a record log would look empty.
        crate::disk_log::engine_marker::refuse_record_raft_log(dir).map_err(io::Error::other)?;
        let mut firsts = segment_firsts(dir).map_err(io::Error::other)?;
        if let Some(&newest) = firsts.last()
            && unfinished(dir, newest).map_err(io::Error::other)?
        {
            firsts.pop();
        }
        Ok(Self {
            files: firsts
                .into_iter()
                .map(|first| (first, segment_path(dir, first)))
                .collect(),
            label,
            index_spacing_bytes,
        })
    }

    fn scan(&self, first: Index, path: &Path) -> io::Result<FrameScan> {
        scan_frames(
            path,
            first.get(),
            self.label,
            self.index_spacing_bytes,
            TailRepair {
                checksum_tail: false,
                unsynced_from: None,
            },
        )
        .map_err(io::Error::other)
    }

    /// Every frame of every segment whose last index is at or above `from`,
    /// in index order.
    fn frames_from(&self, from: Index, keys: Option<&OpenKeyring>) -> io::Result<Vec<Frame>> {
        let mut out = Vec::new();
        for (first, path) in &self.files {
            let scanned = self.scan(*first, path)?;
            if scanned.last_header.is_none_or(|last| last.index < from) {
                continue;
            }
            let reader = FrameReader::open_with(path, first.get(), self.label, keys)
                .map_err(io::Error::other)?;
            out.extend(
                reader
                    .read_index_range(&scanned.index, from, Index::MAX, scanned.valid_bytes)
                    .map_err(io::Error::other)?,
            );
        }
        Ok(out)
    }
}

/// The first index of the oldest segment that holds a frame, and the last
/// frame's index, generation and the offset after it (`None` past
/// `u64::MAX`).
pub(super) struct Ends {
    pub(super) lowest: Option<Index>,
    pub(super) last: Option<(Index, u64, Option<Offset>)>,
}

pub(super) fn ends(segments: &FrameSegments<'_>) -> io::Result<Ends> {
    let mut lowest = None;
    for (first, path) in &segments.files {
        let scanned = segments.scan(*first, path)?;
        if scanned.last_header.is_some() {
            lowest = Some(scanned.header.first_index);
            break;
        }
    }
    let mut last = None;
    for (first, path) in segments.files.iter().rev() {
        if let Some(header) = segments.scan(*first, path)?.last_header {
            last = Some((header.index, header.generation, header.next_offset()));
            break;
        }
    }
    Ok(Ends { lowest, last })
}

/// The generation of the frame at `index`: `None` when no segment holds it.
pub(super) fn generation_at(segments: &FrameSegments<'_>, index: Index) -> io::Result<Option<u64>> {
    for (first, path) in segments.files.iter().rev() {
        let scanned = segments.scan(*first, path)?;
        if scanned.header.first_index > index {
            continue;
        }
        if scanned.last_header.is_none_or(|last| last.index < index) {
            return Ok(None);
        }
        let reader = FrameReader::open_headers(path, first.get(), segments.label)
            .map_err(io::Error::other)?;
        return Ok(reader
            .header_at_index(&scanned.index, index, scanned.valid_bytes)
            .map_err(io::Error::other)?
            .map(|header| header.generation));
    }
    Ok(None)
}

/// The offset after the frame at `index`, by its offset rule: `None` when no
/// segment holds it, `Some(None)` when it ends past `u64::MAX`.
pub(super) fn next_offset_at(
    segments: &FrameSegments<'_>,
    index: Index,
) -> io::Result<Option<Option<Offset>>> {
    for (first, path) in segments.files.iter().rev() {
        let scanned = segments.scan(*first, path)?;
        if scanned.header.first_index > index {
            continue;
        }
        if scanned.last_header.is_none_or(|last| last.index < index) {
            return Ok(None);
        }
        let reader = FrameReader::open_headers(path, first.get(), segments.label)
            .map_err(io::Error::other)?;
        return Ok(reader
            .header_at_index(&scanned.index, index, scanned.valid_bytes)
            .map_err(io::Error::other)?
            .map(|header| header.next_offset()));
    }
    Ok(None)
}

/// The trim frame at or below `through` with the highest floor.
pub(super) fn trim_floor(
    segments: &FrameSegments<'_>,
    through: Index,
    keys: Option<&OpenKeyring>,
) -> io::Result<Option<CarriedFloor>> {
    let mut highest: Option<CarriedFloor> = None;
    for frame in segments.frames_from(Index::ZERO, keys)? {
        if frame.index > through {
            break;
        }
        if let (FrameKind::Trim { floor }, FrameBody::Opaque(headers)) = (frame.kind, frame.body)
            && highest.as_ref().is_none_or(|held| floor > held.floor)
        {
            highest = Some(CarriedFloor {
                offset: frame.index.get(),
                floor,
                headers,
            });
        }
    }
    Ok(highest)
}

/// The payload of every membership frame at or after `from`.
pub(super) fn memberships(
    segments: &FrameSegments<'_>,
    from: Index,
    keys: Option<&OpenKeyring>,
) -> io::Result<Vec<(Index, Bytes)>> {
    Ok(segments
        .frames_from(from, keys)?
        .into_iter()
        .filter_map(|frame| match (frame.kind, frame.body) {
            (FrameKind::Membership, FrameBody::Opaque(payload)) => Some((frame.index, payload)),
            _ => None,
        })
        .collect())
}
