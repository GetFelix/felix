//! Walking a segment of batch frames at startup.
//!
//! [`scan_frames`] decides, frame by frame, whether damage is a torn tail to
//! drop or committed data that rotted. The unit is the whole frame: a frame
//! is kept only once every byte of it is present and verifies, so a cut
//! anywhere inside one drops all of it and nothing before it. The rules
//! match the record scan's (`docs/storage-format.md`, "What recovery may
//! repair").

use std::path::Path;

use crate::fs::File;
use crate::log::{Index, Offset, SegmentId};
use crate::segment::cursor::SegmentCursor;
use crate::segment::frame::index::{FrameIndex, FrameIndexEntry, Spacing};
use crate::segment::frame::{
    FRAME_HEADER_LEN, FRAME_LEN_MASK, FrameHeader, FrameSegmentHeader,
    SEALED_FRAME_SEGMENT_HEADER_LEN, decode_frame_after_bytes, decode_frame_header, header_len_of,
    verify_sealed_frame,
};
use crate::segment::scan::{TailRepair, TornTail, is_zero_filled_tail};
use crate::{Corruption, CorruptionKind, Result, StorageError};

/// What a scan of a frame segment found.
#[derive(Debug, Clone)]
pub struct FrameScan {
    pub header: FrameSegmentHeader,
    /// The Raft index the next frame takes.
    pub next_index: Index,
    /// One past the last offset of the last whole frame, or the segment's
    /// base offset when it holds none.
    pub next_offset: Offset,
    /// Where the last whole frame ends: where appends resume, and where
    /// recovery cuts the file when `torn_tail` is set.
    pub valid_bytes: u64,
    pub frame_count: u64,
    /// Records in those frames. An entry with none, such as a new leader's
    /// first, adds nothing.
    pub record_count: u64,
    /// The index rebuilt from the frames present.
    pub index: FrameIndex,
    /// Set when the tail was damaged and is cut back to `valid_bytes`.
    pub torn_tail: Option<TornTail>,
    /// The generation of the last whole frame.
    pub last_generation: Option<u64>,
    /// The header of the last whole frame, from which the Raft log derives
    /// the next entry's base offset.
    pub last_header: Option<FrameHeader>,
    /// The first whole frame that does not start at [`super::offset_after`]
    /// of the frame before it, or at the segment's base when it is the
    /// first. The scan accepts any frame past the previous one's end; a
    /// Raft log, whose base offsets are derived, refuses one.
    pub underived: Option<Underived>,
    pub(crate) spacing: Spacing,
}

/// A frame whose base offset is not the derived one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Underived {
    pub index: Index,
    pub expected: Offset,
    pub found: Offset,
}

/// Validate every frame of the segment at `path` and rebuild its index.
///
/// Never changes the file; the caller cuts it to
/// [`FrameScan::valid_bytes`] when [`FrameScan::torn_tail`] is set.
pub fn scan_frames(
    path: &Path,
    segment_id: SegmentId,
    shard_label: &str,
    index_spacing_bytes: u64,
    repair: TailRepair,
) -> Result<FrameScan> {
    let file = File::open(path)?;
    let file_len = file.metadata()?.len();
    let mut cursor = SegmentCursor::ending_at(&file, file_len);
    let fail = |err: Corruption, position: u64| {
        StorageError::Corruption(
            err.in_segment(shard_label, segment_id)
                .at_position(position),
        )
    };
    // The header is synced with the segment's creation, before any frame.
    // Damage to it is never a torn tail. Its version says how long it is.
    let header =
        FrameSegmentHeader::decode(cursor.slice_at(0, SEALED_FRAME_SEGMENT_HEADER_LEN as usize)?)
            .map_err(|err| fail(err, 0))?;
    // A sealed segment's bodies need its key to open. The checksum covers the
    // bytes on disk, so whether a frame is whole is decided without it, and
    // what a body holds is checked when it is read.
    let sealed = header.seal.is_some();

    let mut scan = FrameScan {
        header,
        next_index: header.first_index,
        next_offset: header.base_offset,
        valid_bytes: header.encoded_len(),
        frame_count: 0,
        record_count: 0,
        index: FrameIndex::new(&header),
        torn_tail: None,
        last_generation: None,
        last_header: None,
        underived: None,
        spacing: Spacing::new(index_spacing_bytes),
    };

    while scan.valid_bytes < file_len {
        let position = scan.valid_bytes;
        let damaged = |err: Corruption, claimed: Option<u64>, scan: FrameScan| {
            judge(scan, &file, err, claimed, file_len, repair)?.map_err(|err| fail(err, position))
        };
        let word = cursor.slice_at(position, 4)?;
        // Less than the smallest frame (FRAME_HEADER_LEN) remains, so this
        // is no whole frame.
        if word.len() < 4 {
            return Ok(scan.torn(file_len, truncated(4, word.len())));
        }
        let word = u32::from_be_bytes([word[0], word[1], word[2], word[3]]);
        // What the length word claims, for judging damage the header
        // checksum did not rule out.
        let claimed = 4 + u64::from(word & FRAME_LEN_MASK);
        let header_len = match header_len_of(word) {
            Ok(len) => len,
            Err(err) => return damaged(err, None, scan),
        };
        let header_bytes = cursor.slice_at(position, header_len as usize)?;
        if (header_bytes.len() as u64) < header_len {
            let available = header_bytes.len();
            // The kind bits that set `header_len` are not verified yet, so
            // a short header may be a rotted kind on a whole frame. Only
            // when less than the smallest frame remains can no whole frame,
            // and so no acknowledged one, be there.
            if (available as u64) < FRAME_HEADER_LEN {
                return Ok(scan.torn(file_len, truncated(header_len, available)));
            }
            let err = Corruption::new(CorruptionKind::FrameHeaderCut {
                needed: header_len,
                available: available as u64,
            });
            return damaged(err, None, scan);
        }
        let frame = match decode_frame_header(header_bytes) {
            Ok(frame) => frame,
            Err(err) => {
                let claimed = match err.kind {
                    CorruptionKind::FrameHeaderChecksum { .. } => None,
                    _ => Some(claimed),
                };
                return damaged(err, claimed, scan);
            }
        };
        let total = frame.total_len;
        let verified = if sealed {
            let bytes = cursor.slice_at(position, total as usize)?;
            if (bytes.len() as u64) < total {
                let available = bytes.len();
                return Ok(scan.torn(file_len, truncated(total, available)));
            }
            verify_sealed_frame(&frame, bytes).map(drop)
        } else {
            let bytes = cursor.bytes_at(position, total as usize)?;
            if (bytes.len() as u64) < total {
                let available = bytes.len();
                return Ok(scan.torn(file_len, truncated(total, available)));
            }
            decode_frame_after_bytes(frame, bytes).map(drop)
        };
        if let Err(err) = verified {
            return damaged(err, Some(total), scan);
        }
        if frame.index != scan.next_index {
            let err = Corruption::new(CorruptionKind::IndexOutOfOrder {
                expected: scan.next_index.get(),
                found: frame.index.get(),
            });
            return damaged(err, Some(total), scan);
        }
        // A frame may start past the previous one's end (a re-form's jump),
        // never inside it: that would give an offset out twice.
        if frame.base_offset < scan.next_offset {
            let err = Corruption::new(CorruptionKind::OffsetOutOfOrder {
                expected: scan.next_offset,
                found: frame.base_offset,
            });
            return damaged(err, Some(total), scan);
        }
        let Some(end_offset) = frame.end_offset() else {
            let err = Corruption::new(CorruptionKind::OffsetOverflow {
                base_offset: frame.base_offset,
                count: frame.count,
            });
            return damaged(err, Some(total), scan);
        };
        if let Some(previous) = scan.last_generation
            && frame.generation < previous
        {
            let err = Corruption::new(CorruptionKind::GenerationFell {
                previous,
                found: frame.generation,
            });
            return damaged(err, Some(total), scan);
        }
        let entry = FrameIndexEntry {
            index: frame.index,
            base_offset: frame.base_offset,
            position,
        };
        if let Some(entry) = scan.spacing.observe(entry, total) {
            scan.index.push(entry);
        }
        scan.valid_bytes += total;
        scan.next_index = frame.index.next();
        // The offset rule is a function of the log below: a frame after a
        // switched frame is switched, and so is the marker itself.
        let (derived, rule) = match &scan.last_header {
            Some(before) => (
                super::offset_after(before.base_offset, before.count, before.switched),
                before.switched,
            ),
            None => (Some(scan.header.base_offset), scan.header.switched),
        };
        let switched = super::stamp(rule, frame.kind);
        if scan.underived.is_none()
            && (derived != Some(frame.base_offset) || switched != frame.switched)
        {
            scan.underived = Some(Underived {
                index: frame.index,
                expected: derived.unwrap_or(Offset::MAX),
                found: frame.base_offset,
            });
        }
        scan.next_offset = end_offset;
        scan.frame_count += 1;
        scan.record_count += u64::from(frame.count);
        scan.last_generation = Some(frame.generation);
        scan.last_header = Some(frame);
    }
    Ok(scan)
}

impl FrameScan {
    fn torn(mut self, file_len: u64, cause: CorruptionKind) -> Self {
        self.torn_tail = Some(TornTail {
            position: self.valid_bytes,
            discarded_bytes: file_len - self.valid_bytes,
            cause,
        });
        self
    }
}

/// Keep the scan with its tail cut at the damaged frame, or refuse.
fn judge(
    scan: FrameScan,
    file: &File,
    err: Corruption,
    claimed: Option<u64>,
    file_len: u64,
    repair: TailRepair,
) -> Result<std::result::Result<FrameScan, Corruption>> {
    // A verified piece header is a committed entry, never damage: dropping
    // it would cut the entry from this copy alone.
    if matches!(err.kind, CorruptionKind::RetiredPiece { .. }) {
        return Ok(Err(err));
    }
    let position = scan.valid_bytes;
    // Past the durable mark nothing was reported synced, so damage there is
    // a write the device did not finish.
    let unsynced = repair.unsynced_from.is_some_and(|from| position >= from);
    if unsynced || repairable(&err.kind, position, claimed, file_len, repair.checksum_tail) {
        return Ok(Ok(scan.torn(file_len, err.kind)));
    }
    let damaged_end = position.saturating_add(claimed.unwrap_or(FRAME_HEADER_LEN));
    if is_zero_filled_tail(file, position, damaged_end, file_len)? {
        return Ok(Ok(scan.torn(file_len, err.kind)));
    }
    Ok(Err(err))
}

/// Whether damage at `position` is confined to the end of the file, so no
/// frame after it can have been acknowledged.
fn repairable(
    kind: &CorruptionKind,
    position: u64,
    claimed: Option<u64>,
    file_len: u64,
    checksum_tail: bool,
) -> bool {
    let reaches_end = |len: u64| position.saturating_add(len) >= file_len;
    match kind {
        // A verified header says how long the frame is and the file ends
        // first. Only an unfinished write does that.
        CorruptionKind::Truncated { .. } => true,
        // Nothing in an unverified header can be trusted, its length
        // included: an unfinished write and a rotted acknowledged frame look
        // the same. Only the operator's say-so repairs it, and only as the
        // last thing in the file.
        CorruptionKind::FrameKind { .. } | CorruptionKind::FrameHeaderChecksum { .. } => {
            checksum_tail && reaches_end(FRAME_HEADER_LEN)
        }
        // The file ends inside the header its unverified kind bits ask for,
        // so it is the last thing in the file either way.
        CorruptionKind::FrameHeaderCut { .. } => checksum_tail,
        // The frame is all there and does not verify: rot, unless it is the
        // last frame and the operator chose to repair such a tail.
        CorruptionKind::FrameChecksum { .. }
        | CorruptionKind::IndexOutOfOrder { .. }
        | CorruptionKind::OffsetOutOfOrder { .. }
        | CorruptionKind::OffsetOverflow { .. } => {
            checksum_tail && claimed.is_some_and(reaches_end)
        }
        CorruptionKind::FrameTooLarge { .. } => {
            checksum_tail && claimed.is_some_and(|len| position.saturating_add(len) > file_len)
        }
        _ => false,
    }
}

fn truncated(needed: u64, available: usize) -> CorruptionKind {
    CorruptionKind::Truncated {
        needed,
        available: available as u64,
    }
}

#[cfg(test)]
mod tests;
