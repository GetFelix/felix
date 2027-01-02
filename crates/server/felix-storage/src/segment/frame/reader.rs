//! Reads from a segment of batch frames, by Raft index or by offset.
//!
//! The sparse index gives a frame boundary at or before the target. From
//! there frames are stepped by their verified headers alone, and only the
//! frame that is wanted has its body read and its checksum checked. A read
//! by offset that lands inside a frame reads that whole frame, since one
//! checksum covers all of its records.

use std::path::Path;

use crate::encryption::{OpenKeyring, SegmentKey};
use crate::fs::File;
use crate::log::{Index, Offset, SegmentId};
use crate::segment::cursor::SegmentCursor;
use crate::segment::frame::index::{FrameIndex, FrameIndexEntry};
use crate::segment::frame::{
    Frame, FrameHeader, FrameSegmentHeader, SEALED_FRAME_SEGMENT_HEADER_LEN,
    decode_frame_after_bytes, decode_frame_header, decode_sealed_frame_after, verify_sealed_frame,
};
use crate::{Corruption, CorruptionKind, Result, StorageError};

/// The last frame of a sealed segment whose tail checked out.
#[derive(Debug, Clone, Copy)]
pub struct FrameTail {
    pub last: FrameHeader,
}

/// Reads frames from one segment.
#[derive(Debug)]
pub struct FrameReader {
    file: File,
    label: String,
    segment_id: SegmentId,
    header: FrameSegmentHeader,
    /// The key a sealed segment's bodies open under.
    key: Option<SegmentKey>,
}

impl FrameReader {
    /// Open the plaintext segment at `path`; `label` names its log in
    /// errors. A sealed segment is refused: see [`Self::open_with`].
    pub fn open(path: &Path, segment_id: SegmentId, label: &str) -> Result<Self> {
        Self::open_with(path, segment_id, label, None)
    }

    /// Open the segment at `path`, plaintext or sealed. A sealed one takes
    /// its key from `keys`, the shard's open keyring, and is refused when
    /// that does not hold the key it names.
    pub fn open_with(
        path: &Path,
        segment_id: SegmentId,
        label: &str,
        keys: Option<&OpenKeyring>,
    ) -> Result<Self> {
        let file = File::open(path)?;
        let mut cursor = SegmentCursor::new(&file).reading_ahead_to(0);
        let header = FrameSegmentHeader::decode(
            cursor.slice_at(0, SEALED_FRAME_SEGMENT_HEADER_LEN as usize)?,
        )
        .map_err(|err| corrupt(err, label, segment_id, 0))?;
        drop(cursor);
        let key = header
            .segment_key(keys)
            .map_err(|err| corrupt(err, label, segment_id, 0))?;
        Ok(Self {
            file,
            label: label.to_owned(),
            segment_id,
            header,
            key,
        })
    }

    /// Open the segment at `path`, plaintext or sealed, for its frame
    /// headers alone: a sealed one needs no key, since frame headers are
    /// stored in the clear. Reading a sealed frame's body through it is
    /// refused as [`crate::CorruptionKind::SegmentKey`].
    pub fn open_headers(path: &Path, segment_id: SegmentId, label: &str) -> Result<Self> {
        let file = File::open(path)?;
        let mut cursor = SegmentCursor::new(&file).reading_ahead_to(0);
        let header = FrameSegmentHeader::decode(
            cursor.slice_at(0, SEALED_FRAME_SEGMENT_HEADER_LEN as usize)?,
        )
        .map_err(|err| corrupt(err, label, segment_id, 0))?;
        drop(cursor);
        Ok(Self {
            file,
            label: label.to_owned(),
            segment_id,
            header,
            key: None,
        })
    }

    pub fn header(&self) -> &FrameSegmentHeader {
        &self.header
    }

    /// The frame with Raft index `raft_index`, looking no further than byte
    /// `end`, the end of the frames known to be whole.
    pub fn frame_at_index(
        &self,
        index: &FrameIndex,
        raft_index: Index,
        end: u64,
    ) -> Result<Option<Frame>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let mut position = self.start(&mut cursor, index.seek_index(raft_index), end);
        while position < end {
            let header = self.header_at(&mut cursor, position)?;
            if header.index == raft_index {
                return self.body_at(&mut cursor, header, position).map(Some);
            }
            if header.index > raft_index {
                break;
            }
            position += header.total_len;
        }
        Ok(None)
    }

    /// The verified header of the frame with Raft index `raft_index`,
    /// looking no further than byte `end`. Reads no body, so it needs no key.
    pub fn header_at_index(
        &self,
        index: &FrameIndex,
        raft_index: Index,
        end: u64,
    ) -> Result<Option<FrameHeader>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let mut position = self.start(&mut cursor, index.seek_index(raft_index), end);
        while position < end {
            let header = self.header_at(&mut cursor, position)?;
            if header.index == raft_index {
                return Ok(Some(header));
            }
            if header.index > raft_index {
                break;
            }
            position += header.total_len;
        }
        Ok(None)
    }

    /// The frames with Raft indexes in `from..until`, in order, looking no
    /// further than byte `end`.
    pub fn read_index_range(
        &self,
        index: &FrameIndex,
        from: Index,
        until: Index,
        end: u64,
    ) -> Result<Vec<Frame>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let mut position = self.start(&mut cursor, index.seek_index(from), end);
        let mut frames = Vec::new();
        while position < end {
            let header = self.header_at(&mut cursor, position)?;
            if header.index >= until {
                break;
            }
            if header.index >= from {
                frames.push(self.body_at(&mut cursor, header, position)?);
            }
            position += header.total_len;
        }
        Ok(frames)
    }

    /// Each frame's Raft index, base offset and next offset in
    /// `from..until`, in order, looking no further than byte `end`. Reads
    /// verified headers only, no bodies.
    pub fn index_bases(
        &self,
        index: &FrameIndex,
        from: Index,
        until: Index,
        end: u64,
        mut each: impl FnMut(Index, Offset, Option<Offset>),
    ) -> Result<()> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let mut position = self.start(&mut cursor, index.seek_index(from), end);
        while position < end {
            let header = self.header_at(&mut cursor, position)?;
            if header.index >= until {
                break;
            }
            if header.index >= from {
                each(header.index, header.base_offset, header.next_offset());
            }
            position += header.total_len;
        }
        Ok(())
    }

    /// The Raft index of the first frame not wholly below `offset`: the one
    /// holding it, or the first at or past it, a frame holding no record
    /// included. `None` when no frame below byte `end` is. Headers only.
    pub fn index_at_offset(
        &self,
        index: &FrameIndex,
        offset: Offset,
        end: u64,
    ) -> Result<Option<Index>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        // Seeks below `offset`: a frame holding no record shares its base
        // offset with the next, and the index may name that next one.
        let seek = offset
            .checked_sub(1)
            .and_then(|below| index.seek_offset(below));
        let mut position = self.start(&mut cursor, seek, end);
        while position < end {
            let header = self.header_at(&mut cursor, position)?;
            if header.base_offset >= offset || header.end_offset().is_none_or(|at| at > offset) {
                return Ok(Some(header.index));
            }
            position += header.total_len;
        }
        Ok(None)
    }

    /// The Raft index of the first frame whose end offset is strictly above
    /// `offset` (or overflows `u64`). Zero-offset frames sitting at `offset`
    /// after the offset-rule marker end at `offset` and are skipped.
    /// `None` when every frame below byte `end` ends at or below `offset`.
    /// Headers only.
    pub fn first_index_ending_past(
        &self,
        index: &FrameIndex,
        offset: Offset,
        end: u64,
    ) -> Result<Option<Index>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let seek = offset
            .checked_sub(1)
            .and_then(|below| index.seek_offset(below));
        let mut position = self.start(&mut cursor, seek, end);
        while position < end {
            let header = self.header_at(&mut cursor, position)?;
            if header.next_offset().is_none_or(|next| next > offset) {
                return Ok(Some(header.index));
            }
            position += header.total_len;
        }
        Ok(None)
    }

    /// Where the frame with Raft index `raft_index` starts, or `None` when
    /// no frame below byte `end` has it.
    pub fn position_of(
        &self,
        index: &FrameIndex,
        raft_index: Index,
        end: u64,
    ) -> Result<Option<u64>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let mut position = self.start(&mut cursor, index.seek_index(raft_index), end);
        while position < end {
            let header = self.header_at(&mut cursor, position)?;
            if header.index == raft_index {
                return Ok(Some(position));
            }
            if header.index > raft_index {
                break;
            }
            position += header.total_len;
        }
        Ok(None)
    }

    /// Check a sealed segment's frames after its last index entry, each
    /// whole and in order, up to byte `end`, and return its last frame.
    /// `None` when the walk does not end exactly at `end` or the index entry
    /// does not match its frame: the caller then scans the whole segment,
    /// which gives the verdict.
    pub fn check_tail(&self, index: &FrameIndex, end: u64) -> Result<Option<FrameTail>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let Some(entry) = index.entries().last().copied() else {
            return Ok(None);
        };
        if self.start(&mut cursor, Some(entry), end) != entry.position {
            return Ok(None);
        }
        let mut position = entry.position;
        let mut last: Option<FrameHeader> = None;
        while position < end {
            let Ok(header) = self.header_at(&mut cursor, position) else {
                return Ok(None);
            };
            if let Some(before) = last {
                let follows = header.index == before.index.next()
                    && before
                        .end_offset()
                        .is_some_and(|end| header.base_offset >= end)
                    && header.generation >= before.generation;
                if !follows {
                    return Ok(None);
                }
            }
            if position + header.total_len > end || !self.whole_at(&mut cursor, header, position) {
                return Ok(None);
            }
            position += header.total_len;
            last = Some(header);
        }
        Ok(last
            .filter(|_| position == end)
            .map(|last| FrameTail { last }))
    }

    /// Frames holding records at `offset` and after, up to about `max_bytes`
    /// and always at least one when there is one. The first frame may start
    /// before `offset`; [`Frame::records_from`] gives its records from there.
    /// Frames that hold no record are passed over.
    pub fn read_from_offset(
        &self,
        index: &FrameIndex,
        offset: Offset,
        end: u64,
        max_bytes: u64,
    ) -> Result<Vec<Frame>> {
        let mut cursor = SegmentCursor::ending_at(&self.file, end);
        let mut position = self.start(&mut cursor, index.seek_offset(offset), end);
        let mut frames = Vec::new();
        let mut bytes = 0u64;
        while position < end && (frames.is_empty() || bytes < max_bytes) {
            let header = self.header_at(&mut cursor, position)?;
            if header.count > 0 && header.end_offset().is_none_or(|end| end > offset) {
                frames.push(self.body_at(&mut cursor, header, position)?);
                bytes += header.total_len;
            }
            position += header.total_len;
        }
        Ok(frames)
    }

    /// Walk frames from `seek_offset` (or the segment start when `None`),
    /// decoding each body when plaintext or when its key is held, or verifying
    /// its ciphertext checksum when sealed without a key (#4040).
    ///
    /// Stops when `visit` returns `false` or on the first corrupt/truncated
    /// frame (which is handed to `visit` as `Err`). Returns `(start_pos, via_index)`.
    #[cfg(feature = "raft")]
    pub(crate) fn inspect_from(
        &self,
        index: Option<&FrameIndex>,
        seek_offset: Option<Offset>,
        mut visit: impl FnMut(
            u64,
            std::result::Result<InspectedFrame, (Option<Offset>, Corruption)>,
        ) -> bool,
    ) -> Result<(u64, bool)> {
        let file_len = self.file.metadata()?.len();
        let mut cursor = SegmentCursor::ending_at(&self.file, file_len);
        let seek_entry = seek_offset
            .zip(index)
            .and_then(|(offset, idx)| idx.seek_offset(offset));
        let start_pos = self.start(&mut cursor, seek_entry, file_len);
        let via_index = seek_entry
            .is_some_and(|e| start_pos == e.position && start_pos > self.header.encoded_len());
        let mut position = start_pos;

        while position < file_len {
            let header = match self.header_at(&mut cursor, position) {
                Ok(header) => header,
                Err(StorageError::Corruption(detail)) => {
                    visit(position, Err((None, detail)));
                    break;
                }
                Err(err) => return Err(err),
            };
            if position.saturating_add(header.total_len) > file_len {
                let detail = Corruption::new(CorruptionKind::Truncated {
                    needed: header.total_len,
                    available: file_len.saturating_sub(position),
                })
                .in_segment(&self.label, self.segment_id)
                .at_position(position);
                visit(position, Err((Some(header.base_offset), detail)));
                break;
            }
            let inspected = if self.header.seal.is_some() && self.key.is_none() {
                let bytes = cursor.slice_at(position, header.total_len as usize)?;
                match verify_sealed_frame(&header, bytes) {
                    Ok(_) => Ok(InspectedFrame::Sealed { header }),
                    Err(err) => Err((
                        Some(header.base_offset),
                        err.in_segment(&self.label, self.segment_id)
                            .at_position(position),
                    )),
                }
            } else {
                match self.body_at(&mut cursor, header, position) {
                    Ok(frame) => Ok(InspectedFrame::Decoded { header, frame }),
                    Err(StorageError::Corruption(detail)) => {
                        Err((Some(header.base_offset), detail))
                    }
                    Err(err) => return Err(err),
                }
            };
            let is_err = inspected.is_err();
            let keep_going = visit(position, inspected);
            if is_err || !keep_going {
                break;
            }
            position += header.total_len;
        }
        Ok((start_pos, via_index))
    }

    /// Where a walk starts: at `entry` when a frame with its index and base
    /// offset is there, else at the first frame. An index is never trusted,
    /// so a rotted entry costs a longer walk, never a wrong answer.
    fn start(
        &self,
        cursor: &mut SegmentCursor<'_>,
        entry: Option<FrameIndexEntry>,
        end: u64,
    ) -> u64 {
        let Some(entry) = entry.filter(|entry| entry.position < end) else {
            return self.header.encoded_len();
        };
        match self.header_at(cursor, entry.position) {
            Ok(header)
                if header.index == entry.index && header.base_offset == entry.base_offset =>
            {
                entry.position
            }
            _ => self.header.encoded_len(),
        }
    }

    /// Bytes below `end` were validated, so any failure here is corruption,
    /// a short read included: the file shrank under the reader.
    fn header_at(&self, cursor: &mut SegmentCursor<'_>, position: u64) -> Result<FrameHeader> {
        let bytes = cursor.slice_at(position, 4)?;
        let len = if bytes.len() < 4 {
            4
        } else {
            let word = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            super::header_len_of(word)
                .map_err(|err| corrupt(err, &self.label, self.segment_id, position))?
        };
        let bytes = cursor.slice_at(position, len as usize)?;
        decode_frame_header(bytes)
            .map_err(|err| corrupt(err, &self.label, self.segment_id, position))
    }

    /// Whether the frame at `position` is whole. A sealed one read without
    /// its key is, once the checksum over its stored bytes holds.
    fn whole_at(&self, cursor: &mut SegmentCursor<'_>, header: FrameHeader, position: u64) -> bool {
        if self.header.seal.is_none() || self.key.is_some() {
            return self.body_at(cursor, header, position).is_ok();
        }
        cursor
            .slice_at(position, header.total_len as usize)
            .is_ok_and(|bytes| verify_sealed_frame(&header, bytes).is_ok())
    }

    fn body_at(
        &self,
        cursor: &mut SegmentCursor<'_>,
        header: FrameHeader,
        position: u64,
    ) -> Result<Frame> {
        if let (Some(seal), None) = (self.header.seal, &self.key) {
            let refused = Corruption::new(CorruptionKind::SegmentKey {
                key_id: seal.key_id,
                detail: "the segment was opened to read headers only",
            });
            return Err(corrupt(refused, &self.label, self.segment_id, position));
        }
        match &self.key {
            Some(key) => {
                let bytes = cursor.slice_at(position, header.total_len as usize)?;
                decode_sealed_frame_after(header, bytes, position, key)
            }
            None => {
                let bytes = cursor.bytes_at(position, header.total_len as usize)?;
                decode_frame_after_bytes(header, bytes)
            }
        }
        .map_err(|err| corrupt(err, &self.label, self.segment_id, position))
    }
}

fn corrupt(err: Corruption, label: &str, segment_id: SegmentId, position: u64) -> StorageError {
    StorageError::Corruption(err.in_segment(label, segment_id).at_position(position))
}

/// One frame inspected from a segment: decoded when plaintext or when its
/// key is held, or verified-ciphertext-only when sealed without a key.
#[cfg(feature = "raft")]
#[derive(Debug)]
pub(crate) enum InspectedFrame {
    Decoded { header: FrameHeader, frame: Frame },
    Sealed { header: FrameHeader },
}

#[cfg(test)]
mod tests;
