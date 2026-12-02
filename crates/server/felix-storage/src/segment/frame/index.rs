//! The sparse index beside a segment of batch frames.
//!
//! Each entry names a frame by both numbers: its Raft index and its base
//! offset, with the byte position it starts at. Both rise along the file, so
//! one index answers a Raft read by index and a client read by offset.
//!
//! Like the record index it is derived: [`FrameIndex::load`] refuses a file
//! that does not match its segment, and a scan rebuilds it from the frames.

use std::io::{BufWriter, Read, Write};
use std::path::Path;

use crate::Result;
use crate::fs::{File, OpenOptions};
use crate::log::Offset;
use crate::segment::format::{FORMAT_VERSION, INDEX_HEADER_LEN, INDEX_MAGIC};
use crate::segment::frame::{FRAME_SEGMENT_HEADER_LEN, FRAMES_FLAG, FrameSegmentHeader};

/// Bytes in one entry of a frame index.
pub const FRAME_INDEX_ENTRY_LEN: u64 = 24;

/// A frame at `position` with Raft index `index` and base offset
/// `base_offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameIndexEntry {
    pub index: u64,
    pub base_offset: Offset,
    pub position: u64,
}

impl FrameIndexEntry {
    pub(crate) fn encode(&self) -> [u8; FRAME_INDEX_ENTRY_LEN as usize] {
        let mut buf = [0u8; FRAME_INDEX_ENTRY_LEN as usize];
        buf[0..8].copy_from_slice(&self.index.to_be_bytes());
        buf[8..16].copy_from_slice(&self.base_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&self.position.to_be_bytes());
        buf
    }

    fn decode(buf: &[u8; FRAME_INDEX_ENTRY_LEN as usize]) -> Self {
        let at = |i: usize| {
            let mut word = [0u8; 8];
            word.copy_from_slice(&buf[i..i + 8]);
            u64::from_be_bytes(word)
        };
        Self {
            index: at(0),
            base_offset: at(8),
            position: at(16),
        }
    }
}

/// The in-memory index of one frame segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameIndex {
    base_offset: Offset,
    first_index: u64,
    entries: Vec<FrameIndexEntry>,
}

impl FrameIndex {
    pub fn new(segment: &FrameSegmentHeader) -> Self {
        Self {
            base_offset: segment.base_offset,
            first_index: segment.first_index,
            entries: Vec::new(),
        }
    }

    /// Load an index file for `segment`. `None` when it is missing, belongs
    /// to another segment or is not a frame index; the caller rebuilds it
    /// with a scan.
    pub fn load(path: &Path, segment: &FrameSegmentHeader) -> Option<Self> {
        let mut buf = Vec::new();
        File::open(path).ok()?.read_to_end(&mut buf).ok()?;
        if (buf.len() as u64) < INDEX_HEADER_LEN || buf[0..24] != Self::file_header(segment) {
            return None;
        }
        let mut index = Self::new(segment);
        // A torn last entry is what a crash leaves; stop at the last whole one.
        let (entries, _) =
            buf[INDEX_HEADER_LEN as usize..].as_chunks::<{ FRAME_INDEX_ENTRY_LEN as usize }>();
        for entry in entries {
            index.push(FrameIndexEntry::decode(entry));
        }
        Some(index)
    }

    /// The index file's header: the record index's layout, with
    /// [`FRAMES_FLAG`] and the segment's first Raft index in its spare word.
    pub(crate) fn file_header(segment: &FrameSegmentHeader) -> [u8; INDEX_HEADER_LEN as usize] {
        let mut buf = [0u8; INDEX_HEADER_LEN as usize];
        buf[0..4].copy_from_slice(&INDEX_MAGIC.to_be_bytes());
        buf[4..6].copy_from_slice(&FORMAT_VERSION.to_be_bytes());
        buf[6..8].copy_from_slice(&FRAMES_FLAG.to_be_bytes());
        buf[8..16].copy_from_slice(&segment.base_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&segment.first_index.to_be_bytes());
        buf
    }

    pub fn entries(&self) -> &[FrameIndexEntry] {
        &self.entries
    }

    /// Add an entry. One that would break the search order, or that points
    /// into the segment header, is dropped: an index file is bytes on disk
    /// like any other, and a bad entry must not send a read somewhere that
    /// is not a frame boundary.
    pub fn push(&mut self, entry: FrameIndexEntry) {
        if entry.position < FRAME_SEGMENT_HEADER_LEN
            || entry.index < self.first_index
            || entry.base_offset < self.base_offset
        {
            return;
        }
        // Frames that hold no record share their base offset with the next
        // frame, so offsets only have to not fall.
        if let Some(last) = self.entries.last()
            && (entry.index <= last.index
                || entry.position <= last.position
                || entry.base_offset < last.base_offset)
        {
            return;
        }
        self.entries.push(entry);
    }

    /// Where to start walking frames to find Raft index `index`.
    pub fn seek_index(&self, index: u64) -> u64 {
        let at = self.entries.partition_point(|e| e.index <= index);
        self.position_before(at)
    }

    /// Where to start walking frames to find the frame holding `offset`.
    /// Every frame after the one holding it starts above it, so the last
    /// entry at or below it is never past that frame.
    pub fn seek_offset(&self, offset: Offset) -> u64 {
        let at = self.entries.partition_point(|e| e.base_offset <= offset);
        self.position_before(at)
    }

    fn position_before(&self, at: usize) -> u64 {
        at.checked_sub(1)
            .map_or(FRAME_SEGMENT_HEADER_LEN, |at| self.entries[at].position)
    }

    /// Write the whole index, replacing the file, and sync it.
    pub fn persist(&self, path: &Path, segment: &FrameSegmentHeader) -> Result<()> {
        let file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(path)?;
        let mut writer = BufWriter::new(file);
        writer.write_all(&Self::file_header(segment))?;
        for entry in &self.entries {
            writer.write_all(&entry.encode())?;
        }
        writer.flush()?;
        crate::io::sync_all(&writer.into_inner().map_err(|e| e.into_error())?)?;
        Ok(())
    }
}

/// Decides when a frame gets an index entry: the segment's first frame, then
/// the first frame after every `spacing` bytes. A scan and the writer share
/// it, so a rebuilt index matches the one written during appends.
#[derive(Debug, Clone)]
pub(crate) struct Spacing {
    spacing: u64,
    since_entry: Option<u64>,
}

impl Spacing {
    pub(crate) fn new(spacing: u64) -> Self {
        Self {
            spacing: spacing.max(1),
            since_entry: None,
        }
    }

    /// Whether the frame at `entry` gets an entry, then count its bytes.
    pub(crate) fn observe(
        &mut self,
        entry: FrameIndexEntry,
        frame_len: u64,
    ) -> Option<FrameIndexEntry> {
        let due = self.since_entry.is_none_or(|since| since >= self.spacing);
        let since = if due {
            0
        } else {
            self.since_entry.unwrap_or(0)
        };
        self.since_entry = Some(since.saturating_add(frame_len));
        due.then_some(entry)
    }
}

#[cfg(test)]
mod tests;
