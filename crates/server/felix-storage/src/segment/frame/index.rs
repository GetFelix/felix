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
use crate::log::{Index, Offset};
use crate::segment::format::{FORMAT_VERSION, INDEX_HEADER_LEN, INDEX_MAGIC};
use crate::segment::frame::{FRAMES_FLAG, FrameSegmentHeader};

/// Bytes in one entry of a frame index.
pub const FRAME_INDEX_ENTRY_LEN: u64 = 24;

/// A frame at `position` with Raft index `index` and base offset
/// `base_offset`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameIndexEntry {
    pub index: Index,
    pub base_offset: Offset,
    pub position: u64,
}

impl FrameIndexEntry {
    pub(crate) fn encode(&self) -> [u8; FRAME_INDEX_ENTRY_LEN as usize] {
        let mut buf = [0u8; FRAME_INDEX_ENTRY_LEN as usize];
        buf[0..8].copy_from_slice(&self.index.get().to_be_bytes());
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
            index: Index::new(at(0)),
            base_offset: at(8),
            position: at(16),
        }
    }
}

/// The in-memory index of one frame segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrameIndex {
    base_offset: Offset,
    first_index: Index,
    /// Where the segment's first frame starts: no entry points below it.
    header_len: u64,
    entries: Vec<FrameIndexEntry>,
}

impl FrameIndex {
    pub fn new(segment: &FrameSegmentHeader) -> Self {
        Self {
            base_offset: segment.base_offset,
            first_index: segment.first_index,
            header_len: segment.encoded_len(),
            entries: Vec::new(),
        }
    }

    /// The part of a segment's index that holds `entry` alone, or nothing:
    /// a read of it starts there, or at the first frame.
    #[cfg(feature = "raft")]
    pub(crate) fn of_entry(segment: &FrameSegmentHeader, entry: Option<FrameIndexEntry>) -> Self {
        let mut index = Self::new(segment);
        if let Some(entry) = entry {
            index.push(entry);
        }
        index
    }

    /// The last entry in the file at `path` that `reaches` the target of a
    /// lookup, found with a few small reads and no load, and the last entry
    /// of all, which tells a file cut short. `None` when the file cannot be
    /// read or is not `segment`'s index. As after a load, the reader checks
    /// the frame at an entry before it starts there.
    #[cfg(feature = "raft")]
    pub(crate) fn search_file(
        path: &Path,
        segment: &FrameSegmentHeader,
        reaches: impl Fn(&FrameIndexEntry) -> bool,
    ) -> Option<(Option<FrameIndexEntry>, Option<FrameIndexEntry>)> {
        let file = File::open(path).ok()?;
        let mut header = [0; 24];
        if crate::io::read_at(&file, &mut header, 0).ok()? < header.len()
            || header != Self::file_header(segment)[..24]
        {
            return None;
        }
        let bytes = file.metadata().ok()?.len().checked_sub(INDEX_HEADER_LEN)?;
        if !bytes.is_multiple_of(FRAME_INDEX_ENTRY_LEN) {
            return None;
        }
        let header_len = segment.encoded_len();
        let entry_at = |at: u64| {
            let mut entry = [0; FRAME_INDEX_ENTRY_LEN as usize];
            let position = INDEX_HEADER_LEN + at * FRAME_INDEX_ENTRY_LEN;
            let read = crate::io::read_at(&file, &mut entry, position).ok()?;
            if read != entry.len() {
                return None;
            }
            let decoded = FrameIndexEntry::decode(&entry);
            // A zeroed or out-of-range entry (e.g. from power loss on an
            // unsynced index file) breaks binary search order; treat the file
            // as unusable so the caller schedules a repair.
            (decoded.position >= header_len
                && decoded.index >= segment.first_index
                && decoded.base_offset >= segment.base_offset)
                .then_some(decoded)
        };
        let (mut below, mut above) = (0, bytes / FRAME_INDEX_ENTRY_LEN);
        let last = match above.checked_sub(1) {
            Some(at) => Some(entry_at(at)?),
            None => None,
        };
        let mut found = None;
        while below < above {
            let at = below + (above - below) / 2;
            let entry = entry_at(at)?;
            if reaches(&entry) {
                found = Some(entry);
                below = at + 1;
            } else {
                above = at;
            }
        }
        Some((found, last))
    }

    /// Load an index file for `segment`, whose whole frames end at
    /// `valid_end`. `None` when it is missing, belongs to another segment or
    /// is not a frame index; the caller rebuilds it with a scan. Entries at
    /// or past `valid_end` are dropped. The rest may still be rotted, so the
    /// reader checks the frame at an entry before it starts there.
    pub fn load(path: &Path, segment: &FrameSegmentHeader, valid_end: u64) -> Option<Self> {
        Self::load_checked(path, segment, valid_end).map(|(index, _)| index)
    }

    /// Like [`Self::load`], and also reports whether every byte past the header
    /// formed a valid, in-order entry below `valid_end`. `false` means the file
    /// had zeroed, out-of-order, past-end, or torn entries and should be
    /// rebuilt.
    pub(crate) fn load_checked(
        path: &Path,
        segment: &FrameSegmentHeader,
        valid_end: u64,
    ) -> Option<(Self, bool)> {
        let mut buf = Vec::new();
        File::open(path).ok()?.read_to_end(&mut buf).ok()?;
        if (buf.len() as u64) < INDEX_HEADER_LEN || buf[0..24] != Self::file_header(segment) {
            return None;
        }
        let mut index = Self::new(segment);
        // A torn last entry is what a crash leaves; stop at the last whole one.
        let (entries, remainder) =
            buf[INDEX_HEADER_LEN as usize..].as_chunks::<{ FRAME_INDEX_ENTRY_LEN as usize }>();
        index.entries.reserve_exact(entries.len());
        for entry in entries {
            let entry = FrameIndexEntry::decode(entry);
            if entry.position < valid_end {
                index.push(entry);
            }
        }
        let exact = remainder.is_empty() && index.entries.len() == entries.len();
        Some((index, exact))
    }

    /// The index file's header: the record index's layout, with
    /// [`FRAMES_FLAG`] and the segment's first Raft index in its spare word.
    pub(crate) fn file_header(segment: &FrameSegmentHeader) -> [u8; INDEX_HEADER_LEN as usize] {
        let mut buf = [0u8; INDEX_HEADER_LEN as usize];
        buf[0..4].copy_from_slice(&INDEX_MAGIC.to_be_bytes());
        buf[4..6].copy_from_slice(&FORMAT_VERSION.to_be_bytes());
        buf[6..8].copy_from_slice(&FRAMES_FLAG.to_be_bytes());
        buf[8..16].copy_from_slice(&segment.base_offset.to_be_bytes());
        buf[16..24].copy_from_slice(&segment.first_index.get().to_be_bytes());
        buf
    }

    /// The memory its entries take.
    #[cfg(feature = "raft")]
    pub(crate) fn heap_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<FrameIndexEntry>()
    }

    #[cfg(feature = "raft")]
    pub(crate) fn shrink(&mut self) {
        self.entries.shrink_to_fit();
    }

    pub fn entries(&self) -> &[FrameIndexEntry] {
        &self.entries
    }

    /// Add an entry. One that would break the search order, or that points
    /// into the segment header, is dropped: an index file is bytes on disk
    /// like any other, and a bad entry must not send a read somewhere that
    /// is not a frame boundary.
    pub fn push(&mut self, entry: FrameIndexEntry) {
        if entry.position < self.header_len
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

    /// The last entry at or below Raft index `index`: where to start
    /// walking frames to find it. `None` means the segment's first frame.
    pub fn seek_index(&self, index: Index) -> Option<FrameIndexEntry> {
        let at = self.entries.partition_point(|e| e.index <= index);
        at.checked_sub(1).map(|at| self.entries[at])
    }

    /// The last entry at or below `offset`: where to start walking frames to
    /// find the frame holding it. Every frame after that one starts above
    /// `offset`, so this entry is never past it.
    pub fn seek_offset(&self, offset: Offset) -> Option<FrameIndexEntry> {
        let at = self.entries.partition_point(|e| e.base_offset <= offset);
        at.checked_sub(1).map(|at| self.entries[at])
    }

    /// Write the whole index, replacing the file. The index is derived and
    /// rebuilt from the segment when missing or stale, so no device sync is
    /// needed (#3443).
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
