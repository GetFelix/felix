//! Appends batch frames to one segment.
//!
//! Frames only ever go after the last whole one; nothing already written is
//! changed. A failed write or sync poisons the writer: the bytes it left are
//! judged by the next scan, and a retried fsync could report pages the kernel
//! already dropped.

use std::path::{Path, PathBuf};

use crate::fs::{File, OpenOptions};
use crate::io::{preallocate, sync_data, sync_dir, write_at};
use crate::log::Offset;
use crate::segment::format::INDEX_HEADER_LEN;
use crate::segment::frame::index::{FRAME_INDEX_ENTRY_LEN, FrameIndex, FrameIndexEntry, Spacing};
use crate::segment::frame::scan::FrameScan;
use crate::segment::frame::{FRAME_SEGMENT_HEADER_LEN, Frame, FrameSegmentHeader, encode_frame};
use crate::{Result, StorageError};

/// The writer of one segment of batch frames.
#[derive(Debug)]
pub struct FrameWriter {
    path: PathBuf,
    file: File,
    index_file: File,
    header: FrameSegmentHeader,
    index: FrameIndex,
    spacing: Spacing,
    /// Index entries not yet handed to the OS.
    unwritten_index: Vec<u8>,
    /// Where the next index entry goes, or `None` once a write to the index
    /// failed. After that the file may end inside an entry, so nothing more
    /// is added and the next open rebuilds it.
    index_end: Option<u64>,
    size: u64,
    synced: u64,
    next_index: u64,
    next_offset: Offset,
    last_generation: Option<u64>,
    poisoned: Option<String>,
    staging: Vec<u8>,
}

impl FrameWriter {
    /// Create the segment at `path` and its index at `index_path`, reserving
    /// `reserve_bytes` of blocks for it. The header is synced, with the
    /// directory entry, before this returns.
    pub fn create(
        path: &Path,
        index_path: &Path,
        header: FrameSegmentHeader,
        reserve_bytes: u64,
        index_spacing_bytes: u64,
    ) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        write_at(&file, &header.encode(), 0)?;
        // Reserves blocks without moving the end of the file, so a scan
        // still finds the valid bytes ending at EOF.
        preallocate(&file, FRAME_SEGMENT_HEADER_LEN, reserve_bytes)?;
        sync_data(&file)?;
        if let Some(dir) = path.parent() {
            sync_dir(dir)?;
        }
        let index = FrameIndex::new(&header);
        // Not synced: an index is rebuilt whenever it is missing or short.
        let index_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(index_path)?;
        write_at(&index_file, &FrameIndex::file_header(&header), 0)?;
        Ok(Self {
            path: path.to_path_buf(),
            file,
            index_file,
            header,
            index,
            spacing: Spacing::new(index_spacing_bytes),
            unwritten_index: Vec::new(),
            index_end: Some(INDEX_HEADER_LEN),
            size: FRAME_SEGMENT_HEADER_LEN,
            synced: FRAME_SEGMENT_HEADER_LEN,
            next_index: header.first_index,
            next_offset: header.base_offset,
            last_generation: None,
            poisoned: None,
            staging: Vec::new(),
        })
    }

    /// Reopen a scanned segment for appends. This is where a torn tail is
    /// repaired: the file is cut back to the last whole frame and synced
    /// before any frame goes after it, and the index is rewritten from the
    /// scan.
    pub fn reopen(path: &Path, index_path: &Path, scan: FrameScan) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        if file.metadata()?.len() != scan.valid_bytes {
            file.set_len(scan.valid_bytes)?;
        }
        sync_data(&file)?;
        scan.index.persist(index_path, &scan.header)?;
        let index_file = OpenOptions::new().write(true).open(index_path)?;
        let index_end =
            INDEX_HEADER_LEN + scan.index.entries().len() as u64 * FRAME_INDEX_ENTRY_LEN;
        Ok(Self {
            path: path.to_path_buf(),
            file,
            index_file,
            header: scan.header,
            index: scan.index,
            spacing: scan.spacing,
            unwritten_index: Vec::new(),
            index_end: Some(index_end),
            size: scan.valid_bytes,
            synced: scan.valid_bytes,
            next_index: scan.next_index,
            next_offset: scan.next_offset,
            last_generation: scan.last_generation,
            poisoned: None,
            staging: Vec::new(),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn header(&self) -> &FrameSegmentHeader {
        &self.header
    }

    pub fn index(&self) -> &FrameIndex {
        &self.index
    }

    /// The Raft index the next frame must have.
    pub fn next_index(&self) -> u64 {
        self.next_index
    }

    /// The lowest base offset the next frame may have.
    pub fn next_offset(&self) -> Offset {
        self.next_offset
    }

    /// Bytes written, header included: the end of the last whole frame.
    pub fn size_bytes(&self) -> u64 {
        self.size
    }

    /// Bytes known to be on the device.
    pub fn synced_bytes(&self) -> u64 {
        self.synced
    }

    /// Write `frames` after the last one, in one write. Not durable until
    /// [`Self::sync`]. A frame that does not follow the one before it is
    /// refused before anything is written.
    pub fn append(&mut self, frames: &[Frame]) -> Result<()> {
        self.check_usable()?;
        let (mut index, mut offset, mut generation) =
            (self.next_index, self.next_offset, self.last_generation);
        for frame in frames {
            frame.check().map_err(StorageError::Unsupported)?;
            if frame.index != index {
                return Err(StorageError::Unsupported(
                    "frame index does not follow the log",
                ));
            }
            if frame.base_offset < offset {
                return Err(StorageError::Unsupported(
                    "frame starts below the end of the frame before it",
                ));
            }
            if generation.is_some_and(|last| frame.generation < last) {
                return Err(StorageError::Unsupported("frame generation fell"));
            }
            index += 1;
            offset = frame.end_offset().ok_or(StorageError::Unsupported(
                "frame offsets run past the largest offset",
            ))?;
            generation = Some(frame.generation);
        }
        self.staging.clear();
        let mut positions = Vec::with_capacity(frames.len());
        for frame in frames {
            let at = self.size + self.staging.len() as u64;
            positions.push((at, encode_frame(&mut self.staging, frame)));
        }
        if let Err(err) = write_at(&self.file, &self.staging, self.size) {
            self.poisoned = Some(format!("frame write failed: {err}"));
            return Err(err.into());
        }
        self.size += self.staging.len() as u64;
        for (frame, (position, len)) in frames.iter().zip(positions) {
            let entry = FrameIndexEntry {
                index: frame.index,
                base_offset: frame.base_offset,
                position,
            };
            if let Some(entry) = self.spacing.observe(entry, len) {
                self.index.push(entry);
                self.unwritten_index.extend_from_slice(&entry.encode());
            }
        }
        (self.next_index, self.next_offset, self.last_generation) = (index, offset, generation);
        Ok(())
    }

    /// Make every written frame durable. A failure poisons the writer.
    pub fn sync(&mut self) -> Result<()> {
        self.check_usable()?;
        if let Err(err) = sync_data(&self.file) {
            self.poisoned = Some(format!("frame sync failed: {err}"));
            return Err(StorageError::SyncFailed(err.to_string()));
        }
        self.synced = self.size;
        // Handed to the OS, not synced: a lost entry costs a rebuild.
        if let Some(at) = self.index_end
            && !self.unwritten_index.is_empty()
        {
            self.index_end = write_at(&self.index_file, &self.unwritten_index, at)
                .ok()
                .map(|()| at + self.unwritten_index.len() as u64);
            self.unwritten_index.clear();
        }
        Ok(())
    }

    fn check_usable(&self) -> Result<()> {
        match &self.poisoned {
            Some(reason) => Err(StorageError::Poisoned {
                shard: self.path.display().to_string(),
                reason: reason.clone(),
            }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests;
