//! Appends batch frames to one segment.
//!
//! Frames only ever go after the last whole one; nothing already written is
//! changed. A failed write or sync poisons the writer: the bytes it left are
//! judged by the next scan, and a retried fsync could report pages the kernel
//! already dropped.

use std::path::{Path, PathBuf};

use crate::encryption::SegmentKey;
use crate::fs::{File, OpenOptions};
use crate::io::{preallocate, sync_data, sync_dir, write_at};
use crate::log::{Index, Offset};
use crate::metrics_names;
use crate::segment::format::INDEX_HEADER_LEN;
use crate::segment::frame::index::{FRAME_INDEX_ENTRY_LEN, FrameIndex, FrameIndexEntry, Spacing};
use crate::segment::frame::scan::FrameScan;
use crate::segment::frame::{
    FRAME_SEGMENT_HEADER_LEN, FrameSegmentHeader, MAX_FRAME_BYTES, SEAL_TAG_LEN, Seal, WriteFrame,
};
use crate::segment::reservation::{Extension, Reservation};
use crate::{Result, StorageError};

/// The writer of one segment of batch frames.
#[derive(Debug)]
pub struct FrameWriter {
    path: PathBuf,
    /// Shared so a sync can run without the writer: see [`Self::sync_point`].
    file: std::sync::Arc<File>,
    index_file: File,
    header: FrameSegmentHeader,
    index: FrameIndex,
    spacing: Spacing,
    /// Index entries not yet handed to the OS.
    unwritten_index: Vec<FrameIndexEntry>,
    /// Where the next index entry goes, or `None` once a write to the index
    /// failed. After that the file may end inside an entry, so nothing more
    /// is added and the next open rebuilds it.
    index_end: Option<u64>,
    size: u64,
    synced: u64,
    next_index: Index,
    next_offset: Offset,
    last_generation: Option<u64>,
    poisoned: Option<String>,
    staging: Vec<u8>,
    /// Blocks reserved ahead of the frames, grown as they fill, as a record
    /// segment's are. An append only notes an extension that comes due; the
    /// caller applies it off the append path (see [`Self::take_extensions`]).
    reservation: Reservation,
    extensions: Vec<Extension>,
    /// The key a sealed segment's bodies are sealed under.
    key: Option<SegmentKey>,
    /// Whether frames may go after the last one. A sealed segment takes
    /// frames only from the writer that created it: once reopened, cut or
    /// failed mid-write, the bytes past its end may already be on the disk
    /// under the same key and positions, so the next frame goes into a new
    /// segment with a new salt. See `docs/encryption-at-rest-design.md`,
    /// "Why the position is a safe nonce".
    appendable: bool,
}

/// A segment file made ahead of a roll: preallocated, with no header yet.
/// [`FrameWriter::activate`] writes the header and starts appending to it.
#[derive(Debug)]
pub struct BlankSegment {
    path: PathBuf,
    reserved: u64,
    file: File,
}

impl BlankSegment {
    /// Create an empty file at `path`, reserving `reserve_bytes` after where
    /// the header will go. With `sync_entry` the directory entry is synced
    /// too. The file has no header, so recovery never takes it for a
    /// segment.
    pub fn create(path: &Path, reserve_bytes: u64, sync_entry: bool) -> Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        preallocate(&file, FRAME_SEGMENT_HEADER_LEN, reserve_bytes)?;
        if sync_entry && let Some(dir) = path.parent() {
            sync_dir(dir)?;
        }
        Ok(Self {
            path: path.to_path_buf(),
            reserved: reserve_bytes,
            file,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl FrameWriter {
    /// Create the segment at `path` and its index at `index_path`, reserving
    /// `reserve_bytes` of blocks for it. The header is synced, with the
    /// directory entry, before this returns. A sealed header takes the
    /// segment's key as `key`, and a plaintext one none.
    pub fn create(
        path: &Path,
        index_path: &Path,
        header: FrameSegmentHeader,
        key: Option<SegmentKey>,
        reserve_bytes: u64,
        index_spacing_bytes: u64,
    ) -> Result<Self> {
        check_key(&header, key.as_ref())?;
        let header_len = header.encoded_len();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(path)?;
        write_at(&file, &header.encode(), 0)?;
        // Reserves blocks without moving the end of the file, so a scan
        // still finds the valid bytes ending at EOF.
        preallocate(&file, header_len, reserve_bytes)?;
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
        let file = std::sync::Arc::new(file);
        let claimed = header_len + reserve_bytes;
        Ok(Self {
            path: path.to_path_buf(),
            reservation: Reservation::new(std::sync::Arc::clone(&file), claimed, claimed),
            extensions: Vec::new(),
            file,
            index_file,
            header,
            index,
            spacing: Spacing::new(index_spacing_bytes),
            unwritten_index: Vec::new(),
            index_end: Some(INDEX_HEADER_LEN),
            size: header_len,
            synced: header_len,
            next_index: header.first_index,
            next_offset: header.base_offset,
            last_generation: None,
            poisoned: None,
            staging: Vec::new(),
            key,
            appendable: true,
        })
    }

    /// Write `header` into `blank` and append to it, with its index at
    /// `index_path`. Nothing is synced: the caller syncs the header with the
    /// frames after it. `key` is as for [`Self::create`].
    pub fn activate(
        blank: BlankSegment,
        index_path: &Path,
        header: FrameSegmentHeader,
        key: Option<SegmentKey>,
        index_spacing_bytes: u64,
    ) -> Result<Self> {
        check_key(&header, key.as_ref())?;
        let header_len = header.encoded_len();
        write_at(&blank.file, &header.encode(), 0)?;
        let index_file = OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .open(index_path)?;
        write_at(&index_file, &FrameIndex::file_header(&header), 0)?;
        let file = std::sync::Arc::new(blank.file);
        let claimed = header_len + blank.reserved;
        Ok(Self {
            path: blank.path,
            reservation: Reservation::new(std::sync::Arc::clone(&file), claimed, claimed),
            extensions: Vec::new(),
            file,
            index_file,
            index: FrameIndex::new(&header),
            header,
            spacing: Spacing::new(index_spacing_bytes),
            unwritten_index: Vec::new(),
            index_end: Some(INDEX_HEADER_LEN),
            size: header_len,
            synced: 0,
            next_index: header.first_index,
            next_offset: header.base_offset,
            last_generation: None,
            poisoned: None,
            staging: Vec::new(),
            key,
            appendable: true,
        })
    }

    /// Reopen a scanned segment for appends. This is where a torn tail is
    /// repaired: the file is cut back to the last whole frame and synced
    /// before any frame goes after it, and the index is rewritten from the
    /// scan. A sealed segment is repaired the same way and then takes no more
    /// frames: see [`Self::takes_appends`].
    pub fn reopen(path: &Path, index_path: &Path, scan: FrameScan) -> Result<Self> {
        let file = OpenOptions::new().read(true).write(true).open(path)?;
        let truncated = file.metadata()?.len() != scan.valid_bytes;
        if truncated {
            file.set_len(scan.valid_bytes)?;
            sync_data(&file)?;
        }
        scan.index.persist(index_path, &scan.header)?;
        let index_file = OpenOptions::new().write(true).open(index_path)?;
        let index_end =
            INDEX_HEADER_LEN + scan.index.entries().len() as u64 * FRAME_INDEX_ENTRY_LEN;
        let file = std::sync::Arc::new(file);
        let appendable = scan.header.seal.is_none();
        Ok(Self {
            path: path.to_path_buf(),
            file: std::sync::Arc::clone(&file),
            index_file,
            header: scan.header,
            index: scan.index,
            spacing: scan.spacing,
            unwritten_index: Vec::new(),
            index_end: Some(index_end),
            size: scan.valid_bytes,
            synced: if truncated { scan.valid_bytes } else { 0 },
            next_index: scan.next_index,
            next_offset: scan.next_offset,
            last_generation: scan.last_generation,
            poisoned: None,
            staging: Vec::new(),
            // Whatever the file had reserved is unknown: count from the
            // frames, so the first append past them reserves ahead again.
            reservation: Reservation::new(
                std::sync::Arc::clone(&file),
                scan.valid_bytes,
                scan.valid_bytes,
            ),
            extensions: Vec::new(),
            key: None,
            appendable,
        })
    }

    /// Grow the reservation toward `limit` bytes after the header as frames
    /// fill it, doubling it each time they pass half.
    #[cfg(feature = "raft")]
    pub(crate) fn reserve_up_to(mut self, limit: u64) -> Self {
        let claimed = self.reservation.claimed();
        self.reservation = Reservation::new(
            std::sync::Arc::clone(&self.file),
            (self.header.encoded_len() + limit).max(claimed),
            claimed,
        );
        self
    }

    /// The reservation steps that came due since the last call, for the
    /// caller to apply off the append path. A failed one only means later
    /// writes allocate as they go.
    #[cfg(feature = "raft")]
    pub(crate) fn take_extensions(&mut self) -> Vec<Extension> {
        std::mem::take(&mut self.extensions)
    }

    /// Bytes reserved after the header, applied or handed out.
    #[cfg(test)]
    pub(crate) fn reserved_bytes(&self) -> u64 {
        self.reservation.claimed() - self.header.encoded_len()
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The segment's file was renamed to `path`.
    #[cfg(feature = "raft")]
    pub(crate) fn renamed(&mut self, path: PathBuf) {
        self.path = path;
    }

    pub fn header(&self) -> &FrameSegmentHeader {
        &self.header
    }

    pub fn index(&self) -> &FrameIndex {
        &self.index
    }

    /// The segment is done: give up the writer for its index.
    #[cfg(feature = "raft")]
    pub(crate) fn into_index(mut self) -> FrameIndex {
        self.index.shrink();
        self.index
    }

    /// The Raft index the next frame must have.
    pub fn next_index(&self) -> Index {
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

    /// Whether frames may go after the last one. Always for a plaintext
    /// segment; for a sealed one only until it is reopened or a write to it
    /// fails, after which its log rolls to a new segment.
    pub fn takes_appends(&self) -> bool {
        self.appendable
    }

    /// Write `frames` after the last one, in one write. Not durable until
    /// [`Self::sync`]. A frame that does not follow the one before it is
    /// refused before anything is written.
    pub fn append<F: WriteFrame>(&mut self, frames: &[F]) -> Result<()> {
        for frame in frames {
            frame.check().map_err(StorageError::Unsupported)?;
        }
        self.append_checked(frames)
    }

    /// [`Self::append`] of frames the caller has run [`WriteFrame::check`]
    /// on, which is not run again.
    pub(crate) fn append_checked<F: WriteFrame>(&mut self, frames: &[F]) -> Result<()> {
        self.check_usable()?;
        if !self.appendable {
            return Err(StorageError::Unsupported(
                "a sealed segment takes no frames after a reopen or a failed write; roll to a new segment",
            ));
        }
        let (mut index, mut offset, mut generation) =
            (self.next_index, self.next_offset, self.last_generation);
        for frame in frames {
            if self.key.is_some()
                && frame.encoded_len() - 4 + SEAL_TAG_LEN > u64::from(MAX_FRAME_BYTES)
            {
                return Err(StorageError::Unsupported(
                    "frame exceeds the maximum supported size once sealed",
                ));
            }
            if frame.index() != index {
                return Err(StorageError::Unsupported(
                    "frame index does not follow the log",
                ));
            }
            if frame.base_offset() < offset {
                return Err(StorageError::Unsupported(
                    "frame starts below the end of the frame before it",
                ));
            }
            if generation.is_some_and(|last| frame.generation() < last) {
                return Err(StorageError::Unsupported("frame generation fell"));
            }
            index = index.next();
            offset = frame.end_offset().ok_or_else(|| {
                StorageError::Unsupported("frame offsets run past the largest offset")
            })?;
            generation = Some(frame.generation());
        }
        self.staging.clear();
        let mut positions = Vec::with_capacity(frames.len());
        for frame in frames {
            let start = self.staging.len();
            let at = self.size + start as u64;
            let seal = self.key.as_ref().map(|key| Seal { position: at, key });
            let len = frame.encode(&mut self.staging, seal);
            positions.push((at, len));
        }
        if let Err(err) = write_frames(&self.file, &self.staging, self.size) {
            // Some of the bytes may have landed. Cut them back off, so the
            // file ends at the last whole frame and a retry writes the batch
            // once, as a record segment does. A sealed segment takes no
            // retry: the bytes that landed were sealed at the positions a
            // retry would seal different ones at, so the log rolls to a new
            // segment instead. A rewind that fails leaves the file's shape
            // unknown.
            if let Err(rewind) = self.rewind() {
                self.poisoned = Some(format!(
                    "frame write failed ({err}) and could not be rewound to {}: {rewind}",
                    self.size
                ));
                return Err(StorageError::Io(std::io::Error::other(format!(
                    "frame append failed and the segment could not be rewound to {}: {rewind}",
                    self.size
                ))));
            }
            if self.key.is_some() {
                self.appendable = false;
            }
            return Err(err.into());
        }
        self.size += self.staging.len() as u64;
        if let Some(extension) = self.reservation.due(self.size) {
            self.extensions.push(extension);
        }
        let mut records = 0;
        for (frame, (position, len)) in frames.iter().zip(positions) {
            records += u64::from(frame.count());
            let entry = FrameIndexEntry {
                index: frame.index(),
                base_offset: frame.base_offset(),
                position,
            };
            if let Some(entry) = self.spacing.observe(entry, len) {
                self.index.push(entry);
                self.unwritten_index.push(entry);
            }
        }
        (self.next_index, self.next_offset, self.last_generation) = (index, offset, generation);
        metrics::counter!(metrics_names::APPEND_BYTES_TOTAL).increment(self.staging.len() as u64);
        // A write of blanks or other bookkeeping holds no record, and is no
        // batch: a zero sample would drag the batch size down.
        if records > 0 {
            metrics::counter!(metrics_names::APPEND_RECORDS_TOTAL).increment(records);
            metrics::histogram!(metrics_names::APPEND_BATCH_RECORDS).record(records as f64);
        }
        Ok(())
    }

    /// Make every written frame durable. A failure poisons the writer.
    pub fn sync(&mut self) -> Result<()> {
        self.check_usable()?;
        if let Err(err) = crate::io::sync_data_at(crate::io::IoSite::Segment, &self.file) {
            self.poisoned = Some(format!("frame sync failed: {err}"));
            return Err(StorageError::SyncFailed(err.to_string()));
        }
        self.synced_to(self.size);
        Ok(())
    }

    /// The file and how far it is written, for a sync that runs without the
    /// writer: sync the file, then hand the size back to
    /// [`Self::synced_to`]. Appends may go on meanwhile; the sync covers at
    /// least the bytes written before this.
    #[cfg(feature = "raft")]
    pub(crate) fn sync_point(&self) -> Result<(std::sync::Arc<File>, u64)> {
        self.check_usable()?;
        Ok((std::sync::Arc::clone(&self.file), self.size))
    }

    /// A sync from [`Self::sync_point`] covered the file up to `size`.
    pub(crate) fn synced_to(&mut self, size: u64) {
        self.synced = self.synced.max(size);
        // Handed to the OS, not synced: a lost entry costs a rebuild. Only
        // entries for synced frames, so none can name a frame a crash took.
        let covered = self
            .unwritten_index
            .iter()
            .take_while(|entry| entry.position < self.synced)
            .count();
        if let Some(at) = self.index_end
            && covered > 0
        {
            let bytes: Vec<u8> = self.unwritten_index[..covered]
                .iter()
                .flat_map(|entry| entry.encode())
                .collect();
            self.index_end = write_at(&self.index_file, &bytes, at)
                .ok()
                .map(|()| at + bytes.len() as u64);
        }
        self.unwritten_index.drain(..covered);
    }

    fn rewind(&mut self) -> std::io::Result<()> {
        self.file.set_len(self.size)?;
        #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
        if let Some(err) = crate::fault::injected_rewind_failure() {
            return Err(err);
        }
        Ok(())
    }

    #[cfg(feature = "raft")]
    pub(crate) fn is_usable(&self) -> bool {
        self.poisoned.is_none()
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

/// A sealed header needs its segment's key, and a plaintext one has none.
fn check_key(header: &FrameSegmentHeader, key: Option<&SegmentKey>) -> Result<()> {
    match (header.seal.is_some(), key.is_some()) {
        (true, false) => Err(StorageError::Unsupported(
            "a sealed segment cannot be written without its key",
        )),
        (false, true) => Err(StorageError::Unsupported(
            "a plaintext segment takes no key",
        )),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests;

/// Write a batch of frames at `at`. Takes the segment-write fault from
/// `crate::fault`, as a record segment's append does: an injected failure
/// writes half the batch first, like a disk that fills mid-batch.
fn write_frames(file: &File, bytes: &[u8], at: u64) -> std::io::Result<()> {
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    {
        crate::fault::refresh();
        if let Some(err) = crate::fault::injected_write_failure(crate::io::IoSite::Segment) {
            write_at(file, &bytes[..bytes.len() / 2], at)?;
            return Err(err);
        }
    }
    write_at(file, bytes, at)
}
