//! The indexes of sealed segments.
//!
//! A log keeps a fixed-size [`Sealed`] for each sealed segment. The sparse
//! index a page of entries needs is loaded by the first read that reaches the
//! segment and held in the [`SealedFiles`] cache, which every log on the
//! broker shares and which evicts the least recently used.
//!
//! A page read that finds a segment's index missing stops with
//! [`ReadError::Cold`]. Its caller lets the log's lock go, loads the index
//! and reads again, so an append never waits for a load. A lookup of one
//! entry loads nothing: it searches the index file in place, and it may run
//! on an async thread. One that finds the file unusable asks the log's
//! [`Repair`] to load the index, which puts the file right.

use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use super::{FrameLogConfig, corrupt, index_path, scan_segment, segment_path};
use crate::disk_log::SealedFiles;
use crate::log::{Index, Offset};
use crate::segment::frame::FrameSegmentHeader;
use crate::segment::frame::index::{FrameIndex, FrameIndexEntry};
use crate::segment::frame::writer::FrameWriter;
use crate::segment::scan::TailRepair;
use crate::{CorruptionKind, Result, StorageError};

/// The entry a read starts from.
#[derive(Debug, Clone, Copy)]
pub(super) enum Seek {
    Index(Index),
    Offset(Offset),
}

impl Seek {
    /// Whether a read may start at `entry`: it is at or below the target.
    fn reaches(self, entry: &FrameIndexEntry) -> bool {
        match self {
            Self::Index(index) => entry.index <= index,
            Self::Offset(offset) => entry.base_offset <= offset,
        }
    }

    /// Whether nothing in the segment lies below the target.
    fn starts(self, header: &FrameSegmentHeader) -> bool {
        match self {
            Self::Index(index) => index <= header.first_index,
            Self::Offset(offset) => offset <= header.base_offset,
        }
    }
}

/// A sealed segment, as its log holds it. Dropping it forgets its cached
/// index for good.
#[derive(Debug)]
pub(super) struct Sealed {
    pub(super) header: FrameSegmentHeader,
    /// Where its last frame ends.
    pub(super) end: u64,
    pub(super) next_index: Index,
    /// The index's last entry: all of it that a read of the newest frames
    /// needs.
    last_entry: Option<FrameIndexEntry>,
    slot: Arc<Slot>,
}

/// A sealed segment's place in the cache. Its key is never reused, so an
/// index loaded for a segment since cut or removed can never be found
/// through the one that takes its name.
#[derive(Debug)]
struct Slot {
    key: u64,
    /// The log let go of the segment: nothing may cache or rewrite its index.
    forgotten: AtomicBool,
    /// A lookup asked for a repair. Once is enough: if that one fails, a page
    /// read tries again and reports why.
    repair_asked: AtomicBool,
    /// Held by the one read that loads the index. The others wait for it
    /// and share what it loaded.
    loading: parking_lot::Mutex<Loading>,
    cache: Arc<SealedFiles>,
}

#[derive(Debug)]
struct Loading {
    /// What the last load gave, while any read or the cache holds it.
    index: Weak<FrameIndex>,
    /// The last entry the index file should have, which tells a stale one.
    last_entry: Option<FrameIndexEntry>,
}

impl Sealed {
    pub(super) fn new(
        cache: &Arc<SealedFiles>,
        header: FrameSegmentHeader,
        index: &FrameIndex,
        end: u64,
        next_index: Index,
    ) -> Self {
        Self {
            header,
            end,
            next_index,
            last_entry: index.entries().last().copied(),
            slot: Arc::new(Slot {
                key: SealedFiles::next_key(),
                forgotten: AtomicBool::new(false),
                repair_asked: AtomicBool::new(false),
                loading: parking_lot::Mutex::new(Loading {
                    index: Weak::new(),
                    last_entry: index.entries().last().copied(),
                }),
                cache: Arc::clone(cache),
            }),
        }
    }

    pub(super) fn of(cache: &Arc<SealedFiles>, writer: &FrameWriter) -> Self {
        Self::new(
            cache,
            *writer.header(),
            writer.index(),
            writer.size_bytes(),
            writer.next_index(),
        )
    }

    /// Cache the index its writer kept, so the reads just behind the tail
    /// need no load.
    pub(super) fn seed(&self, index: FrameIndex) {
        self.slot
            .cache
            .insert_frames(self.slot.key, &self.slot.forgotten, Arc::new(index));
    }

    /// Drop its index from the cache and let no read put it back.
    pub(super) fn forget(&self) {
        self.slot
            .cache
            .forget_key(self.slot.key, &self.slot.forgotten);
    }

    /// Enough of the index for a lookup at `seek`, loading nothing. An index
    /// file that is missing or damaged costs a longer walk of the frames, and
    /// `unusable` is called.
    pub(super) fn lookup(
        &self,
        dir: &Path,
        seek: Seek,
        unusable: impl FnOnce(),
    ) -> IndexRef<'static> {
        if let Some(near) = self.near(seek) {
            return IndexRef::Near(near);
        }
        if let Some(index) = self.slot.cache.get_frames(self.slot.key) {
            return IndexRef::Shared(index);
        }
        let (found, last) = FrameIndex::search_file(
            &index_path(dir, self.header.first_index),
            &self.header,
            |entry| seek.reaches(entry),
        )
        .unwrap_or_default();
        if last != self.last_entry {
            unusable();
        }
        IndexRef::Near(FrameIndex::of_entry(&self.header, found))
    }

    /// Have `repair` load this segment's index, the first time it is asked.
    pub(super) fn ask_for(&self, repair: &Repair, cold: impl FnOnce() -> ColdSegment) {
        if !self.slot.repair_asked.swap(true, Ordering::Relaxed) {
            (repair.0)(cold());
        }
    }

    /// The index for a page read at `seek`, or `None` when it has to be
    /// loaded first.
    pub(super) fn page(&self, seek: Seek, warm: &Warm) -> Option<IndexRef<'static>> {
        if let Some(near) = self.near(seek) {
            return Some(IndexRef::Near(near));
        }
        warm.held(self.slot.key)
            .or_else(|| self.slot.cache.get_frames(self.slot.key))
            .map(IndexRef::Shared)
    }

    /// An index of at most one entry, when that is all `seek` needs: the
    /// target is at the segment's start or past its last index entry.
    fn near(&self, seek: Seek) -> Option<FrameIndex> {
        let last = self.last_entry.filter(|entry| seek.reaches(entry));
        (last.is_some() || seek.starts(&self.header))
            .then(|| FrameIndex::of_entry(&self.header, last))
    }

    pub(super) fn cold(&self, dir: &Path, label: &str, config: &FrameLogConfig) -> ColdSegment {
        ColdSegment {
            dir: dir.to_path_buf(),
            label: label.to_owned(),
            config: config.clone(),
            header: self.header,
            end: self.end,
            next_index: self.next_index,
            slot: Arc::clone(&self.slot),
        }
    }
}

impl Drop for Sealed {
    fn drop(&mut self) {
        self.forget();
    }
}

/// Loads a segment's index somewhere else than the thread that asks, which
/// holds the log's lock.
pub(crate) struct Repair(pub(crate) Box<dyn Fn(ColdSegment) + Send + Sync>);

impl std::fmt::Debug for Repair {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Repair")
    }
}

/// The index one read of a segment uses.
pub(super) enum IndexRef<'a> {
    /// The segment's writer still has it.
    Writer(&'a FrameIndex),
    /// At most one entry of it, which is all the read needs.
    Near(FrameIndex),
    Shared(Arc<FrameIndex>),
}

impl Deref for IndexRef<'_> {
    type Target = FrameIndex;

    fn deref(&self) -> &FrameIndex {
        match self {
            Self::Writer(index) => index,
            Self::Near(index) => index,
            Self::Shared(index) => index,
        }
    }
}

/// Why a page read stopped.
#[derive(Debug)]
pub(crate) enum ReadError {
    /// It needs this segment's index loaded.
    Cold(Box<ColdSegment>),
    Failed(StorageError),
}

impl From<StorageError> for ReadError {
    fn from(err: StorageError) -> Self {
        Self::Failed(err)
    }
}

/// A sealed segment whose index a read needs, captured under the log's lock
/// so it can be loaded without it.
#[derive(Debug)]
pub(crate) struct ColdSegment {
    dir: PathBuf,
    label: String,
    config: FrameLogConfig,
    header: FrameSegmentHeader,
    end: u64,
    next_index: Index,
    slot: Arc<Slot>,
}

/// See [`ColdSegment::load`].
pub(crate) struct Loaded {
    pub(crate) index: Arc<FrameIndex>,
    /// The file was missing or stale, and this came from the frames.
    pub(crate) rebuilt: bool,
}

impl ColdSegment {
    /// Load the index, or wait for the read that is loading it and share
    /// that one. With `share` it goes into the cache.
    ///
    /// It is checked as at open: the file has to be this segment's, end at
    /// the entry the log knows is last, and the frames after that entry have
    /// to check out. Otherwise the index is rebuilt from the frames. When a
    /// damaged frame stops that, a file that is right but for the tail check
    /// is used as it is: each read checks the frames it returns, so only
    /// those that reach the damage fail.
    pub(crate) fn load(&self, share: bool) -> Result<Loaded> {
        let mut loading = self.slot.loading.lock();
        let (index, rebuilt) = match loading.index.upgrade() {
            Some(index) => (index, false),
            None => {
                #[cfg(test)]
                if share {
                    self.slot.cache.note_load();
                }
                let (index, rebuilt) = match self.file_index(loading.last_entry)? {
                    (Some(index), true) => (index, false),
                    (unchecked, _) => self.resolve_rebuild(self.rebuild(), unchecked)?,
                };
                (Arc::new(index), rebuilt)
            }
        };
        if rebuilt {
            loading.last_entry = index.entries().last().copied();
        }
        loading.index = Arc::downgrade(&index);
        if share {
            self.slot
                .cache
                .insert_frames(self.slot.key, &self.slot.forgotten, Arc::clone(&index));
        }
        Ok(Loaded { index, rebuilt })
    }

    /// Settle a rebuild attempt, falling back to an intact on-disk index when
    /// damage or an unreadable tail sector stops the full scan.
    fn resolve_rebuild(
        &self,
        rebuilt: Result<FrameIndex>,
        unchecked: Option<FrameIndex>,
    ) -> Result<(FrameIndex, bool)> {
        match (rebuilt, unchecked) {
            (Ok(index), _) => Ok((index, true)),
            (Err(err @ (StorageError::Corruption(_) | StorageError::Io(_))), Some(index)) => {
                if !self.forgotten() {
                    tracing::warn!(
                        log = self.label,
                        segment = %self.header.first_index,
                        %err,
                        "a sealed segment is damaged; reads fail where they reach it"
                    );
                }
                Ok((index, false))
            }
            (Err(err), _) => Err(err),
        }
    }

    /// Whether the log has let go of the segment since.
    pub(crate) fn forgotten(&self) -> bool {
        self.slot.forgotten.load(Ordering::Acquire)
    }

    /// Replace the index file with `index`. The caller keeps the segment
    /// from being cut or removed meanwhile.
    pub(crate) fn rewrite(&self, index: &FrameIndex) {
        let first = self.header.first_index;
        tracing::warn!(
            log = self.label,
            segment = %first,
            "rewriting a sealed segment's index, which was missing or stale"
        );
        if let Err(err) = index.persist(&index_path(&self.dir, first), &self.header) {
            tracing::warn!(log = self.label, segment = %first, %err, "could not rewrite a frame index");
        }
    }

    /// The index in the file, if that is this segment's and ends where it
    /// should, and whether the frames after its last entry check out.
    fn file_index(
        &self,
        last_entry: Option<FrameIndexEntry>,
    ) -> Result<(Option<FrameIndex>, bool)> {
        let first = self.header.first_index;
        let reader = self
            .config
            .reader(&segment_path(&self.dir, first), first, &self.label)?;
        if *reader.header() != self.header {
            return Err(self.changed());
        }
        let Some((index, true)) =
            FrameIndex::load_checked(&index_path(&self.dir, first), &self.header, self.end)
                .filter(|(index, _)| index.entries().last() == last_entry.as_ref())
        else {
            return Ok((None, false));
        };
        let sound = reader
            .check_tail(&index, self.end)?
            .is_some_and(|tail| tail.last.index.next() == self.next_index);
        Ok((Some(index), sound))
    }

    fn rebuild(&self) -> Result<FrameIndex> {
        let first = self.header.first_index;
        let scan = scan_segment(
            &self.dir,
            &self.label,
            &self.config,
            first,
            TailRepair::default(),
        )?;
        if let Some(tail) = &scan.torn_tail {
            return Err(corrupt(
                &self.label,
                first,
                tail.position,
                tail.cause.clone(),
            ));
        }
        if scan.valid_bytes != self.end || scan.next_index != self.next_index {
            return Err(self.changed());
        }
        Ok(scan.index)
    }

    /// The file no longer holds what it held when it was sealed.
    fn changed(&self) -> StorageError {
        corrupt(
            &self.label,
            self.header.first_index,
            self.end,
            CorruptionKind::Truncated {
                needed: 1,
                available: 0,
            },
        )
    }
}

/// The indexes one read loaded, kept until it is done, so a cache too small
/// for the segments it crosses cannot send it round for ever.
#[derive(Debug, Default)]
pub(crate) struct Warm {
    held: Vec<(u64, Arc<FrameIndex>)>,
}

impl Warm {
    fn held(&self, key: u64) -> Option<Arc<FrameIndex>> {
        self.held
            .iter()
            .rev()
            .find(|(held, _)| *held == key)
            .map(|(_, index)| Arc::clone(index))
    }

    pub(crate) fn hold(&mut self, cold: &ColdSegment, index: Arc<FrameIndex>) {
        self.held.push((cold.slot.key, index));
    }

    /// The page is read. Only the newest segment's index is worth keeping
    /// for the next.
    pub(crate) fn page_done(&mut self) {
        if let Some(newest) = self.held.pop() {
            self.held.clear();
            self.held.push(newest);
        }
    }

    /// Run `read` until every index it needs is loaded, for a caller that
    /// has the log to itself. The loads stay out of the cache: a walk of a
    /// whole log would push out what readers use.
    pub(crate) fn read<T>(
        &mut self,
        mut read: impl FnMut(&Self) -> std::result::Result<T, ReadError>,
    ) -> Result<T> {
        loop {
            match read(self) {
                Ok(page) => {
                    self.page_done();
                    return Ok(page);
                }
                Err(ReadError::Failed(err)) => return Err(err),
                Err(ReadError::Cold(cold)) => {
                    let loaded = cold.load(false)?;
                    self.hold(&cold, loaded.index);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cold_segment() -> (Sealed, ColdSegment, FrameIndex) {
        let header = FrameSegmentHeader {
            base_offset: 1,
            first_index: Index::new(1),
            created_at_micros: 0,
            switched: false,
            seal: None,
        };
        let mut index = FrameIndex::new(&header);
        index.push(FrameIndexEntry {
            index: Index::new(1),
            base_offset: 1,
            position: header.encoded_len(),
        });
        let config = FrameLogConfig {
            segment_bytes: 1024,
            index_spacing_bytes: 256,
            preallocate: false,
            repair_checksum_tail: false,
            verify_all: false,
            keys: None,
        };
        let cache = SealedFiles::new(4);
        let sealed = Sealed::new(&cache, header, &index, 512, Index::new(10));
        let cold = sealed.cold(Path::new("/tmp"), "test", &config);
        (sealed, cold, index)
    }

    #[test]
    fn resolve_rebuild_falls_back_to_intact_index_on_io_and_corruption() {
        let (_sealed, cold, index) = cold_segment();

        // Unreadable sector after the last index entry (`Io`): fall back to
        // the intact index so reads of sound entries before it still succeed.
        let io_err = || StorageError::Io(std::io::Error::from_raw_os_error(libc::EIO));
        let (got, rebuilt) = cold
            .resolve_rebuild(Err(io_err()), Some(index.clone()))
            .expect("io fallback");
        assert_eq!(got, index);
        assert!(!rebuilt);

        // Without an intact index file, `Io` still fails the load.
        let err = cold
            .resolve_rebuild(Err(io_err()), None)
            .expect_err("io without index fails");
        assert!(matches!(err, StorageError::Io(_)), "{err}");

        // Checksum corruption fallback still works, including when forgotten
        // concurrently by a cut.
        _sealed.forget();
        assert!(cold.forgotten());
        let corrupt_err = corrupt(
            "test",
            Index::new(1),
            400,
            CorruptionKind::RecordChecksum {
                expected: 1,
                found: 2,
            },
        );
        let (got, rebuilt) = cold
            .resolve_rebuild(Err(corrupt_err), Some(index.clone()))
            .expect("corruption fallback");
        assert_eq!(got, index);
        assert!(!rebuilt);
    }
}
