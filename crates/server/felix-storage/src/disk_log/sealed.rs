//! Sealed segments, and the bounded cache of their open files and indexes.
//!
//! A log keeps only a descriptor per sealed segment. The file descriptor and
//! the sparse index a read needs are loaded on first use and held in a
//! [`SealedFiles`] cache shared by every log opened with the same
//! `LogConfig::sealed_cache` (or under one provider), which evicts the
//! least recently used once it holds `LogConfig::max_open_sealed_segments`.
//! A Raft log of frames keeps its indexes in the same cache
//! (`raft_log/frame_log/sealed_index.rs`).
//!
//! Without the bound, memory and descriptors grow with retained data rather
//! than with what is being read: a sparse index is about 1/256 of its segment,
//! and every sealed segment held a descriptor open for the life of the process.
//!
//! Each [`SealedEntry`] has a key no other entry ever reuses, so a read planned
//! before a truncation or a deletion can only ever load into a key nothing will
//! look up again. It cannot put a stale index where a later segment with the
//! same id would find it.

use felix_common::random::HashMap;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

use parking_lot::Mutex;

use crate::encryption::SegmentKeys;
use crate::log::{LogConfig, Offset, SegmentDescriptor};
#[cfg(feature = "raft")]
use crate::segment::frame::index::FrameIndex;
use crate::segment::{
    ReadBudget, SEGMENT_HEADER_LEN, ScanStart, SegmentReader, SparseIndex, TrimRecords,
    index_file_name, scan_segment, segment_file_name,
};
use crate::{Result, metrics_names};

/// Keys for [`SealedEntry`], unique for the life of the process.
static NEXT_KEY: AtomicU64 = AtomicU64::new(1);

/// A finished segment, as the log holds it between reads.
#[derive(Debug)]
pub(crate) struct SealedEntry {
    pub(crate) descriptor: SegmentDescriptor,
    /// The generation of its last record of a known writer: the floor for
    /// the segment after it when a truncation empties that one.
    pub(crate) last_generation: Option<u64>,
    key: u64,
    /// Set once the log lets go of the entry (deleted, truncated, closed).
    /// A read in flight may still open it, and must not cache the handle.
    forgotten: Arc<AtomicBool>,
}

impl SealedEntry {
    pub(crate) fn new(descriptor: SegmentDescriptor) -> Self {
        Self {
            descriptor,
            last_generation: None,
            key: SealedFiles::next_key(),
            forgotten: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(crate) fn with_last_generation(mut self, generation: Option<u64>) -> Self {
        self.last_generation = generation;
        self
    }

    /// Offset one past the last record, matching `SegmentWriter::next_offset`.
    pub(crate) fn next_offset(&self) -> Offset {
        // A sealed segment always holds at least one record, so `last_offset`
        // is real rather than the empty-segment placeholder.
        self.descriptor.last_offset + 1
    }

    /// Everything needed to open this segment later, without the lock that
    /// guards the segment list.
    pub(crate) fn locator(&self, dir: &Path, config: &LogConfig) -> SealedLocator {
        SealedLocator {
            key: self.key,
            forgotten: Arc::clone(&self.forgotten),
            dir: dir.to_path_buf(),
            descriptor: self.descriptor.clone(),
            index_spacing_bytes: config.index_spacing_bytes,
            keys: config.keys.clone(),
        }
    }
}

/// Where a sealed segment is, captured under the segment lock so it can be
/// opened after it is released.
#[derive(Debug, Clone)]
pub(crate) struct SealedLocator {
    key: u64,
    forgotten: Arc<AtomicBool>,
    dir: PathBuf,
    descriptor: SegmentDescriptor,
    index_spacing_bytes: u64,
    /// The shard's open keyring, for a sealed segment.
    keys: Option<SegmentKeys>,
}

impl SealedLocator {
    pub(crate) fn id(&self) -> crate::log::SegmentId {
        self.descriptor.id
    }

    pub(crate) fn valid_bytes(&self) -> u64 {
        self.descriptor.size_bytes
    }

    pub(crate) fn descriptor(&self) -> &SegmentDescriptor {
        &self.descriptor
    }

    pub(crate) fn path(&self) -> PathBuf {
        self.dir.join(segment_file_name(self.descriptor.id))
    }

    /// Timestamp of the segment's first record. Read from just past the
    /// header, so it needs no index.
    pub(crate) fn oldest_timestamp(&self, label: &str) -> Result<Option<u64>> {
        let id = self.descriptor.id;
        let base_offset = self.descriptor.base_offset;
        let reader = SegmentReader::open_with(&self.path(), id, base_offset, self.keys.as_ref())?;
        let mut out = Vec::new();
        // A trim's timestamp is as real as any record's.
        let mut budget = ReadBudget::new(usize::MAX, 1).with_trims(TrimRecords::Include);
        reader.read_from_position(
            SEGMENT_HEADER_LEN,
            base_offset,
            self.valid_bytes(),
            &mut budget,
            label,
            &mut out,
        )?;
        Ok(out.first().map(|record| record.timestamp_micros))
    }

    /// The segment's reader and index, opening them if the cache has neither.
    ///
    /// The open happens outside the cache lock, so a cold segment does not
    /// hold up reads of warm ones. Two readers racing on the same cold segment
    /// may both open it; the first to finish is kept.
    pub(crate) fn open(&self, files: &SealedFiles, label: &str) -> Result<Arc<SealedHandle>> {
        if let Some(handle) = files.get(self.key) {
            return Ok(handle);
        }
        let id = self.descriptor.id;
        let base_offset = self.descriptor.base_offset;
        let path = self.dir.join(segment_file_name(id));
        let reader = SegmentReader::open_with(&path, id, base_offset, self.keys.as_ref())?;
        let index_path = self.dir.join(index_file_name(id));
        let index = match SparseIndex::load(&index_path, base_offset) {
            Some(index) => index,
            None => {
                // Recovery checked the segment at open, so a bad index here is
                // the index's problem. Derived data: rebuild it.
                let outcome = scan_segment(
                    &path,
                    id,
                    label,
                    self.index_spacing_bytes,
                    ScanStart::Full,
                    false,
                )?;
                if let Err(err) = outcome.index.persist(&index_path) {
                    tracing::warn!(shard = label, segment = id, error = %err, "could not rewrite a sealed segment's index");
                }
                if let Err(err) = outcome.known.persist(
                    &self.dir.join(crate::segment::known::known_file_name(id)),
                    base_offset,
                    outcome.valid_bytes,
                ) {
                    tracing::warn!(shard = label, segment = id, error = %err, "could not rewrite a sealed segment's known generations");
                }
                outcome.index
            }
        };
        Ok(files.insert(self.key, &self.forgotten, SealedHandle { reader, index }))
    }

    /// Timestamp of the segment's newest record, for retention by age.
    ///
    /// Uses the cached handle when there is one. Otherwise it opens the file
    /// for this one read and seeks from the index's last entry, rather than
    /// loading a whole index into the cache for a segment that is about to be
    /// deleted.
    pub(crate) fn newest_timestamp(&self, files: &SealedFiles, label: &str) -> Result<Option<u64>> {
        let last_offset = self.descriptor.last_offset;
        let mut out = Vec::new();
        // A trim's timestamp is as real as any record's.
        let mut budget = ReadBudget::new(usize::MAX, 1).with_trims(TrimRecords::Include);
        if let Some(handle) = files.get(self.key) {
            handle.reader.read_from(
                &handle.index,
                last_offset,
                self.valid_bytes(),
                &mut budget,
                label,
                &mut out,
            )?;
        } else {
            let id = self.descriptor.id;
            let base_offset = self.descriptor.base_offset;
            let reader = SegmentReader::open_with(
                &self.dir.join(segment_file_name(id)),
                id,
                base_offset,
                self.keys.as_ref(),
            )?;
            let position = SparseIndex::load_last(&self.dir.join(index_file_name(id)), base_offset)
                .filter(|entry| entry.offset <= last_offset)
                .map_or(SEGMENT_HEADER_LEN, |entry| entry.position);
            reader.read_from_position(
                position,
                last_offset,
                self.valid_bytes(),
                &mut budget,
                label,
                &mut out,
            )?;
        }
        Ok(out.first().map(|record| record.timestamp_micros))
    }
}

/// An open sealed segment: its file and its index.
#[derive(Debug)]
pub(crate) struct SealedHandle {
    pub(crate) reader: SegmentReader,
    pub(crate) index: SparseIndex,
}

/// Memory for loaded indexes that each slot of a [`SealedFiles`] cache brings.
const INDEX_BYTES_PER_SLOT: usize = 1 << 20;

/// What the cache holds for one sealed segment.
#[derive(Debug, Clone)]
enum Cached {
    /// A record segment's open file and index.
    Records(Arc<SealedHandle>),
    /// A frame segment's index. A read of one opens the file for itself.
    #[cfg(feature = "raft")]
    Frames(Arc<FrameIndex>),
}

impl Cached {
    fn index_bytes(&self) -> usize {
        match self {
            Self::Records(handle) => handle.index.heap_bytes(),
            #[cfg(feature = "raft")]
            Self::Frames(index) => index.heap_bytes(),
        }
    }
}

/// The shared, bounded cache of sealed segments' indexes, and of record
/// segments' open files.
///
/// It holds at most `capacity` segments, and at most
/// [`INDEX_BYTES_PER_SLOT`] of index memory for each, all of them together,
/// so a small segment leaves room for a large one. One index is always kept,
/// whatever its size.
///
/// An evicted handle stays usable by whoever already holds it; the file is
/// closed when the last of them lets go.
#[derive(Debug)]
pub(crate) struct SealedFiles {
    capacity: AtomicUsize,
    lru: Mutex<Lru>,
    /// Frame indexes loaded from disk to be cached here.
    #[cfg(test)]
    loads: AtomicU64,
}

#[derive(Debug, Default)]
struct Lru {
    entries: HashMap<u64, (Cached, u64)>,
    /// Last use to key, oldest first.
    order: BTreeMap<u64, u64>,
    clock: u64,
    index_bytes: usize,
}

impl Lru {
    fn remove(&mut self, key: u64) -> Option<Cached> {
        let (cached, used) = self.entries.remove(&key)?;
        self.order.remove(&used);
        self.index_bytes -= cached.index_bytes();
        metrics::gauge!(metrics_names::OPEN_SEALED_SEGMENTS).decrement(1.0);
        Some(cached)
    }
}

impl SealedFiles {
    /// The cache `config` names, or a new one of its own size.
    pub(crate) fn for_config(config: &crate::log::LogConfig) -> Arc<Self> {
        match &config.sealed_cache {
            Some(shared) => Arc::clone(&shared.0),
            None => Self::new(config.max_open_sealed_segments),
        }
    }

    pub(crate) fn new(capacity: usize) -> Arc<Self> {
        Arc::new(Self {
            capacity: AtomicUsize::new(capacity.max(1)),
            lru: Mutex::new(Lru::default()),
            #[cfg(test)]
            loads: AtomicU64::new(0),
        })
    }

    /// Change the bound. A smaller one takes effect as entries are added.
    pub(crate) fn set_capacity(&self, capacity: usize) {
        self.capacity.store(capacity.max(1), Ordering::Relaxed);
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity.load(Ordering::Relaxed)
    }

    /// How many sealed segments are held right now.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.lru.lock().entries.len()
    }

    #[cfg(test)]
    pub(crate) fn index_bytes(&self) -> usize {
        self.lru.lock().index_bytes
    }

    #[cfg(test)]
    pub(crate) fn note_load(&self) {
        self.loads.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn loads(&self) -> u64 {
        self.loads.load(Ordering::Relaxed)
    }

    /// A key no other segment has had, or will have, in this process.
    pub(crate) fn next_key() -> u64 {
        NEXT_KEY.fetch_add(1, Ordering::Relaxed)
    }

    /// Hand over a handle a writer already has, so the segment it just sealed
    /// is warm for the reader most likely to want it next.
    pub(crate) fn seed(&self, entry: &SealedEntry, handle: SealedHandle) {
        self.insert(entry.key, &entry.forgotten, handle);
    }

    /// Forget one segment: it was deleted, or became the active one again.
    /// The entry can never be cached again, so a read that planned before
    /// this cannot leave a handle on a file the log no longer owns.
    pub(crate) fn forget(&self, entry: &SealedEntry) {
        self.forget_key(entry.key, &entry.forgotten);
    }

    /// See [`Self::forget`]. `forgotten` is the segment's own flag, which
    /// [`Self::insert_cached`] checks.
    pub(crate) fn forget_key(&self, key: u64, forgotten: &AtomicBool) {
        // Freed after the lock is let go.
        let _removed = {
            let mut lru = self.lru.lock();
            forgotten.store(true, Ordering::Release);
            lru.remove(key)
        };
    }

    fn get(&self, key: u64) -> Option<Arc<SealedHandle>> {
        match self.get_cached(key)? {
            Cached::Records(handle) => Some(handle),
            #[cfg(feature = "raft")]
            Cached::Frames(_) => None,
        }
    }

    /// The index of the frame segment with `key`, now the most recently used.
    #[cfg(feature = "raft")]
    pub(crate) fn get_frames(&self, key: u64) -> Option<Arc<FrameIndex>> {
        match self.get_cached(key)? {
            Cached::Frames(index) => Some(index),
            Cached::Records(_) => None,
        }
    }

    fn insert(&self, key: u64, forgotten: &AtomicBool, handle: SealedHandle) -> Arc<SealedHandle> {
        let handle = Arc::new(handle);
        match self.insert_cached(key, forgotten, Cached::Records(Arc::clone(&handle))) {
            Some(Cached::Records(existing)) => existing,
            _ => handle,
        }
    }

    /// Cache the index of the frame segment with `key`, unless it is there
    /// or `forgotten` is set. A load holds the segment's own lock, so two
    /// never bring different copies.
    #[cfg(feature = "raft")]
    pub(crate) fn insert_frames(&self, key: u64, forgotten: &AtomicBool, index: Arc<FrameIndex>) {
        self.insert_cached(key, forgotten, Cached::Frames(index));
    }

    fn get_cached(&self, key: u64) -> Option<Cached> {
        let mut lru = self.lru.lock();
        let lru = &mut *lru;
        let (cached, used) = lru.entries.get_mut(&key)?;
        lru.order.remove(used);
        lru.clock += 1;
        *used = lru.clock;
        lru.order.insert(lru.clock, key);
        Some(cached.clone())
    }

    /// Cache `cached` under `key`, evicting what no longer fits. Returns
    /// what the key held already, which stays.
    fn insert_cached(&self, key: u64, forgotten: &AtomicBool, cached: Cached) -> Option<Cached> {
        // Declared before the lock is taken, so files are closed and
        // indexes freed after it is let go.
        let mut evicted = Vec::new();
        let mut lru = self.lru.lock();
        if let Some((existing, _)) = lru.entries.get(&key) {
            return Some(existing.clone());
        }
        // Checked under the lock `forget` takes: the reader still has its
        // handle, but nothing caches it.
        if forgotten.load(Ordering::Acquire) {
            return None;
        }
        lru.clock += 1;
        let used = lru.clock;
        lru.index_bytes += cached.index_bytes();
        lru.entries.insert(key, (cached, used));
        lru.order.insert(used, key);
        metrics::gauge!(metrics_names::OPEN_SEALED_SEGMENTS).increment(1.0);
        let capacity = self.capacity();
        let budget = capacity.saturating_mul(INDEX_BYTES_PER_SLOT);
        while lru.entries.len() > 1 && (lru.entries.len() > capacity || lru.index_bytes > budget) {
            let Some((_, &oldest)) = lru.order.first_key_value() else {
                break;
            };
            evicted.extend(lru.remove(oldest));
        }
        None
    }
}

impl Drop for SealedFiles {
    fn drop(&mut self) {
        let open = self.lru.get_mut().entries.len();
        metrics::gauge!(metrics_names::OPEN_SEALED_SEGMENTS).decrement(open as f64);
    }
}

#[cfg(test)]
mod tests;
