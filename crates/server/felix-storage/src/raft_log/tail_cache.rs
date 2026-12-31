//! The newest entries, as the records they were appended as.
//!
//! Replication reads an entry right after it is appended. Serving it from
//! here hands back the appender's own bytes with no read of the segment.
//!
//! Apply reads every committed entry back too. Entries the state machine
//! has not applied yet stay past the per-log capacity, up to a hard bound,
//! so a commit far ahead of apply is not read back from the segments.
//!
//! Every log of a broker draws on one [`TailBudget`], so thousands of
//! groups cannot each hold a full cache. A dropped cache is always safe: a
//! read that finds nothing goes to the segments.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use crate::log::{Index, LogRecord, Offset, ProducerBatch, RecordMark};
use crate::metrics_names::RAFT_TAIL_CACHE_BYTES;

/// Record bytes kept per log. A read below them goes to the segments.
/// Small under test, so the adapter's tests read from both.
const CAPACITY_BYTES: u64 = if cfg!(test) { 2 << 10 } else { 4 << 20 };

/// Record bytes kept per log while they are still to be applied. A commit
/// can run this far ahead of apply before apply reads from the segments.
const UNAPPLIED_BYTES: u64 = if cfg!(test) { 16 << 10 } else { 64 << 20 };

/// A byte budget for the tail caches of every Raft log that shares it.
///
/// An append adds to one atomic total and nothing else while the total is
/// under the limit, and every log keeps what it may hold however many logs
/// there are. A log sheds applied records only when it appends, so one idle
/// after a burst holds up to 64 MiB until it appends again or a pass
/// empties it. Only when the total goes over the limit does an append run
/// an eviction pass, one at a time, so one pass serves many appends. The pass walks logs from the least recently appended until the
/// total is at the low-water mark (seven eighths of the limit). A log that
/// has not appended since the previous pass is emptied. One that has is
/// trimmed from its oldest records to half of what it holds, keeping at
/// least its newest record, so the entries replication is about to read
/// stay cached. Idle groups give up their bytes first, and when only busy
/// logs are left they all shrink a little.
///
/// The limit is soft: a victim whose lock is busy frees nothing and is
/// passed over until the next pass.
pub struct TailBudget {
    limit: u64,
    held: AtomicU64,
    /// Set by the appender running an eviction pass.
    evicting: AtomicBool,
    /// Full eviction passes run.
    #[cfg(test)]
    passes: AtomicU64,
    /// Orders appends across logs: the least recent is evicted first.
    clock: AtomicU64,
    /// The clock when the previous pass began. A log whose last append is
    /// not after it has been idle since.
    last_pass: AtomicU64,
    /// Taken to register a log and to evict, never on an append under the
    /// limit.
    logs: parking_lot::Mutex<Vec<Weak<Tail>>>,
}

impl TailBudget {
    /// The limit of [`Self::process`]. 64 logs can each hold 4 MiB of
    /// applied records, or 4 logs 64 MiB still to apply. A broker with 2,000 groups holds 256 MiB at most, a quarter
    /// of the 1 GB memory target for the Raft groups of a broker.
    pub const DEFAULT_LIMIT_BYTES: u64 = 256 << 20;

    /// A budget of `limit` bytes.
    pub fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            held: AtomicU64::new(0),
            evicting: AtomicBool::new(false),
            #[cfg(test)]
            passes: AtomicU64::new(0),
            clock: AtomicU64::new(0),
            last_pass: AtomicU64::new(0),
            logs: parking_lot::Mutex::new(Vec::new()),
        })
    }

    /// The budget [`RaftLog::new`](super::RaftLog::new) uses, one for the
    /// process. A process that runs several brokers gives each its own.
    pub fn process() -> Arc<Self> {
        static PROCESS: OnceLock<Arc<TailBudget>> = OnceLock::new();
        Arc::clone(PROCESS.get_or_init(|| Self::new(Self::DEFAULT_LIMIT_BYTES)))
    }

    /// Record bytes held by every log on this budget now.
    pub fn held(&self) -> u64 {
        self.held.load(Ordering::Relaxed)
    }

    /// Publish [`Self::held`] as the `felix_broker_raft_tail_cache_bytes`
    /// gauge.
    pub fn report(&self) {
        metrics::gauge!(RAFT_TAIL_CACHE_BYTES).set(self.held() as f64);
    }

    /// Move the total for a log whose cache went from `before` to `after`
    /// bytes. Called with that cache locked, so each log's changes arrive in
    /// order and the total never goes below zero.
    fn moved(&self, before: u64, after: u64) {
        if after >= before {
            self.held.fetch_add(after - before, Ordering::Relaxed);
        } else {
            self.held.fetch_sub(before - after, Ordering::Relaxed);
        }
    }

    /// Free bytes from the logs appended to least recently until the total
    /// is at the low-water mark, never from `keep`. Logs idle since the
    /// previous pass are emptied first, then the busy ones trimmed. A cache
    /// in use is skipped, not waited for: no log's lock is held while
    /// another's is taken. Does nothing if another append is already running
    /// a pass.
    fn evict(&self, keep: &Tail) {
        if self.evicting.swap(true, Ordering::Acquire) {
            return;
        }
        #[cfg(test)]
        self.passes.fetch_add(1, Ordering::Relaxed);
        let since = self
            .last_pass
            .swap(self.clock.load(Ordering::Relaxed), Ordering::Relaxed);
        // Each log's time is read once: appends move it while this runs,
        // and a sort whose keys change under it may panic.
        let mut victims: Vec<(u64, Arc<Tail>)> = {
            let logs = self.logs.lock();
            logs.iter()
                .filter_map(Weak::upgrade)
                .filter(|log| !std::ptr::eq(Arc::as_ptr(log), keep) && log.held() > 0)
                .map(|log| (log.last_append.load(Ordering::Relaxed), log))
                .collect()
        };
        victims.sort_unstable_by_key(|(appended, _)| *appended);
        let low_water = self.limit - self.limit / 8;
        // Oldest first, so the idle logs are a prefix.
        for (appended, victim) in victims {
            if self.held() <= low_water {
                break;
            }
            if appended <= since {
                victim.free_if_unused(|cache| cache.clear());
            } else {
                victim.free_if_unused(|cache| cache.trim_to(cache.bytes / 2));
            }
        }
        self.evicting.store(false, Ordering::Release);
    }
}

/// An entry stored in [`TailCache`] along with its stream offset span.
/// `record.offset` holds the entry's Raft index so [`Tail::range`] stays
/// indexed by Raft entry index, while `base_offset..next_offset` lets
/// [`Tail::read_records`] serve stream reads by offset.
pub(crate) struct CachedEntry {
    pub(crate) record: LogRecord,
    pub(crate) base_offset: Offset,
    pub(crate) next_offset: Offset,
}

/// The result of serving a stream offset read from [`Tail`].
pub(crate) struct TailRecords {
    pub(crate) records: Vec<LogRecord>,
    pub(crate) seen: Offset,
    pub(crate) full: bool,
    pub(crate) next_index: Index,
}

/// One log's cache and its place in a [`TailBudget`].
#[doc(hidden)]
pub struct Tail {
    budget: Arc<TailBudget>,
    cache: parking_lot::Mutex<TailCache>,
    /// The cache's bytes, readable without its lock.
    bytes: AtomicU64,
    /// The budget's clock at this log's latest append; 0 if it has none.
    last_append: AtomicU64,
    /// The first entry the state machine has still to apply. Records from
    /// here up are kept past [`CAPACITY_BYTES`]. `Offset::MAX` until a
    /// state machine reports.
    unapplied: AtomicU64,
}

impl Tail {
    pub(super) fn new(budget: Arc<TailBudget>) -> Arc<Self> {
        let tail = Arc::new(Self {
            budget,
            cache: parking_lot::Mutex::default(),
            bytes: AtomicU64::new(0),
            last_append: AtomicU64::new(0),
            unapplied: AtomicU64::new(Offset::MAX),
        });
        let mut logs = tail.budget.logs.lock();
        if logs.len() == logs.capacity() {
            logs.retain(|log| log.strong_count() > 0);
        }
        logs.push(Arc::downgrade(&tail));
        drop(logs);
        tail
    }

    fn held(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// Take entries just written. See [`TailCache::extend`].
    pub(super) fn extend(&self, cuts: u64, entries: impl IntoIterator<Item = CachedEntry>) {
        {
            let mut cache = self.cache.lock();
            let before = cache.bytes;
            cache.extend(cuts, entries, self.unapplied.load(Ordering::Relaxed));
            self.bytes.store(cache.bytes, Ordering::Relaxed);
            self.budget.moved(before, cache.bytes);
        }
        let now = self.budget.clock.fetch_add(1, Ordering::Relaxed) + 1;
        self.last_append.store(now, Ordering::Relaxed);
        // The lock above is released: eviction locks other logs' caches.
        if self.budget.held() > self.budget.limit {
            self.budget.evict(self);
        }
    }

    /// The state machine has applied every entry below `next`. Only moves
    /// up, as apply does. What this frees goes at the next append.
    pub(super) fn applied_below(&self, next: Index) {
        let next = next.get();
        let _ = self
            .unapplied
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |at| {
                (at == Offset::MAX || next > at).then_some(next)
            });
    }

    pub(super) fn clear(&self) {
        self.free(self.cache.lock(), |cache| cache.clear());
    }

    /// Shrink the cache with `shrink` unless a read or append has it.
    fn free_if_unused(&self, shrink: impl FnOnce(&mut TailCache)) {
        if let Some(cache) = self.cache.try_lock() {
            self.free(cache, shrink);
        }
    }

    fn free(
        &self,
        mut cache: parking_lot::MutexGuard<'_, TailCache>,
        shrink: impl FnOnce(&mut TailCache),
    ) {
        let before = cache.bytes;
        shrink(&mut cache);
        self.bytes.store(cache.bytes, Ordering::Relaxed);
        self.budget.moved(before, cache.bytes);
    }

    /// See [`TailCache::range`].
    pub(super) fn range(
        &self,
        cuts: u64,
        start: Index,
        end: Index,
        max_bytes: u64,
    ) -> Option<Vec<LogRecord>> {
        self.cache
            .lock()
            .range(cuts, start.get(), end.get(), max_bytes)
    }

    /// See [`TailCache::read_records`].
    pub(crate) fn read_records(
        &self,
        cuts: u64,
        start: Offset,
        max_bytes: usize,
        cap: usize,
    ) -> Option<TailRecords> {
        self.cache.lock().read_records(cuts, start, max_bytes, cap)
    }
}

impl Drop for Tail {
    fn drop(&mut self) {
        let bytes = self.cache.get_mut().bytes;
        self.budget.moved(bytes, 0);
    }
}

#[derive(Default)]
pub(super) struct TailCache {
    /// `DiskLog::cuts` as read before the oldest record here was written.
    /// While the log still reports it, nothing has been cut since, so the
    /// log still holds every record here.
    cuts: u64,
    records: VecDeque<CachedEntry>,
    bytes: u64,
}

impl TailCache {
    /// Take entries just written, keeping at most [`CAPACITY_BYTES`] of
    /// those below `unapplied` and at most [`UNAPPLIED_BYTES`] in all.
    /// `cuts` is the log's count from before the write. Anything held from
    /// before a cut, or not directly below these, is dropped.
    fn extend(
        &mut self,
        cuts: u64,
        entries: impl IntoIterator<Item = CachedEntry>,
        unapplied: Offset,
    ) {
        for entry in entries {
            let follows = self
                .records
                .back()
                .is_some_and(|last| last.record.offset + 1 == entry.record.offset);
            if self.cuts != cuts || !follows {
                self.clear();
                self.cuts = cuts;
            }
            let size = size_of_record(&entry.record);
            self.bytes += size;
            self.records.push_back(entry);
        }
        self.shed(unapplied);
    }

    /// Drop the oldest records past the capacity, unless they are still to
    /// be applied and the cache is under [`UNAPPLIED_BYTES`]. A newest
    /// record that alone is over what it may keep goes too.
    fn shed(&mut self, unapplied: Offset) {
        let over = |cache: &Self, offset: Offset| {
            cache.bytes > UNAPPLIED_BYTES || (cache.bytes > CAPACITY_BYTES && offset < unapplied)
        };
        while self.records.len() > 1 {
            match self.records.front() {
                Some(oldest) if over(self, oldest.record.offset) => self.pop_oldest(),
                _ => break,
            }
        }
        if self
            .records
            .back()
            .is_some_and(|newest| over(self, newest.record.offset))
        {
            self.clear();
        }
    }

    /// Drop the oldest records until at most `bytes` are held, though never
    /// the newest one.
    fn trim_to(&mut self, bytes: u64) {
        while self.bytes > bytes && self.records.len() > 1 {
            self.pop_oldest();
        }
    }

    fn pop_oldest(&mut self) {
        if let Some(oldest) = self.records.pop_front() {
            self.bytes -= size_of_record(&oldest.record);
        }
    }

    fn clear(&mut self) {
        self.records.clear();
        self.bytes = 0;
    }

    /// The records from `start` up to `end`, or as many of them as are
    /// held and fit in `max_bytes`, though always the first. `None` unless
    /// the one at `start` is held and the log's count of cuts is still
    /// `cuts`.
    fn range(
        &self,
        cuts: u64,
        start: Offset,
        end: Offset,
        max_bytes: u64,
    ) -> Option<Vec<LogRecord>> {
        if self.cuts != cuts {
            return None;
        }
        let skip = start.checked_sub(self.records.front()?.record.offset)?;
        let skip = usize::try_from(skip).ok()?;
        if skip >= self.records.len() {
            return None;
        }
        let take = usize::try_from(end.saturating_sub(start)).unwrap_or(usize::MAX);
        let mut records = Vec::new();
        let mut bytes = 0;
        for entry in self.records.iter().skip(skip).take(take) {
            bytes += size_of_record(&entry.record);
            if !records.is_empty() && bytes > max_bytes {
                break;
            }
            records.push(entry.record.clone());
        }
        Some(records)
    }

    /// Stream records from offset `start`, skipping trims, mirroring
    /// `FrameStore`'s `read_records_into` for the retained tail. Returns
    /// `None` if `cuts` moved, the cache is empty, `start` is below the
    /// oldest retained entry, or a packed batch cannot be decoded.
    fn read_records(
        &self,
        cuts: u64,
        start: Offset,
        max_bytes: usize,
        cap: usize,
    ) -> Option<TailRecords> {
        if self.cuts != cuts || self.records.is_empty() {
            return None;
        }
        let front = self.records.front()?;
        let back = self.records.back()?;
        if start < front.base_offset {
            return None;
        }
        let next_index = Index::new(back.record.offset + 1);
        let from = self.records.partition_point(|e| e.next_offset <= start);
        let mut read = Vec::new();
        let mut bytes = 0usize;
        let mut seen = start;
        let mut full = false;
        'entries: for entry in self.records.iter().skip(from) {
            if entry.next_offset == entry.base_offset {
                seen = seen.max(entry.next_offset);
                continue;
            }
            match &entry.record.mark {
                RecordMark::Batch(batch) => {
                    let unpacked =
                        crate::segment::frame::unpack_records(&entry.record.payload, batch.count)
                            .ok()?;
                    for (pos, rec) in (0..batch.count).zip(unpacked) {
                        let offset = entry.base_offset + u64::from(pos);
                        if offset < start {
                            continue;
                        }
                        seen = seen.max(offset.saturating_add(1));
                        let mark = if !batch.sequenced {
                            RecordMark::None
                        } else if pos == 0 {
                            RecordMark::Opens(ProducerBatch {
                                producer_id: batch.producer_id,
                                sequence: batch.sequence,
                                len: batch.count,
                            })
                        } else {
                            RecordMark::Continues
                        };
                        bytes += rec.payload.len();
                        read.push(LogRecord {
                            offset,
                            timestamp_micros: rec.timestamp_micros,
                            checksum: 0,
                            payload: rec.payload,
                            mark,
                            publisher: rec.publisher,
                            headers: rec.headers.map(Box::new),
                            generation: entry.record.generation,
                        });
                        if bytes >= max_bytes || read.len() >= cap {
                            full = true;
                            break 'entries;
                        }
                    }
                }
                mark => {
                    let offset = entry.base_offset;
                    if offset >= start {
                        seen = seen.max(offset.saturating_add(1));
                        if !mark.is_trim() {
                            let mut rec = entry.record.clone();
                            rec.offset = offset;
                            rec.checksum = 0;
                            if matches!(
                                mark,
                                RecordMark::GenerationStart
                                    | RecordMark::Membership
                                    | RecordMark::Group
                                    | RecordMark::OffsetRule
                            ) {
                                rec.timestamp_micros = 0;
                            }
                            bytes += rec.payload.len();
                            read.push(rec);
                            if bytes >= max_bytes || read.len() >= cap {
                                full = true;
                                break 'entries;
                            }
                        }
                    }
                }
            }
            seen = seen.max(entry.next_offset);
        }
        Some(TailRecords {
            records: read,
            seen,
            full,
            next_index,
        })
    }
}

fn size_of_record(record: &LogRecord) -> u64 {
    let headers = record.headers.as_ref().map_or(0, |headers| headers.len());
    let publisher = record
        .publisher
        .as_ref()
        .map_or(0, |publisher| publisher.len());
    (std::mem::size_of::<LogRecord>() + record.payload.len() + headers + publisher) as u64
}

#[cfg(test)]
mod tests;
