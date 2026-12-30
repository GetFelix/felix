//! The mark log at the data root, `raft-marks`: per shard, the copy id its
//! marks belong to, its vote mark and its log mark.
//!
//! A header (magic, version, the root sequence at the last rewrite, crc) and
//! then one frame per synced write: magic, body length, body, crc. A body is
//! the write's sequence and the full marks of every shard it changed, so the
//! last record of a shard is its marks and the highest sequence is the root
//! sequence. Writers queue their changes and one of them writes everything
//! queued with one append and one fsync. The sequence rises once per synced
//! write, and the run witness hears it before any writer returns.
//!
//! A frame that does not decode at the end of the file was never synced, so
//! nobody was answered for it, and the open cuts it. One followed by a frame
//! that decodes is damage, and the open fails. When the file is well past
//! the size of the live marks it is rewritten whole through a temporary.
//!
//! The file is grown with zeros ahead of its frames, [`PADDING`] at a time,
//! and frames are written over the zeros. A write that does not change the
//! file's size or extents needs no journal commit, so most mark syncs are a
//! data flush only and do not queue the segment flushes behind a commit.
//! Zeros never decode as a frame, so the open reads them as the end, as it
//! reads a torn write.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use felix_common::random::{HashMap, HashSet};
use tokio::sync::watch;

use super::{ShardMarks, VoteMark, log_below};
use crate::log::Index;
use crate::raft_log::{LogPoint, LogPositions, state_file};
use crate::run_state::witness;
use crate::{StorageId, metrics_names};

pub(crate) const FILE_NAME: &str = crate::run_state::rotation::RAFT_MARKS;
/// `"FLMK"`.
const MAGIC: u32 = 0x464C_4D4B;
const VERSION: u16 = 1;
/// magic(4) + version(2) + sequence(8) + crc(4).
const HEADER_LEN: usize = 18;
/// `"FLMF"`.
const FRAME_MAGIC: u32 = 0x464C_4D46;
/// magic(4) + body length(4), then the body and a crc(4) over the length
/// and the body.
const FRAME_OVERHEAD: usize = 12;
/// Bounds what a damaged length can claim.
const MAX_BODY: usize = 1 << 30;
const FLAG_LEADER: u8 = 1;
const FLAG_COMMITTED: u8 = 2;
const FLAG_LOG: u8 = 4;
/// No rewrite below this size, so a small root never rewrites.
const COMPACT_FLOOR: u64 = 1 << 20;
/// How far ahead of its frames the file is grown with zeros.
const PADDING: u64 = 64 << 10;
/// How many batch intervals old the batched log marks may get before the
/// batched shards' appends wait for them. A healthy mark write takes
/// milliseconds; this rides out a slow disk's stalls of a few seconds while
/// bounding how far a restored root can trail its log.
pub(crate) const STALL_INTERVALS: u32 = 5;

/// The mark log of one data root. Cheap to clone; every clone is the same
/// log. Opened only by the gate.
#[derive(Clone)]
pub struct MarkLog {
    inner: Arc<Inner>,
}

struct Inner {
    root: PathBuf,
    storage_id: parking_lot::Mutex<StorageId>,
    witness: Option<PathBuf>,
    /// The marks as synced.
    live: parking_lot::RwLock<HashMap<Arc<str>, ShardMarks>>,
    /// The root sequence as synced.
    sequence: AtomicU64,
    queue: parking_lot::Mutex<Queue>,
    writer: tokio::sync::Mutex<Writer>,
    /// See [`MarkLog::run_on`].
    runtime: parking_lot::Mutex<Option<tokio::runtime::Handle>>,
    /// Shards whose log mark is written in batches. Locked before `queue`.
    batched: parking_lot::Mutex<HashMap<Arc<str>, Source>>,
    batcher: AtomicBool,
    /// The batch interval, once a batcher started, so a reopen restarts it.
    batch_interval: parking_lot::Mutex<Option<Duration>>,
    /// Counts reopens, under `failed`'s lock, so a batch that failed before
    /// one does not stop the reopened log.
    reopens: AtomicU64,
    /// Set once a write fails, for callers that cannot wait on the writer.
    failed: parking_lot::Mutex<Option<Arc<str>>>,
    /// True while the batched marks are too old to take another append.
    held: watch::Sender<bool>,
    compact_floor: AtomicU64,
    /// The root's vouched-unsynced marker was synced in this process.
    vouched: AtomicBool,
    /// Held across the marker's write, so callers that arrive while it is
    /// in flight wait for that one instead of each syncing their own.
    vouching: Arc<tokio::sync::Mutex<()>>,
    /// Per-root markers written before an entry or sealed segment lands. Each
    /// flag is set only after a synced write succeeds in this process, never
    /// from file existence alone.
    head_trimmed: RootMarker,
    record_headers: RootMarker,
    encrypted_storage: RootMarker,
    #[cfg(test)]
    vouch_writes: AtomicU64,
    #[cfg(any(test, feature = "fault-injection"))]
    fail_vouch: AtomicBool,
    /// Write-held by a test to stall the marker's sync.
    #[cfg(any(test, feature = "fault-injection"))]
    stall_vouch: Arc<tokio::sync::RwLock<()>>,
    #[cfg(test)]
    stall: tokio::sync::RwLock<()>,
    #[cfg(test)]
    fail_next: AtomicBool,
    /// Every write and reopen fails while set, as on a bad disk.
    #[cfg(any(test, feature = "fault-injection"))]
    fail_writes: AtomicBool,
}

#[derive(Default)]
struct RootMarker {
    written: AtomicBool,
    writing: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    writes: AtomicU64,
}

#[derive(Default)]
struct Queue {
    updates: Vec<Queued>,
    named: HashSet<Arc<str>>,
    /// The write that will take what is queued now.
    next: u64,
}

struct Queued {
    shard: Arc<str>,
    copy: u64,
    update: Update,
}

#[derive(Debug, Clone)]
enum Update {
    Fresh,
    Vote(VoteMark),
    Log(Option<LogPoint>),
    /// Lower the log mark to this id if it is above it.
    LowerLog(Option<LogPoint>),
}

struct Writer {
    file: Option<crate::fs::File>,
    /// Where the frames end.
    len: u64,
    /// The file's size: `len` and the zeros after it.
    size: u64,
    compact_at: u64,
    /// How many writes have been taken from the queue.
    taken: u64,
    /// Set by a failed write or rewrite. Writes from `failed_from` on
    /// failed.
    failed: Option<Arc<str>>,
    failed_from: Option<u64>,
    /// The tickets each earlier failure answered with an error, closed by
    /// the [`MarkLog::reopen`] that ended it.
    failed_before: Vec<std::ops::Range<u64>>,
}

impl Writer {
    /// Whether taken ticket `ticket` was answered with an error.
    fn failed(&self, ticket: u64) -> bool {
        self.failed_from.is_some_and(|from| ticket >= from)
            || self
                .failed_before
                .iter()
                .any(|range| range.contains(&ticket))
    }

    fn failure(&self) -> io::Error {
        io::Error::other(
            self.failed
                .as_deref()
                .unwrap_or("the mark write failed")
                .to_string(),
        )
    }
}

struct Source {
    copy: u64,
    positions: watch::Receiver<LogPositions>,
    /// Truncations in progress: the batch leaves the shard alone.
    held: usize,
}

impl MarkLog {
    /// Open the mark log under `root`, creating it if there is none.
    pub(crate) fn open(
        root: &Path,
        storage_id: StorageId,
        witness: Option<PathBuf>,
    ) -> io::Result<Self> {
        state_file::remove_temporary(root, FILE_NAME)?;
        let path = root.join(FILE_NAME);
        let bytes = match state_file::load(root, FILE_NAME)? {
            Some(bytes) => bytes,
            None => {
                let header = encode_header(0);
                under_id(root, storage_id, || {
                    state_file::store_at(crate::io::IoSite::Mark, root, FILE_NAME, &[&header])
                })?;
                header.to_vec()
            }
        };
        let read = read(&bytes).map_err(|why| damaged(&path, &why))?;
        let file = crate::fs::OpenOptions::new().write(true).open(&path)?;
        let mut size = bytes.len() as u64;
        if bytes[read.valid..].iter().any(|&byte| byte != 0) {
            tracing::warn!(
                path = %path.display(),
                cut = bytes.len() - read.valid,
                "cut a torn write from the end of the mark log"
            );
            file.set_len(read.valid as u64)?;
            crate::io::sync_all_at(crate::io::IoSite::Mark, &file)?;
            size = read.valid as u64;
        }
        let len = read.valid as u64;
        Ok(Self {
            inner: Arc::new(Inner {
                root: root.to_path_buf(),
                storage_id: parking_lot::Mutex::new(storage_id),
                witness,
                live: parking_lot::RwLock::new(read.live),
                sequence: AtomicU64::new(read.sequence),
                queue: parking_lot::Mutex::default(),
                writer: tokio::sync::Mutex::new(Writer {
                    file: Some(file),
                    len,
                    size,
                    compact_at: COMPACT_FLOOR.max(len.saturating_mul(4)),
                    taken: 0,
                    failed: None,
                    failed_from: None,
                    failed_before: Vec::new(),
                }),
                runtime: parking_lot::Mutex::default(),
                batched: parking_lot::Mutex::default(),
                batcher: AtomicBool::new(false),
                batch_interval: parking_lot::Mutex::default(),
                reopens: AtomicU64::new(0),
                failed: parking_lot::Mutex::default(),
                held: watch::channel(false).0,
                compact_floor: AtomicU64::new(COMPACT_FLOOR),
                vouched: AtomicBool::new(false),
                vouching: Arc::default(),
                head_trimmed: RootMarker::default(),
                record_headers: RootMarker::default(),
                encrypted_storage: RootMarker::default(),
                #[cfg(test)]
                vouch_writes: AtomicU64::new(0),
                #[cfg(any(test, feature = "fault-injection"))]
                fail_vouch: AtomicBool::new(false),
                #[cfg(any(test, feature = "fault-injection"))]
                stall_vouch: Arc::default(),
                #[cfg(test)]
                stall: tokio::sync::RwLock::default(),
                #[cfg(test)]
                fail_next: AtomicBool::new(false),
                #[cfg(any(test, feature = "fault-injection"))]
                fail_writes: AtomicBool::new(false),
            }),
        })
    }

    /// The root sequence: how many synced mark writes this root has seen.
    pub fn sequence(&self) -> u64 {
        self.inner.sequence.load(Ordering::Acquire)
    }

    /// The synced marks of `shard`, if the root has any.
    pub fn marks(&self, shard: &str) -> Option<ShardMarks> {
        self.inner.live.read().get(shard).cloned()
    }

    /// The storage id the witness records the sequence under.
    pub fn storage_id(&self) -> StorageId {
        *self.inner.storage_id.lock()
    }

    /// Whether the root's head-trim marker was synced in this process.
    pub fn is_head_trimmed_marked(&self) -> bool {
        self.inner.head_trimmed.written.load(Ordering::Acquire)
    }

    /// Whether the root's record-headers marker was synced in this process.
    pub fn is_record_headers_marked(&self) -> bool {
        self.inner.record_headers.written.load(Ordering::Acquire)
    }

    /// Whether the root's encrypted-storage marker was synced in this process.
    pub fn is_encrypted_storage_marked(&self) -> bool {
        self.inner.encrypted_storage.written.load(Ordering::Acquire)
    }

    /// Sync the root's head-trim marker, once per process.
    pub async fn mark_head_trimmed(&self) -> io::Result<()> {
        self.mark_once(
            |inner| &inner.head_trimmed,
            "head-trim",
            crate::run_state::record_head_trimmed,
        )
        .await
    }

    /// Sync the root's record-headers marker, once per process.
    pub async fn mark_record_headers(&self) -> io::Result<()> {
        self.mark_once(
            |inner| &inner.record_headers,
            "record-headers",
            crate::run_state::record_headers_stored,
        )
        .await
    }

    /// Sync the root's encrypted-storage marker, once per process.
    pub async fn mark_encrypted_storage(&self) -> io::Result<()> {
        self.mark_once(
            |inner| &inner.encrypted_storage,
            "encrypted-storage",
            crate::run_state::record_encrypted_storage,
        )
        .await
    }

    async fn mark_once(
        &self,
        marker: fn(&Inner) -> &RootMarker,
        what: &'static str,
        record: fn(&Path) -> crate::Result<()>,
    ) -> io::Result<()> {
        if marker(&self.inner).written.load(Ordering::Acquire) {
            return Ok(());
        }
        let inner = Arc::clone(&self.inner);
        self.spawn(async move {
            let guard = Arc::clone(&marker(&inner).writing).lock_owned().await;
            if marker(&inner).written.load(Ordering::Acquire) {
                return Ok(());
            }
            felix_common::blocking::spawn(move || {
                let _guard = guard;
                #[cfg(test)]
                marker(&inner).writes.fetch_add(1, Ordering::Relaxed);
                record(&inner.root)
                    .map_err(|err| io::Error::other(format!("record the {what} marker: {err}")))?;
                marker(&inner).written.store(true, Ordering::Release);
                Ok(())
            })
            .await
            .map_err(io::Error::other)?
        })
        .await
        .map_err(io::Error::other)?
    }

    #[cfg(test)]
    pub(crate) fn root_marker_writes(&self) -> (u64, u64, u64) {
        (
            self.inner.head_trimmed.writes.load(Ordering::Relaxed),
            self.inner.record_headers.writes.load(Ordering::Relaxed),
            self.inner.encrypted_storage.writes.load(Ordering::Relaxed),
        )
    }

    /// Sync the root's vouched-unsynced marker, once per process. A copy
    /// calls this before it reports a record written ahead of its fsync, and
    /// says nothing if it fails. See `run_state::record_vouched_unsynced`.
    pub async fn vouch_unsynced(&self) -> io::Result<()> {
        if self.inner.vouched.load(Ordering::Acquire) {
            return Ok(());
        }
        #[cfg(any(test, feature = "fault-injection"))]
        if self.inner.fail_vouch.load(Ordering::Relaxed) {
            return Err(io::Error::other("the vouched-unsynced marker was failed"));
        }
        #[cfg(any(test, feature = "fault-injection"))]
        let _stalled = self.inner.stall_vouch.read().await;
        // Every publish calls this until the first sync lands, and each
        // sync is two full flushes that stall the device for everyone. The
        // guard goes with the write, so a caller that gives up (the commit
        // usually wins its race) does not let the next one start another.
        // On the log's runtime, so a lock handed to a waiter is not held
        // until that waiter's busy thread polls it.
        let inner = Arc::clone(&self.inner);
        self.spawn(async move {
            let vouching = Arc::clone(&inner.vouching).lock_owned().await;
            if inner.vouched.load(Ordering::Acquire) {
                return Ok(());
            }
            felix_common::blocking::spawn(move || {
                let _vouching = vouching;
                #[cfg(test)]
                inner.vouch_writes.fetch_add(1, Ordering::Relaxed);
                crate::run_state::record_vouched_unsynced(&inner.root).map_err(io::Error::other)?;
                inner.vouched.store(true, Ordering::Release);
                Ok(())
            })
            .await
            .map_err(io::Error::other)?
        })
        .await
        .map_err(io::Error::other)?
    }

    /// Run this log's shared work on `runtime` from now on: each write
    /// that answers every queued caller, the batcher and the vouch.
    ///
    /// Every member on the root waits on that work, so it must not run on
    /// the thread of whichever member happened to ask for it. A Raft
    /// broker passes its own runtime, so a member on a busy group thread
    /// (stream groups opening in bulk) cannot hold the writer while its
    /// thread is elsewhere and make a cache group's vote or log mark wait
    /// for that thread (#3503). Without it the work runs on the caller's
    /// runtime.
    pub fn run_on(&self, runtime: tokio::runtime::Handle) {
        *self.inner.runtime.lock() = Some(runtime);
    }

    fn spawn<F>(&self, work: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let runtime = self.inner.runtime.lock().clone();
        match runtime {
            Some(runtime) => runtime.spawn(work),
            None => tokio::spawn(work),
        }
    }

    /// Fail every later [`Self::vouch_unsynced`] that has to write, as a
    /// failed fsync would. For tests.
    #[doc(hidden)]
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn fail_vouch(&self) {
        self.inner.fail_vouch.store(true, Ordering::Relaxed);
    }

    /// Hold every [`Self::vouch_unsynced`] that has to write until the guard
    /// drops, as a slow fsync would. For tests.
    #[doc(hidden)]
    #[cfg(any(test, feature = "fault-injection"))]
    pub async fn stall_vouch(&self) -> tokio::sync::OwnedRwLockWriteGuard<()> {
        Arc::clone(&self.inner.stall_vouch).write_owned().await
    }

    pub(crate) fn root(&self) -> &Path {
        &self.inner.root
    }

    #[cfg(test)]
    pub(crate) fn vouch_writes(&self) -> u64 {
        self.inner.vouch_writes.load(Ordering::Relaxed)
    }

    pub(crate) fn witness_dir(&self) -> Option<&Path> {
        self.inner.witness.as_deref()
    }

    /// Tell the witness the root's sequence under its current storage id.
    pub(crate) fn record_witness(&self) {
        witness::record_sequence(
            &self.inner.root,
            self.inner.witness.as_deref(),
            self.storage_id(),
            self.sequence(),
        );
    }

    /// Why the log stopped, once a write failed. Every later write fails
    /// with it.
    pub fn failure(&self) -> Option<io::Error> {
        self.inner
            .failed
            .lock()
            .as_deref()
            .map(|why| io::Error::other(why.to_string()))
    }

    /// Start the log again after a failed write, once the disk takes
    /// writes: the file is rewritten whole, through a temporary, from the
    /// marks as last synced, and later writes go to it. False if the log
    /// had not failed.
    ///
    /// Nothing is read back from the failed file, and its failed write is
    /// not tried again: after a failed fsync its pages may say anything. The
    /// rewrite is a new file, synced before it replaces the old one. Every
    /// write queued before this fails, as the failure answered it, so a
    /// caller told of a failure is never later told its mark is synced.
    /// Fails, and the log stays stopped, if the rewrite does.
    pub async fn reopen(&self) -> io::Result<bool> {
        let inner = &self.inner;
        let mut writer = inner.writer.lock().await;
        if writer.failed.is_none() && inner.failed.lock().is_none() {
            return Ok(false);
        }
        #[cfg(any(test, feature = "fault-injection"))]
        if inner.fail_writes.load(Ordering::Relaxed) {
            return Err(io::Error::other("an injected write failure"));
        }
        let bytes = {
            let live = inner.live.read();
            let sequence = self.sequence();
            let records: Vec<(&Arc<str>, &ShardMarks)> = live.iter().collect();
            let mut bytes = encode_header(sequence).to_vec();
            if !records.is_empty() {
                bytes.extend(encode_frame(sequence, &records)?);
            }
            bytes
        };
        let root = inner.root.clone();
        let len = bytes.len() as u64;
        let id = self.storage_id();
        let file = felix_common::blocking::spawn(move || {
            under_id(&root, id, || {
                state_file::store_through_faults(&root, FILE_NAME, &bytes)
            })?;
            crate::fs::OpenOptions::new()
                .write(true)
                .open(root.join(FILE_NAME))
        })
        .await
        .map_err(io::Error::other)??;
        {
            let mut queue = inner.queue.lock();
            let dropped = queue.next;
            queue.next += 1;
            queue.named.clear();
            queue.updates.clear();
            let from = writer.failed_from.take().unwrap_or(dropped).min(dropped);
            writer.failed_before.push(from..dropped + 1);
            writer.taken = dropped + 1;
        }
        writer.file = Some(file);
        writer.len = len;
        writer.size = len;
        writer.compact_at = inner
            .compact_floor
            .load(Ordering::Relaxed)
            .max(len.saturating_mul(4));
        let why = writer.failed.take();
        {
            let mut failed = inner.failed.lock();
            *failed = None;
            inner.reopens.fetch_add(1, Ordering::AcqRel);
        }
        drop(writer);
        tracing::warn!(
            path = %inner.root.join(FILE_NAME).display(),
            failed = why.as_deref().unwrap_or("the batched marks were not written"),
            "reopened the mark log from its last synced marks"
        );
        self.hold_appends(false);
        let interval = *inner.batch_interval.lock();
        if let Some(interval) = interval {
            self.start_batcher(interval);
        }
        Ok(true)
    }

    /// Fail every write and reopen while `failing`, as a disk that refuses
    /// writes would. For tests.
    #[doc(hidden)]
    #[cfg(any(test, feature = "fault-injection"))]
    pub fn fail_writes(&self, failing: bool) {
        self.inner.fail_writes.store(failing, Ordering::Relaxed);
    }

    /// Wait while the batched log marks are [`STALL_INTERVALS`] intervals
    /// behind, so a batched log runs at most about `STALL_INTERVALS + 1`
    /// intervals ahead of its mark. Fails once the log stopped.
    pub(crate) async fn caught_up(&self) -> io::Result<()> {
        let mut held = self.inner.held.subscribe();
        loop {
            if let Some(err) = self.failure() {
                return Err(err);
            }
            if !*held.borrow_and_update() {
                return Ok(());
            }
            // The sender lives as long as `self`.
            let _ = held.changed().await;
        }
    }

    fn hold_appends(&self, hold: bool) {
        self.inner
            .held
            .send_if_modified(|held| std::mem::replace(held, hold) != hold);
    }

    /// Whether `other` is this same log: one data root's.
    pub fn same_log(&self, other: &MarkLog) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Marks for `shard` as copy `copy`.
    pub(crate) fn for_copy(&self, shard: Arc<str>, copy: u64) -> CopyMarks {
        CopyMarks {
            log: self.clone(),
            shard,
            copy,
        }
    }

    /// Write fresh marks for a new copy: never voted, no entry. Synced
    /// before this returns.
    pub(crate) async fn fresh(&self, shard: Arc<str>, copy: u64) -> io::Result<()> {
        self.submit(vec![Queued {
            shard,
            copy,
            update: Update::Fresh,
        }])
        .await
    }

    /// Write the flushed position of every batched shard whose position
    /// moved, in one synced write.
    pub async fn mark_batched(&self) -> io::Result<()> {
        let ticket = {
            let mut sources = self.inner.batched.lock();
            // A source whose log is gone is dropped once its last position
            // is marked.
            let live = self.inner.live.read();
            sources.retain(|shard, source| {
                source.positions.has_changed().is_ok()
                    || live.get(shard).is_some_and(|marks| {
                        let flushed = source.positions.borrow().flushed;
                        marks.copy == source.copy && flushed.is_some() && marks.log != flushed
                    })
            });
            // A position of `None` is a log with no append since it opened,
            // not an empty one: a truncation lowers the mark itself.
            let updates: Vec<Queued> = sources
                .iter()
                .filter_map(|(shard, source)| {
                    let flushed = source.positions.borrow().flushed?;
                    let marks = live.get(shard)?;
                    (source.held == 0 && marks.copy == source.copy && marks.log != Some(flushed))
                        .then(|| Queued {
                            shard: Arc::clone(shard),
                            copy: source.copy,
                            update: Update::Log(Some(flushed)),
                        })
                })
                .collect();
            drop(live);
            // Under the sources' lock, so a truncation that holds a shard
            // after this read queues its lower mark after this one.
            self.enqueue_batch(updates)?
        };
        match ticket {
            Some(ticket) => self.wait(ticket).await,
            None => Ok(()),
        }
    }

    /// Run [`Self::mark_batched`] every `interval` until the log is
    /// dropped or a batch fails. Started once per log, so the first batched
    /// shard's interval sets it for the whole root; later calls do nothing.
    /// A failed batch stops the log, and from then on the batched shards'
    /// appends fail too (see [`Self::failure`]). A batch that hangs is not
    /// an error: once the marks are [`STALL_INTERVALS`] intervals old, the
    /// batched shards' appends wait (see [`Self::caught_up`]) until a batch
    /// is written. The check runs once an interval, so a log runs at most
    /// about `STALL_INTERVALS + 1` intervals ahead of its mark.
    pub(crate) fn start_batcher(&self, interval: Duration) {
        *self.inner.batch_interval.lock() = Some(interval);
        if self.inner.batcher.swap(true, Ordering::AcqRel) {
            return;
        }
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
        let limit = interval.saturating_mul(STALL_INTERVALS);
        drop(self.spawn(async move {
            let mut ticks = tokio::time::interval(interval);
            ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // The start of the last batch written: every position flushed
            // before it is marked.
            let mut marked_at = tokio::time::Instant::now();
            loop {
                ticks.tick().await;
                let Some(inner) = weak.upgrade() else {
                    return;
                };
                let log = MarkLog { inner };
                let reopens = log.inner.reopens.load(Ordering::Acquire);
                let started = tokio::time::Instant::now();
                let batch = log.mark_batched();
                tokio::pin!(batch);
                let mut checks = tokio::time::interval_at(started + interval, interval);
                // After a freeze, one late check rather than a burst of them.
                checks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let result = loop {
                    tokio::select! {
                        // A batch that finished is taken before a check that
                        // came due at the same time, so it is never held for.
                        biased;
                        result = &mut batch => break result,
                        _ = checks.tick() => {
                            let age = marked_at.elapsed();
                            metrics::gauge!(metrics_names::RAFT_LOG_MARK_AGE_SECONDS)
                                .set(age.as_secs_f64());
                            tracing::warn!(?age, ?limit, "the batched log marks are behind");
                            if age >= limit {
                                log.hold_appends(true);
                            }
                        }
                    }
                };
                match result {
                    Ok(()) => {
                        marked_at = started;
                        let age = marked_at.elapsed();
                        metrics::gauge!(metrics_names::RAFT_LOG_MARK_AGE_SECONDS)
                            .set(age.as_secs_f64());
                        if age < limit {
                            log.hold_appends(false);
                        } else {
                            // What was flushed during a long write is not
                            // marked yet: write again now, still holding.
                            ticks.reset_immediately();
                        }
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "the batched log marks were not written");
                        if !log.poison(&err, reopens) {
                            // Failed before a reopen: the reopened log goes on.
                            continue;
                        }
                        // Held appends wake to the failure.
                        log.hold_appends(false);
                        return;
                    }
                }
            }
        }));
    }

    /// Make the next write rewrite the file once it is this long. Tests use
    /// it to reach a rewrite without a megabyte of marks.
    #[cfg(test)]
    pub(crate) async fn set_compaction_floor(&self, floor: u64) {
        self.inner.compact_floor.store(floor, Ordering::Relaxed);
        self.inner.writer.lock().await.compact_at = floor;
    }

    /// Hold the writer, as a write in flight does.
    #[cfg(test)]
    pub(crate) async fn hold_writer(&self) -> impl Drop + '_ {
        self.inner.writer.lock().await
    }

    /// Stop the next writes after they leave the queue, before they reach
    /// the file, until the guard drops.
    #[cfg(test)]
    pub(crate) async fn stall_writes(&self) -> impl Drop + '_ {
        self.inner.stall.write().await
    }

    /// Fail the next write as a failed fsync would.
    #[cfg(test)]
    pub(crate) fn fail_next_write(&self) {
        self.inner.fail_next.store(true, Ordering::Relaxed);
    }

    /// How many writes have left the queue.
    #[cfg(test)]
    pub(crate) fn writes_taken(&self) -> u64 {
        self.inner.queue.lock().next
    }

    /// Changes queued for the next write.
    #[cfg(test)]
    pub(crate) fn queued(&self) -> usize {
        self.inner.queue.lock().updates.len()
    }

    #[cfg(test)]
    pub(crate) async fn file_len(&self) -> u64 {
        self.inner.writer.lock().await.len
    }

    async fn submit(&self, updates: Vec<Queued>) -> io::Result<()> {
        match self.enqueue(updates)? {
            Some(ticket) => self.wait(ticket).await,
            None => Ok(()),
        }
    }

    /// Queue `updates`, or `None` when each is already synced and nothing
    /// queued names its shard.
    fn enqueue(&self, updates: Vec<Queued>) -> io::Result<Option<u64>> {
        self.enqueue_with(updates, false)
    }

    /// As [`Self::enqueue`], dropping the positions of shards whose copy
    /// changed since the batch read them: a shard reopened under a new copy
    /// between the read and here. Failing the batch would stop the whole log.
    fn enqueue_batch(&self, updates: Vec<Queued>) -> io::Result<Option<u64>> {
        self.enqueue_with(updates, true)
    }

    /// Queue a batched log position for `shard` as the batch does.
    #[cfg(test)]
    pub(crate) fn enqueue_batched_log(
        &self,
        shard: &str,
        copy: u64,
        point: LogPoint,
    ) -> io::Result<Option<u64>> {
        self.enqueue_batch(vec![Queued {
            shard: Arc::from(shard),
            copy,
            update: Update::Log(Some(point)),
        }])
    }

    fn enqueue_with(
        &self,
        mut updates: Vec<Queued>,
        drop_foreign: bool,
    ) -> io::Result<Option<u64>> {
        let mut queue = self.inner.queue.lock();
        {
            let live = self.inner.live.read();
            // A lowering always waits its turn at the writer: a write in
            // flight has left the queue but not yet reached `live`, and may
            // raise the mark above the cut this lowering is for.
            if updates.iter().all(|queued| {
                !queue.named.contains(&queued.shard)
                    && !matches!(queued.update, Update::LowerLog(_))
                    && is_noop(&live, queued)
            }) {
                return Ok(None);
            }
            let belongs = |queued: &Queued| {
                let fresh_queued = queue.updates.iter().any(|earlier| {
                    earlier.shard == queued.shard
                        && earlier.copy == queued.copy
                        && matches!(earlier.update, Update::Fresh)
                });
                matches!(queued.update, Update::Fresh)
                    || fresh_queued
                    || live
                        .get(&queued.shard)
                        .is_some_and(|marks| marks.copy == queued.copy)
            };
            if drop_foreign {
                updates.retain(|queued| belongs(queued));
                if updates.is_empty() {
                    return Ok(None);
                }
            }
            for queued in &updates {
                if !belongs(queued) {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "{}: the marks of {} do not belong to copy {:016x}",
                            self.inner.root.display(),
                            queued.shard,
                            queued.copy
                        ),
                    ));
                }
            }
        }
        for queued in updates {
            queue.named.insert(Arc::clone(&queued.shard));
            queue.updates.push(queued);
        }
        Ok(Some(queue.next))
    }

    /// Return once write `ticket` is synced, writing it if nobody has.
    ///
    /// The work runs in its own task. A caller that takes the batch answers
    /// for everyone in it, so dropping its future part way would answer the
    /// others before their write is synced and leave the writer without its
    /// file.
    async fn wait(&self, ticket: u64) -> io::Result<()> {
        let log = self.clone();
        self.spawn(async move { log.take_and_write(ticket).await })
            .await
            .map_err(io::Error::other)?
    }

    async fn take_and_write(&self, ticket: u64) -> io::Result<()> {
        let inner = &self.inner;
        let mut writer = inner.writer.lock().await;
        if ticket < writer.taken {
            // Another caller wrote it.
            return if writer.failed(ticket) {
                Err(writer.failure())
            } else {
                Ok(())
            };
        }
        if writer.failed.is_none() {
            writer.failed = inner.failed.lock().clone();
        }
        if writer.failed.is_some() {
            return Err(writer.failure());
        }
        let batch = {
            let mut queue = inner.queue.lock();
            debug_assert_eq!(queue.next, ticket);
            queue.next += 1;
            queue.named.clear();
            std::mem::take(&mut queue.updates)
        };
        writer.taken = ticket + 1;
        // From here the batch's callers are answered from `writer`, so a
        // taker that stops before its write returns Ok must leave it failed.
        let mut taken = Taken {
            log: self,
            writer,
            ticket,
            done: false,
        };
        #[cfg(test)]
        drop(inner.stall.read().await);
        self.write(&mut taken.writer, batch).await?;
        taken.done = true;
        Ok(())
    }

    async fn write(&self, writer: &mut Writer, batch: Vec<Queued>) -> io::Result<()> {
        let inner = &self.inner;
        let mut order: Vec<Arc<str>> = Vec::new();
        let mut changed: HashMap<Arc<str>, ShardMarks> = HashMap::default();
        {
            let live = inner.live.read();
            for Queued {
                shard,
                copy,
                update,
            } in batch
            {
                let current = match changed.get(&shard) {
                    Some(marks) => Some(marks.clone()),
                    None => live.get(&shard).cloned(),
                };
                let Some(next) = apply(current.as_ref(), copy, &update) else {
                    tracing::warn!(%shard, copy, ?update, "a mark for a copy the shard no longer holds was dropped");
                    continue;
                };
                if current.as_ref() == Some(&next) {
                    continue;
                }
                if !changed.contains_key(&shard) {
                    order.push(Arc::clone(&shard));
                }
                changed.insert(shard, next);
            }
        }
        if changed.is_empty() {
            return Ok(());
        }
        let sequence = self.sequence() + 1;
        let records: Vec<(&Arc<str>, &ShardMarks)> =
            order.iter().map(|shard| (shard, &changed[shard])).collect();
        let frame = encode_frame(sequence, &records).map_err(|err| self.fail(writer, err))?;
        #[cfg(test)]
        if inner.fail_next.swap(false, Ordering::Relaxed) {
            return Err(self.fail(writer, io::Error::other("an injected fsync failure")));
        }
        let file = writer
            .file
            .take()
            .expect("a writer that has not failed has its file");
        let root = inner.root.clone();
        let witness_dir = inner.witness.clone();
        let id = self.storage_id();
        let frame_len = frame.len() as u64;
        let at = writer.len;
        let mut frame = frame;
        if at + frame_len > writer.size {
            // Grown in the same write and sync as the frame, so the size
            // and extents the later in-place writes rely on are durable
            // before any of them is answered.
            let size = (at + frame_len + PADDING).next_multiple_of(PADDING);
            frame.resize((size - at) as usize, 0);
        }
        let written_len = frame.len() as u64;
        #[cfg(any(test, feature = "fault-injection"))]
        let refused = inner.fail_writes.load(Ordering::Relaxed);
        #[cfg(not(any(test, feature = "fault-injection")))]
        let refused = false;
        let written = felix_common::blocking::spawn(move || {
            let result = if refused {
                // Half the frame lands, as on a disk that fills mid-write.
                io::Seek::seek(&mut &file, io::SeekFrom::Start(at))
                    .and_then(|_| {
                        io::Write::write_all(&mut &file, &frame[..frame_len as usize / 2])
                    })
                    .and_then(|()| Err(io::Error::other("an injected write failure")))
            } else {
                // Not held across the write: an append after the removal
                // goes to the unlinked file and puts nothing back.
                let step = || crate::disk_log::crash_point::reached(&root);
                still_under(&root, id)
                    .and_then(|()| step())
                    .and_then(|()| io::Seek::seek(&mut &file, io::SeekFrom::Start(at)))
                    .and_then(|_| crate::io::write_all_at(crate::io::IoSite::Mark, &file, &frame))
                    .and_then(|()| step())
                    .and_then(|()| crate::io::sync_data_at(crate::io::IoSite::Mark, &file))
            };
            if result.is_ok() {
                // After the sync and before any writer returns.
                witness::record_sequence(&root, witness_dir.as_deref(), id, sequence);
            }
            (file, result)
        })
        .await
        .map_err(io::Error::other);
        let (file, result) = match written {
            Ok(written) => written,
            Err(err) => return Err(self.fail(writer, err)),
        };
        writer.file = Some(file);
        if let Err(err) = result {
            return Err(self.fail(writer, err));
        }
        writer.len += frame_len;
        writer.size = writer.size.max(at + written_len);
        inner.live.write().extend(changed);
        inner.sequence.store(sequence, Ordering::Release);
        if writer.len >= writer.compact_at {
            self.compact(writer).await?;
        }
        Ok(())
    }

    /// Rewrite the file as its header and one frame of the live marks.
    async fn compact(&self, writer: &mut Writer) -> io::Result<()> {
        let inner = &self.inner;
        let sequence = self.sequence();
        let bytes = {
            let live = inner.live.read();
            let records: Vec<(&Arc<str>, &ShardMarks)> = live.iter().collect();
            let mut bytes = encode_header(sequence).to_vec();
            if !records.is_empty() {
                bytes.extend(encode_frame(sequence, &records)?);
            }
            bytes
        };
        let root = inner.root.clone();
        let len = bytes.len() as u64;
        // The old handle names a file the rename unlinks, so it is dropped
        // either way and a failure stops the log.
        writer.file = None;
        let id = self.storage_id();
        let reopened = felix_common::blocking::spawn(move || {
            under_id(&root, id, || {
                state_file::store_at(crate::io::IoSite::Mark, &root, FILE_NAME, &[&bytes])
            })?;
            crate::fs::OpenOptions::new()
                .write(true)
                .open(root.join(FILE_NAME))
        })
        .await
        .map_err(io::Error::other)
        .and_then(|reopened| reopened);
        match reopened {
            Ok(file) => {
                writer.file = Some(file);
                writer.len = len;
                writer.size = len;
                writer.compact_at = inner
                    .compact_floor
                    .load(Ordering::Relaxed)
                    .max(len.saturating_mul(4));
                Ok(())
            }
            Err(err) => Err(self.fail(writer, err)),
        }
    }

    /// Stop every later write: after a failed write or fsync what is on
    /// disk is unknown, and a retry could report a mark synced that is not.
    fn fail(&self, writer: &mut Writer, err: io::Error) -> io::Error {
        let message: Arc<str> = Arc::from(format!(
            "{}: a mark write failed, so no later one is made: {err}",
            self.inner.root.join(FILE_NAME).display()
        ));
        writer.failed = Some(Arc::clone(&message));
        self.inner
            .failed
            .lock()
            .get_or_insert_with(|| Arc::clone(&message));
        io::Error::new(err.kind(), message.to_string())
    }

    /// Fail the batched shards' appends with `err` at once, and every write
    /// that takes the writer from now on, and end the batcher, unless the
    /// log was reopened since `reopens`. True if it stopped the log.
    fn poison(&self, err: &io::Error, reopens: u64) -> bool {
        let message: Arc<str> = Arc::from(format!(
            "{}: the mark log stopped: {err}",
            self.inner.root.join(FILE_NAME).display()
        ));
        let mut failed = self.inner.failed.lock();
        if self.inner.reopens.load(Ordering::Acquire) != reopens {
            return false;
        }
        failed.get_or_insert(message);
        // Under the lock, so a reopen after this starts another batcher.
        self.inner.batcher.store(false, Ordering::Release);
        true
    }
}

/// A write taken from the queue. Unless it finishes, dropping it fails
/// the writer from its ticket on, so a taker that errors, panics or is
/// aborted (its runtime shut down part way, say) answers its batch with
/// an error instead of an unsynced Ok.
struct Taken<'a> {
    log: &'a MarkLog,
    writer: tokio::sync::MutexGuard<'a, Writer>,
    ticket: u64,
    done: bool,
}

impl Drop for Taken<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        if self.writer.failed.is_none() {
            let _ = self.log.fail(
                &mut self.writer,
                io::Error::other("the write stopped before it finished"),
            );
        }
        self.writer.failed_from.get_or_insert(self.ticket);
    }
}

/// One shard's marks, as the copy `copy` writes them.
#[derive(Clone)]
pub struct CopyMarks {
    log: MarkLog,
    shard: Arc<str>,
    copy: u64,
}

impl CopyMarks {
    pub fn copy(&self) -> u64 {
        self.copy
    }

    pub fn shard(&self) -> &str {
        &self.shard
    }

    pub fn mark_log(&self) -> &MarkLog {
        &self.log
    }

    /// Raise the vote mark to `vote`. Synced, with the witness told, before
    /// this returns.
    pub async fn vote(&self, vote: VoteMark) -> io::Result<()> {
        self.submit(Update::Vote(vote)).await
    }

    /// Set the log mark to `point`, which must be on disk. Synced before
    /// this returns.
    pub async fn log(&self, point: Option<LogPoint>) -> io::Result<()> {
        self.submit(Update::Log(point)).await
    }

    /// [`Self::log`], queued only while `copy` is open and refused with
    /// `Closed` once it is not. A close waits for the queueing, so a reopen
    /// of the copy, and any cut it makes, queues behind it: a set that
    /// came after the cut could leave the mark above the log.
    pub(crate) async fn log_while_open(
        &self,
        copy: &impl crate::raft_log::RaftStore,
        point: Option<LogPoint>,
    ) -> crate::Result<()> {
        let queued = copy.write_while_open(|| {
            self.log.enqueue(vec![Queued {
                shard: Arc::clone(&self.shard),
                copy: self.copy,
                update: Update::Log(point),
            }])
        })?;
        match queued {
            Some(ticket) => self.log.wait(ticket).await.map_err(crate::StorageError::Io),
            None => Ok(()),
        }
    }

    /// Raise the log mark to `point` if it is below it. `point` must be on
    /// disk. Synced before this returns.
    pub(crate) async fn raise_log(&self, point: Option<LogPoint>) -> io::Result<()> {
        let current = self
            .log
            .marks(&self.shard)
            .filter(|marks| marks.copy == self.copy)
            .and_then(|marks| marks.log);
        if log_below(current, point) {
            self.log(point).await
        } else {
            Ok(())
        }
    }

    /// Lower the log mark to `point` if it is above it, before a truncation
    /// cuts the log there, so a crash after the cut leaves no mark above the
    /// log.
    pub(crate) async fn lower_log(&self, point: Option<LogPoint>) -> io::Result<()> {
        self.submit(Update::LowerLog(point)).await
    }

    /// Stop the batch marking this copy's log. For a start, which replaces
    /// a log no member has open. A batch that read the position before this
    /// queued its mark already, so a later lowering lands after it.
    pub(crate) fn forget_batched(&self) {
        let mut sources = self.log.inner.batched.lock();
        if sources
            .get(&self.shard)
            .is_some_and(|source| source.copy == self.copy)
        {
            sources.remove(&self.shard);
        }
    }

    /// Have the batch write this shard's flushed position from `positions`
    /// every `interval`.
    pub(crate) fn batch_from(&self, positions: watch::Receiver<LogPositions>, interval: Duration) {
        self.log.inner.batched.lock().insert(
            Arc::clone(&self.shard),
            Source {
                copy: self.copy,
                positions,
                held: 0,
            },
        );
        self.log.start_batcher(interval);
    }

    /// Keep the batch off this shard until the guard drops.
    pub(crate) fn hold_batched(&self) -> HeldBatch {
        let mut sources = self.log.inner.batched.lock();
        if let Some(source) = sources.get_mut(&self.shard) {
            source.held += 1;
        }
        HeldBatch(self.clone())
    }

    async fn submit(&self, update: Update) -> io::Result<()> {
        self.log
            .submit(vec![Queued {
                shard: Arc::clone(&self.shard),
                copy: self.copy,
                update,
            }])
            .await
    }
}

pub(crate) struct HeldBatch(CopyMarks);

impl Drop for HeldBatch {
    fn drop(&mut self) {
        let mut sources = self.0.log.inner.batched.lock();
        if let Some(source) = sources.get_mut(&self.0.shard) {
            source.held = source.held.saturating_sub(1);
        }
    }
}

/// The marks after `update`, or `None` when they belong to another copy.
fn apply(current: Option<&ShardMarks>, copy: u64, update: &Update) -> Option<ShardMarks> {
    if let Update::Fresh = update {
        return Some(ShardMarks::fresh(copy));
    }
    let mut marks = current.filter(|marks| marks.copy == copy)?.clone();
    match update {
        Update::Fresh => unreachable!("handled above"),
        Update::Vote(vote) => marks.vote = vote.clone(),
        Update::Log(point) => marks.log = *point,
        Update::LowerLog(point) => {
            if log_below(*point, marks.log) {
                marks.log = *point;
            }
        }
    }
    Some(marks)
}

fn is_noop(live: &HashMap<Arc<str>, ShardMarks>, queued: &Queued) -> bool {
    let current = live.get(&queued.shard);
    !matches!(queued.update, Update::Fresh)
        && apply(current, queued.copy, &queued.update).as_ref() == current
}

/// Run `write`, a write of the mark log under `root`, unless the root's
/// storage id is no longer `id`. A rotation removes the mark log and may
/// find one still open, as when the restore check of a start from the
/// control-plane view answers after its members opened. A write after it
/// would put marks back under an id that no copy outside the root names, and
/// the restore gate would hold the root at the next reboot. Refused, the
/// log stops, and so does every vote and append that waits on a mark.
///
/// Under the lock the rotation holds from the removal to the new id, so a
/// write that replaces the file lands wholly before the removal or is
/// refused.
fn under_id(root: &Path, id: StorageId, write: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    let _rotation = crate::run_state::lock_id_records();
    check_id(root, id)?;
    write()
}

/// Fails once the root's storage id is no longer `id` ([`under_id`]).
fn still_under(root: &Path, id: StorageId) -> io::Result<()> {
    let _rotation = crate::run_state::lock_id_records();
    check_id(root, id)
}

fn check_id(root: &Path, id: StorageId) -> io::Result<()> {
    // Only an id that reads as another one refuses: a root with none yet
    // has not been rotated.
    match crate::storage_identity::load(root) {
        Ok(Some(found)) if found != id => Err(io::Error::other(format!(
            "{}: the data root was given the storage id {found} while its mark log was open \
             under {id}",
            root.display()
        ))),
        _ => Ok(()),
    }
}

fn encode_header(sequence: u64) -> [u8; HEADER_LEN] {
    let mut out = [0u8; HEADER_LEN];
    out[0..4].copy_from_slice(&MAGIC.to_be_bytes());
    out[4..6].copy_from_slice(&VERSION.to_be_bytes());
    out[6..14].copy_from_slice(&sequence.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&out[..14]]);
    out[14..].copy_from_slice(&crc.to_be_bytes());
    out
}

fn encode_frame(sequence: u64, records: &[(&Arc<str>, &ShardMarks)]) -> io::Result<Vec<u8>> {
    let too_long = |what: &str| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{what} is too long for a mark"),
        )
    };
    let mut body = Vec::with_capacity(12 + records.len() * 64);
    body.extend_from_slice(&sequence.to_be_bytes());
    body.extend_from_slice(&(records.len() as u32).to_be_bytes());
    for (shard, marks) in records {
        let shard_len = u16::try_from(shard.len()).map_err(|_| too_long("a shard name"))?;
        body.extend_from_slice(&shard_len.to_be_bytes());
        body.extend_from_slice(shard.as_bytes());
        body.extend_from_slice(&marks.copy.to_be_bytes());
        let vote = &marks.vote;
        let mut flags = 0;
        if vote.leader.is_some() {
            flags |= FLAG_LEADER;
        }
        if vote.committed {
            flags |= FLAG_COMMITTED;
        }
        if marks.log.is_some() {
            flags |= FLAG_LOG;
        }
        body.push(flags);
        body.extend_from_slice(&vote.generation.to_be_bytes());
        if let Some(leader) = &vote.leader {
            let len = u16::try_from(leader.len()).map_err(|_| too_long("a leader id"))?;
            body.extend_from_slice(&len.to_be_bytes());
            body.extend_from_slice(leader.as_bytes());
        }
        if let Some(point) = marks.log {
            body.extend_from_slice(&point.term.to_be_bytes());
            body.extend_from_slice(&point.index.get().to_be_bytes());
        }
    }
    if body.len() > MAX_BODY {
        return Err(too_long("a write"));
    }
    let len = (body.len() as u32).to_be_bytes();
    let crc = crate::segment::format::crc32(&[&len, &body]);
    let mut frame = Vec::with_capacity(FRAME_OVERHEAD + body.len());
    frame.extend_from_slice(&FRAME_MAGIC.to_be_bytes());
    frame.extend_from_slice(&len);
    frame.extend_from_slice(&body);
    frame.extend_from_slice(&crc.to_be_bytes());
    Ok(frame)
}

/// What a frame holds.
struct Frame {
    len: usize,
    sequence: u64,
    records: Vec<(Arc<str>, ShardMarks)>,
}

/// The frame at the start of `bytes`, or `None` when there is no whole one
/// that decodes.
fn decode_frame(bytes: &[u8]) -> Option<Frame> {
    let mut at = Cursor(bytes);
    if at.u32()? != FRAME_MAGIC {
        return None;
    }
    let len = at.u32()? as usize;
    if len > MAX_BODY || bytes.len() < FRAME_OVERHEAD + len {
        return None;
    }
    let body = &bytes[8..8 + len];
    let crc = u32::from_be_bytes(bytes[8 + len..12 + len].try_into().ok()?);
    if crate::segment::format::crc32(&[&bytes[4..8], body]) != crc {
        return None;
    }
    let mut at = Cursor(body);
    let sequence = at.u64()?;
    let count = at.u32()?;
    let mut records = Vec::with_capacity(count.min(1 << 16) as usize);
    for _ in 0..count {
        let shard_len = at.u16()? as usize;
        let shard: Arc<str> = Arc::from(std::str::from_utf8(at.take(shard_len)?).ok()?);
        let copy = at.u64()?;
        let flags = at.u8()?;
        if flags & !(FLAG_LEADER | FLAG_COMMITTED | FLAG_LOG) != 0 {
            return None;
        }
        let generation = at.u64()?;
        let leader = if flags & FLAG_LEADER != 0 {
            let len = at.u16()? as usize;
            Some(Arc::from(std::str::from_utf8(at.take(len)?).ok()?))
        } else {
            None
        };
        let log = if flags & FLAG_LOG != 0 {
            Some(LogPoint {
                term: at.u64()?,
                index: Index::new(at.u64()?),
            })
        } else {
            None
        };
        records.push((
            shard,
            ShardMarks {
                copy,
                vote: VoteMark {
                    generation,
                    leader,
                    committed: flags & FLAG_COMMITTED != 0,
                },
                log,
            },
        ));
    }
    if !at.0.is_empty() {
        return None;
    }
    Some(Frame {
        len: FRAME_OVERHEAD + len,
        sequence,
        records,
    })
}

struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.0.len() < n {
            return None;
        }
        let (head, rest) = self.0.split_at(n);
        self.0 = rest;
        Some(head)
    }

    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }

    fn u16(&mut self) -> Option<u16> {
        Some(u16::from_be_bytes(self.take(2)?.try_into().ok()?))
    }

    fn u32(&mut self) -> Option<u32> {
        Some(u32::from_be_bytes(self.take(4)?.try_into().ok()?))
    }

    fn u64(&mut self) -> Option<u64> {
        Some(u64::from_be_bytes(self.take(8)?.try_into().ok()?))
    }
}

/// The root sequence of the mark log under `root` that a rotation from `id`
/// would set aside: the live log, or the one already set aside under `id`
/// when a crash stopped that rotation part way. `None` without either, or
/// for one that does not read, which is no evidence.
pub(crate) fn sequence_before(root: &Path, id: StorageId) -> Option<u64> {
    let before = crate::run_state::rotation::raft_marks_before(id);
    let bytes = match state_file::load(root, FILE_NAME) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => state_file::load(root, &before).ok()??,
        Err(_) => return None,
    };
    read(&bytes).ok().map(|read| read.sequence)
}

/// The marks a relaxed crash's rotation set aside under `root`, with the
/// storage id they were written under. `None` when there are none, and
/// when they do not read, so a copy minted under that id judges as any
/// copy of another id does.
pub(crate) fn marks_before(root: &Path) -> Option<(StorageId, HashMap<Arc<str>, ShardMarks>)> {
    let prefix = crate::run_state::rotation::RAFT_MARKS_BEFORE;
    let mut found = None;
    for entry in crate::fs::read_dir(root).ok()? {
        let name = entry.ok()?.file_name();
        let Some(hex) = name.to_str().and_then(|name| name.strip_prefix(prefix)) else {
            continue;
        };
        // A rotation keeps only one.
        if found.is_some() {
            return None;
        }
        found = Some(StorageId::from_hex(hex)?);
    }
    let id = found?;
    let name = crate::run_state::rotation::raft_marks_before(id);
    let read = match state_file::load(root, &name) {
        Ok(Some(bytes)) => read(&bytes),
        Ok(None) => return None,
        Err(err) => Err(err.to_string()),
    };
    match read {
        Ok(read) => Some((id, read.live)),
        Err(why) => {
            tracing::warn!(
                path = %root.join(&name).display(),
                why,
                "could not read the mark log a rotation set aside; copies minted under its \
                 storage id rotate as restores"
            );
            None
        }
    }
}

/// What an open reads.
struct Read {
    live: HashMap<Arc<str>, ShardMarks>,
    sequence: u64,
    /// Where the frames that decode end.
    valid: usize,
}

fn read(bytes: &[u8]) -> Result<Read, String> {
    if bytes.len() < HEADER_LEN || bytes[..HEADER_LEN] != encode_header(header_sequence(bytes)) {
        return Err("the header does not decode".into());
    }
    let mut sequence = header_sequence(bytes);
    let mut live = HashMap::default();
    let mut at = HEADER_LEN;
    while at < bytes.len() {
        let Some(frame) = decode_frame(&bytes[at..]) else {
            // A torn last write, unless a whole frame follows.
            if (at + 1..bytes.len()).any(|later| decode_frame(&bytes[later..]).is_some()) {
                return Err(format!(
                    "the write at byte {at} is damaged and a later one is not"
                ));
            }
            break;
        };
        // The first frame after a rewrite carries the header's sequence.
        let first = at == HEADER_LEN;
        if frame.sequence < sequence || (!first && frame.sequence == sequence) {
            return Err(format!(
                "the write at byte {at} has sequence {}, not above {sequence}",
                frame.sequence
            ));
        }
        sequence = frame.sequence;
        live.extend(frame.records);
        at += frame.len;
    }
    Ok(Read {
        live,
        sequence,
        valid: at.min(bytes.len()),
    })
}

fn header_sequence(bytes: &[u8]) -> u64 {
    bytes
        .get(6..14)
        .and_then(|bytes| bytes.try_into().ok())
        .map_or(0, u64::from_be_bytes)
}

fn damaged(path: &Path, why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("{}: the mark log is damaged: {why}", path.display()),
    )
}
