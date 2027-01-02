//! A Raft log's records kept as batch frames, one frame per entry, in a
//! [`FrameLog`]: the [`RaftStore`] a [`RaftLog`](super::RaftLog) opens on
//! once groups move off [`DiskLog`](crate::DiskLog).
//!
//! Durability follows the same rules as a record log. An append is readable
//! once written and durable once a sync covers it. A sync covers everything
//! written before it, so it covers a prefix, and the durable bound rises
//! only after the sync returns. Syncs are group commits: one waiter syncs
//! and every append it covers is answered by it. Under `Periodic` a
//! background task syncs once per interval; under `None` only an explicit
//! [`RaftStore::sync`] does, and the flush a segment roll asks for.
//!
//! The vote is kept in a ballot file, with [`DiskLog::save_vote`]'s rules,
//! and the commit id in `raft-committed`, written at most once per
//! [`COMMIT_PERSIST_INTERVAL`].
//!
//! The head trims follow a record log's rules too. A trim's floor applies
//! once its entry is durable and committed, so a crash or a later leader
//! can never take back a floor a read was refused under.
//!
//! [`DiskLog::save_vote`]: crate::DiskLog::save_vote
//! [`COMMIT_PERSIST_INTERVAL`]: crate::disk_log::COMMIT_PERSIST_INTERVAL

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use tokio::sync::watch;

use super::entry_frame::{frame_ref, record_from_frame, records_from_frame};
use super::frame_log::{
    ActiveSegmentInfo, ColdSegment, EpochGap, FrameLog, FrameLogConfig, LogStart, ReadError,
    ReformSkip, Repair, Warm, offset_after, remove_segments,
};
use super::purged;
use super::store::{Appended, RaftStore};
use crate::disk_log::dir_lock::DirLock;
use crate::disk_log::{
    CarriedFloor, ForgottenProducers, FrameHead, FrameProducers, HeadTrim, InlineWrites,
    ProducerSequence, SealedFiles, VoteFile, WriteClock, WriterAt,
};
use crate::log::Index;
use crate::log::{
    AppendRecord, AppendResult, BoxFuture, FsyncMode, LogConfig, LogRecord, Offset, ReadPage,
    ReadRange, Retention, SealedFileCache, SealedSegment, UNKNOWN_WRITER, WrittenBy,
};
use crate::segment::TrimRecords;
use crate::segment::frame::index::FrameIndex;
use crate::segment::frame::writer::BlankSegment;
use crate::segment::frame::{Frame, FrameKind, WriteFrame};
use crate::{Result, StorageError, metrics_names};

#[cfg(test)]
mod gates;
mod positions;
mod watermarks;
mod writer;

#[cfg(test)]
pub(crate) use gates::SealStep;
use positions::Positions;
pub(crate) use watermarks::{COMMITTED_FILE, saved_committed, store_committed};
use watermarks::{CommitMark, DurableMark, load_committed};
use writer::{Ceiling, Pacing};

/// How many entries a read takes from the log at a time, so a read of a long
/// log stops near its budget. Sized by the last step's entries: 64 entries of
/// one small record are a few KiB, but 64 batch entries can be megabytes,
/// most of which a page would read, decode and drop. The last step, not the
/// whole read, so a change in entry size is followed at once.
#[derive(Default)]
struct ReadStep {
    bytes: usize,
    entries: usize,
}

#[cfg(test)]
thread_local! {
    /// The steps finished on this thread, one `read_page` each. The step
    /// that fills a page may not count.
    static STEPS_TAKEN: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl ReadStep {
    /// Before any entry is read, a few; the most in any step.
    const FIRST: u64 = 8;
    const MOST: u64 = 64;

    /// The entries to read next, with `left` bytes of the budget to fill.
    fn next(&self, left: usize) -> u64 {
        if self.entries == 0 {
            return Self::FIRST;
        }
        let per_entry = (self.bytes / self.entries).max(1);
        (left.div_ceil(per_entry) as u64).clamp(1, Self::MOST)
    }

    /// `entries` were just read and took `bytes` of the budget, counted as
    /// the read counts them; the next step is sized by that.
    fn saw(&mut self, entries: usize, bytes: usize) {
        #[cfg(test)]
        STEPS_TAKEN.with(|taken| taken.set(taken.get() + 1));
        self.entries = entries;
        self.bytes = bytes;
    }
}

/// How a [`FrameStore`] lays out and syncs its log.
#[derive(Debug, Clone)]
pub struct FrameStoreConfig {
    pub frames: FrameLogConfig,
    pub fsync_mode: FsyncMode,
    /// The most records one client read returns.
    pub max_records_per_read: usize,
    /// Holds the sealed segments' indexes that reads load. Every log opened
    /// with a clone of it shares its bound.
    pub sealed_cache: SealedFileCache,
}

impl From<&LogConfig> for FrameStoreConfig {
    /// The settings a frame log takes from a record log's. The one place a
    /// group's [`LogConfig`] becomes a frame store's. Every field is named,
    /// so a new setting cannot be left off without deciding so here. One a
    /// broker variable sets and that is unused here must be warned about at
    /// start (`config/ignored.rs` in the broker service).
    fn from(config: &LogConfig) -> Self {
        let LogConfig {
            segment_size_bytes,
            index_spacing_bytes,
            fsync_mode,
            max_records_per_read,
            preallocate_segments,
            repair_checksum_tail,
            verify_all_on_open,
            keys,
            // Both read by `SealedFiles::for_config` below.
            max_open_sealed_segments: _,
            sealed_cache: _,
            // The store prepares the next segment ahead and bounds the
            // active one's growth itself.
            rollover_threshold_percent: _,
            max_overshoot_percent: _,
            // The group's leader trims.
            retention_bytes: _,
            retention_age: _,
            retention_check_interval: _,
            retention_hold: _,
            offload: _,
            raft_log: _,
            // What `keys` was opened from.
            keyrings: _,
            tenant: _,
        } = config;
        Self {
            frames: FrameLogConfig {
                segment_bytes: *segment_size_bytes,
                index_spacing_bytes: *index_spacing_bytes,
                preallocate: *preallocate_segments,
                repair_checksum_tail: *repair_checksum_tail,
                verify_all: *verify_all_on_open,
                keys: keys.clone(),
            },
            fsync_mode: *fsync_mode,
            max_records_per_read: *max_records_per_read,
            sealed_cache: SealedFileCache(SealedFiles::for_config(config)),
        }
    }
}

/// Minimum active segment size before a reclaim tick seals it for purging.
pub const MIN_RECLAIM_SEAL_BYTES: u64 = 1 << 20;

/// Space usage of a cache shard's log relative to its last stored snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CacheLogSpace {
    pub pending_seal: bool,
    pub uncovered_bytes: u64,
    pub active_bytes: u64,
    pub active_covered: bool,
    pub has_purgeable_sealed: bool,
}

impl CacheLogSpace {
    fn pending() -> Self {
        Self {
            pending_seal: true,
            uncovered_bytes: 0,
            active_bytes: 0,
            active_covered: false,
            has_purgeable_sealed: false,
        }
    }
}

/// A Raft log of batch frames. Cheap to clone; every clone is the same log.
#[derive(Clone)]
pub struct FrameStore {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for FrameStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FrameStore")
            .field("label", &self.inner.label)
            .finish_non_exhaustive()
    }
}

/// An append written and not yet known durable.
#[derive(Debug, Clone, Copy)]
pub struct FramePending {
    /// One past the append's last index.
    target: Index,
    /// A trim is synced before it is acknowledged in every fsync mode, as
    /// on a record log.
    holds_trim: bool,
}

/// What [`Inner::lock_for_cut`] holds, in the order it took them.
type CutLocks<'a> = (
    Fence<'a>,
    Option<parking_lot::RwLockWriteGuard<'a, ()>>,
    parking_lot::MutexGuard<'a, ()>,
    parking_lot::RwLockWriteGuard<'a, FrameLog>,
);

/// A hold on [`Inner::fence`], with the poison checked under it.
type Fence<'a> = parking_lot::RwLockReadGuard<'a, ()>;

struct Inner {
    label: String,
    dir: PathBuf,
    config: FrameStoreConfig,
    /// The shard's keyring, set at open or once an open plaintext shard begins
    /// sealing. Written under `log` (alongside `FrameLog.config.keys`).
    keys: OnceLock<crate::encryption::SegmentKeys>,
    log: parking_lot::RwLock<FrameLog>,
    /// Where the log starts and ends, readable without the lock.
    positions: Positions,
    cuts: AtomicU64,
    durable: DurableMark,
    /// Taken by each sync, so waiters that arrive during one are covered by
    /// the next instead of each starting its own. The blocking sync owns it
    /// until it returns, so a caller that stops waiting cannot let a second
    /// sync start beside one still running: see [`FrameStore::sync_holding`].
    sync_turn: Arc<tokio::sync::Mutex<()>>,
    /// Taken by each purge's trim until its segments are unlinked, and by a
    /// close, so trims unlink in the order asked and none after the
    /// directory is handed on.
    trims: Arc<tokio::sync::Mutex<()>>,
    /// Serializes a flush's rename of a sealed segment's successor with
    /// truncation, purges and resets. Lock order: `sync_turn` or `trims`
    /// (async, so taken before any guard below), `spare_build`, `fence`,
    /// `syncing`, this, `log`. The commit file's write lock comes after
    /// `fence` and is never taken with `log` held. `committed` is taken
    /// last of all.
    seal: parking_lot::Mutex<()>,
    /// Held shared by a flush across its sync of a retired segment, until a
    /// failure has poisoned the log, and exclusively by a rename, before
    /// `seal`. Linux reports a writeback error to one fsync, so another
    /// flush's fsync of the same file can pass: it must not rename before
    /// the poison lands.
    syncing: parking_lot::RwLock<()>,
    /// Held shared by each change to the directory, from its poison check
    /// until the change is done, and taken exclusively by
    /// [`RaftStore::poison`] once the poison is set and by
    /// [`FrameStore::close`] to set `closed`. So once either returns,
    /// nothing changes the directory: a crash test reboots right after a
    /// poison, and a reopen, copy or restore may own the directory after a
    /// close. Taken after `sync_turn` or `trims` and `spare_build`, before
    /// `syncing`, `seal` and `log`, and never twice by one thread.
    fence: parking_lot::RwLock<()>,
    /// The log's settled seal (see [`FrameLog::settled`]), for writes held
    /// until one lands.
    sealed: watch::Sender<u64>,
    /// Held by a spare segment's build from its check to its install, and
    /// by a close before the fence, so no build touches the directory after
    /// a close returns. A build stopped by a test holds this but not the
    /// fence, so it can hold off a close but never a poison.
    spare_build: parking_lot::Mutex<()>,
    /// Reservation steps an append left for [`apply_extensions`], which
    /// runs them on the blocking pool so no append waits on an fallocate.
    extensions: parking_lot::Mutex<Vec<crate::segment::reservation::Extension>>,
    extension_due: AtomicBool,
    /// Records appended, and those a flush has covered: the group-commit
    /// fan-in counts records, as a record log's does.
    records_written: AtomicU64,
    records_flushed: AtomicU64,
    pacing: Pacing,
    ceiling: Ceiling,
    #[cfg(test)]
    extensions_applied: AtomicU64,
    failed: parking_lot::Mutex<Option<String>>,
    closed: AtomicBool,
    /// Fails the next sync, for a test.
    fail_next_sync: AtomicBool,
    /// See [`FrameStore::delay_next_write`], in milliseconds.
    #[cfg(any(test, feature = "fault-injection"))]
    write_delay: AtomicU64,
    /// Fails the first sync that reaches past this index, for a test.
    fail_sync_past: AtomicU64,
    /// Leaves out the poison marker, as a failed write of it would.
    fail_poison_marker: AtomicBool,
    /// The lock on `dir`, held while the log is open. Taken out by a close,
    /// so a log opened after it returns finds the directory free.
    dir_lock: parking_lot::Mutex<Option<DirLock>>,
    progress: OnceLock<Box<dyn Fn() + Send + Sync>>,
    vote: parking_lot::Mutex<VoteFile>,
    committed: CommitMark,
    /// Holds `dir` tracked while this log is open: see `io::sync_dir`.
    _tracked: crate::io::TrackedDir,
    /// Taken under `log`, so it changes in the log's order.
    producers: parking_lot::Mutex<FrameProducers>,
    /// The trims, taken under `log` when they change. `head_floor` and
    /// `head_pending` copy it out, so a read checks the floor without the
    /// lock while no trim waits to apply.
    head: parking_lot::Mutex<FrameHead>,
    head_floor: AtomicU64,
    head_pending: AtomicBool,
    /// Syncs that reached the disk.
    syncs: AtomicU64,
    inline: InlineWrites,
    /// Shared Raft tail cache for serving stream offset reads from memory.
    tail: OnceLock<Arc<super::tail_cache::Tail>>,
    /// Stream reads served from the in-memory Raft tail cache.
    tail_reads: AtomicU64,
    /// Stream reads that fell through to segment files.
    segment_page_reads: AtomicU64,
    /// Appends written on their caller's thread.
    #[cfg(test)]
    inline_appends: AtomicU64,
    /// Where a test stops the store.
    #[cfg(test)]
    gates: gates::Gates,
    /// The next sync of a sealed segment fails, for a test.
    #[cfg(test)]
    fail_seal_sync: AtomicBool,
}

impl FrameStore {
    /// Open the frame log in `dir`, recovering it.
    ///
    /// The purged id and the re-form epochs come from the files a Raft log
    /// keeps beside its segments (`raft-purged`, `raft-epoch`). Nothing
    /// below the purged id is removed at open, and the jump to an epoch's
    /// first entry is accepted. A saved commit id above the log's end is lowered
    /// to it, and one whose entry is of another generation is dropped.
    ///
    /// Under [`FsyncMode::Periodic`] this starts the sync task, so it needs
    /// a Tokio runtime.
    ///
    /// The directory is locked for as long as the log is open: another open
    /// of it, in this process or another, fails with
    /// [`io::ErrorKind::ResourceBusy`].
    pub fn open(dir: &Path, label: &str, config: FrameStoreConfig) -> Result<Self> {
        crate::fs::create_dir_all(dir)?;
        let lock = DirLock::take(dir)?;
        Self::open_holding(dir, label, config, lock)
    }

    /// [`Self::open`] with the lock on `dir` already held, so whoever took
    /// it could look at and change the directory first.
    pub(crate) fn open_holding(
        dir: &Path,
        label: &str,
        config: FrameStoreConfig,
        lock: DirLock,
    ) -> Result<Self> {
        crate::disk_log::engine_marker::refuse_record_raft_log(dir)?;
        // A peer may have counted entries past what the failed sync left,
        // so the copy must not come back under its id: the copy root
        // rotates it before the log opens.
        if crate::fs::try_exists(dir.join(crate::disk_log::RAFT_COPY_FILE))?
            && crate::fs::try_exists(dir.join(crate::disk_log::durable_mark::poison_file_name()))?
        {
            return Err(StorageError::Io(io::Error::other(format!(
                "{label}: {} holds a Raft copy whose log was poisoned; it opens only \
                 through its copy root, which gives it a new copy id",
                dir.display()
            ))));
        }
        // Keeps a failure an earlier open here saw: nothing in this open
        // rewrites what it may have dropped, as a record log's does.
        let tracked = crate::io::track_dir_syncs(dir, true);
        let purged = purged::load(dir)?;
        let epochs = epochs(dir)?;
        // A log with nothing above the purged id starts where that entry
        // ends.
        let start = purged.map_or(
            LogStart {
                index: Index::ZERO,
                offset: 0,
            },
            |purged| LogStart {
                index: purged.index.saturating_next(),
                offset: purged.end(),
            },
        );
        let switched = purged.is_some_and(|purged| purged.switched);
        let purged = purged.map(|purged| purged.index);
        // Opened as if nothing were purged, so the open neither removes the
        // segments below the purged id nor restarts past it: the Raft log
        // above decides that on its next purge or append, as it does over
        // a record log (see `removal.rs`).
        let mut log = FrameLog::open_with_gaps(
            dir,
            label,
            config.frames.clone(),
            Arc::clone(&config.sealed_cache.0),
            start,
            switched,
            None,
            &epochs,
        )?;
        if let Some(purged) = purged {
            log.hide_through(purged);
        }
        let vote = VoteFile::open(dir)?;
        let committed = load_committed(dir, &log)?;
        // Every mark starts at or above the committed index.
        log.know_offsets_from(committed.0)?;
        let tail = log.next_index();
        let (producers, head) = tables_of(dir, &log, tail.min(committed.0))?;
        let overshoot = log.overshoot_bytes();
        let fsync_mode = config.fsync_mode;
        let segment_bytes = config.frames.segment_bytes;
        let keys = OnceLock::new();
        if let Some(existing) = config.frames.keys.clone() {
            let _ = keys.set(existing);
        }
        let inner = Arc::new(Inner {
            label: label.to_owned(),
            dir: dir.to_path_buf(),
            config,
            keys,
            positions: Positions::new(log.oldest_index(), log.offset_runs(), log.oldest_offset()),
            log: parking_lot::RwLock::new(log),
            cuts: AtomicU64::new(0),
            // The open synced what it found.
            durable: DurableMark::new(tail),
            sync_turn: Arc::new(tokio::sync::Mutex::new(())),
            trims: Arc::default(),
            seal: parking_lot::Mutex::new(()),
            syncing: parking_lot::RwLock::new(()),
            fence: parking_lot::RwLock::new(()),
            sealed: watch::Sender::new(0),
            spare_build: parking_lot::Mutex::new(()),
            extensions: parking_lot::Mutex::new(Vec::new()),
            extension_due: AtomicBool::new(false),
            records_written: AtomicU64::new(0),
            records_flushed: AtomicU64::new(0),
            pacing: Pacing::new(fsync_mode, overshoot, segment_bytes),
            ceiling: Ceiling::new(segment_bytes),
            #[cfg(test)]
            extensions_applied: AtomicU64::new(0),
            failed: parking_lot::Mutex::new(None),
            closed: AtomicBool::new(false),
            fail_next_sync: AtomicBool::new(false),
            #[cfg(any(test, feature = "fault-injection"))]
            write_delay: AtomicU64::new(0),
            fail_sync_past: AtomicU64::new(u64::MAX),
            fail_poison_marker: AtomicBool::new(false),
            dir_lock: parking_lot::Mutex::new(Some(lock)),
            progress: OnceLock::new(),
            vote: parking_lot::Mutex::new(vote),
            _tracked: tracked,
            committed: CommitMark::new(committed),
            producers: parking_lot::Mutex::new(producers),
            head: parking_lot::Mutex::new(head),
            head_floor: AtomicU64::new(0),
            // Applied at the first read.
            head_pending: AtomicBool::new(true),
            syncs: AtomicU64::new(0),
            inline: InlineWrites::default(),
            tail: OnceLock::new(),
            tail_reads: AtomicU64::new(0),
            segment_page_reads: AtomicU64::new(0),
            #[cfg(test)]
            inline_appends: AtomicU64::new(0),
            #[cfg(test)]
            gates: Default::default(),
            #[cfg(test)]
            fail_seal_sync: AtomicBool::new(false),
        });
        repair_indexes(&inner);
        build_spare(&inner);
        if let FsyncMode::Periodic { interval } = fsync_mode
            && !sync_every(Arc::downgrade(&inner), interval)
        {
            return Err(StorageError::Unsupported(
                "a periodically synced frame log needs a Tokio runtime",
            ));
        }
        Ok(Self { inner })
    }

    /// Sync what was written and stop: every later call fails with
    /// [`StorageError::Closed`].
    pub async fn close(&self) -> Result<()> {
        self.close_keeping_lock().await.map(drop)
    }

    /// [`Self::close`], handing the lock on the directory back instead of
    /// letting it go. `None` when the log was closed already. On an error
    /// the lock is let go.
    pub(crate) async fn close_keeping_lock(&self) -> Result<Option<DirLock>> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Ok(None);
        }
        // A failure armed for the next sync lands at close too, whatever is
        // pending, as a failing disk's would.
        let mut synced = if self.inner.fail_next_sync.load(Ordering::Acquire) {
            self.blocking(|inner| inner.sync_now().map(drop)).await
        } else {
            RaftStore::sync(self).await
        };
        // A seal whose new segment holds no entry yet is owed no durable
        // bound, so the sync above may have left it.
        if synced.is_ok() && self.inner.log.read().sealing().is_some() {
            let turn = Arc::clone(&self.inner.sync_turn).lock_owned().await;
            synced = self.sync_holding(turn).await.0.map(|_| ());
        }
        // A trim still unlinking finishes first, so no unlink lands in the
        // directory once it is handed on.
        let _trims = self.inner.trims.lock().await;
        // On the blocking pool: a change holding the fence may be in an
        // fsync. If the pool is gone, shut here, since `closed` must be set.
        let inner = Arc::clone(&self.inner);
        let shut = match felix_common::blocking::spawn(move || inner.shut()).await {
            Ok(shut) => shut,
            Err(_) => self.inner.shut(),
        };
        self.inner.stop();
        let (lock, saved) = shut;
        synced.and(saved).map(|()| lock)
    }
}

/// Cutting a copy back to a backup point, offline.
impl FrameStore {
    /// The index of the last entry that starts at offset `point`, or the
    /// log's next index when the log ends at `point`: where a backup point, which
    /// names an offset, cuts this log. Refused with
    /// [`StorageError::OutsideLog`] when the log ends before `point` or
    /// begins after it, and when `point` is inside an entry or in a
    /// re-form's gap, since no cut can end there.
    pub(crate) fn index_at_point(&self, point: Offset) -> Result<Index> {
        let log = self.inner.log.read();
        let (base, tail) = (log.oldest_offset(), log.next_offset());
        if point > tail || point < base {
            return Err(StorageError::OutsideLog {
                offset: point,
                base,
                tail,
            });
        }
        if point == tail {
            return Ok(log.next_index());
        }
        let mut index = first_index_at(&log, point)?;
        // After the offset-rule marker a blank takes no offset and starts
        // where the next entry does. The cut keeps such blanks, as it does
        // at the tail, so it is the last entry that starts at the point.
        while log.end_offset_of(index)? == Some(point)
            && log.offset_at(index.next())? == Some(point)
        {
            index = index.next();
        }
        // An epoch's first entry sits above a re-form gap, where no entry
        // ends: it starts at the epoch's first offset, as the log's first
        // entry starts at its base.
        let starts = match index.prev() {
            Some(below) if below >= log.oldest_index() => match log.end_offset_of(below)? {
                Some(end) => Some(end),
                None => log.offset_at(index)?,
            },
            _ => Some(base),
        };
        if starts != Some(point) {
            return Err(StorageError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "{}: offset {point} is not where an entry starts, so no cut can end there",
                    self.inner.label
                ),
            )));
        }
        Ok(index)
    }

    /// Cut the log back to `point`, an index (see [`Self::index_at_point`]),
    /// and save `point` as one past the committed index, raised or lowered:
    /// a restore goes back in time on purpose. Refused with
    /// [`StorageError::OutsideLog`] when the log ends before `point` or
    /// begins after it. `purged` is the generation of the purged or
    /// snapshotted id at `point - 1`, which stands in when the log starts at
    /// `point`. Running it again is a no-op.
    pub(crate) async fn restore_to(&self, point: Index, purged: Option<u64>) -> Result<()> {
        let (base, tail) = self.inner.positions.bounds();
        if point > tail || point < base {
            return Err(StorageError::OutsideLog {
                offset: point.get(),
                base: base.get(),
                tail: tail.get(),
            });
        }
        let below = match point.prev() {
            Some(last) if last >= base => match RaftStore::writer_at(self, last).await? {
                WriterAt::Generation(written) => written,
                _ => 0,
            },
            // The log starts at the point: only the purged or snapshot id
            // remembers the entry below it.
            Some(_) => purged.unwrap_or(0),
            None => 0,
        };
        // On disk before anything is cut, so a restore interrupted between
        // the two can be run again.
        self.blocking(move |inner| {
            inner.check_usable()?;
            inner
                .committed
                .reset((point, below), |(offset, generation)| {
                    inner.poison_on_sync_failure(
                        "the commit file",
                        store_committed(&inner.dir, offset, generation),
                    )
                })?;
            Ok(())
        })
        .await?;
        if point == tail {
            return Ok(());
        }
        RaftStore::truncate(self, point).await
    }
}

/// The idempotent producers' table, with a record log's rules: see the
/// methods of the same names on [`DiskLog`](crate::DiskLog).
impl FrameStore {
    pub fn producer_sequence(&self, producer_id: u64, sequence: u64) -> ProducerSequence {
        self.inner
            .producers
            .lock()
            .state()
            .classify(producer_id, sequence)
    }

    pub fn producer_next_sequence(&self, producer_id: u64) -> Option<u64> {
        self.inner
            .producers
            .lock()
            .state()
            .next_sequence(producer_id)
    }

    pub fn producer_lift_basis(&self, producer_id: u64) -> Option<u64> {
        self.inner.producers.lock().state().lift_basis(producer_id)
    }

    pub fn producer_highest_known(&self, ids: std::ops::RangeInclusive<u64>) -> Option<u64> {
        self.inner.producers.lock().state().highest_known(ids)
    }

    /// The producers a copy of this log that starts at `base` has to refuse
    /// by name. Read from the log's oldest record a few entries at a
    /// time, so appends go on in between; a purge meanwhile starts it over.
    pub async fn forgotten_producers_from(&self, base: Offset) -> Result<ForgottenProducers> {
        self.blocking(move |inner| {
            let mut warm = Warm::default();
            'scan: loop {
                let (oldest, mut from, mut at, mut carried) = {
                    let log = inner.log.read();
                    inner.check_usable()?;
                    let carried = inner.producers.lock().carried_from();
                    let oldest = log.oldest_index();
                    (oldest, oldest, log.oldest_offset(), carried)
                };
                // By offset: indexes and offsets part past the marker and
                // at every batch entry.
                while at < base {
                    let frames = inner.read_warm(&mut warm, false, |log, warm| {
                        inner.check_usable()?;
                        if log.oldest_index() != oldest {
                            return Ok(None);
                        }
                        held_page(log, from, warm).map(Some)
                    })?;
                    let Some(frames) = frames else {
                        continue 'scan;
                    };
                    let Some(last) = frames.last() else { break };
                    from = last.index.next();
                    at = offset_after(last.base_offset, last.count(), last.switched)
                        .unwrap_or(Offset::MAX);
                    'frames: for frame in frames {
                        for record in records_from_frame(frame).map_err(StorageError::Io)? {
                            if record.offset >= base {
                                break 'frames;
                            }
                            carried.observe(record.offset, record.mark, &record.payload);
                        }
                    }
                }
                return Ok(carried.finish(base));
            }
        })
        .await
    }

    /// Take in the producers a snapshot at `base` carries, saved before
    /// this returns, ahead of the reset to `base`.
    pub async fn remember_forgotten_producers(
        &self,
        base: Offset,
        carried: ForgottenProducers,
    ) -> Result<()> {
        self.blocking(move |inner| {
            let _fence = inner.fenced()?;
            let installed = inner.producers.lock().install(base, carried);
            inner.poison_on_sync_failure("the forgotten producers", installed)
        })
        .await
    }
}

/// The head trims, with a record log's rules: see the methods of the same
/// names on [`DiskLog`](crate::DiskLog). A trim's floor applies once its
/// entry is durable and committed.
impl FrameStore {
    /// The oldest offset a read is served from: the log's base, or the head
    /// floor when that is higher.
    pub fn readable_base(&self) -> Offset {
        self.base_offset().max(self.inner.head_floor())
    }

    pub fn head_trim(&self) -> Option<HeadTrim> {
        let mut head = self.inner.head.lock();
        self.inner.apply_head(&mut head);
        head.trim()
    }

    pub fn pending_trim_floor(&self) -> Option<Offset> {
        if !self.inner.head_pending.load(Ordering::Acquire) {
            return None;
        }
        let mut head = self.inner.head.lock();
        self.inner.apply_head(&mut head);
        head.pending_floor()
    }

    /// The floor the trims at or below the entry at `index` set, committed
    /// or not.
    pub fn floor_as_of(&self, index: Index) -> Offset {
        let (carried, in_memory, needs_scan) = {
            let head = self.inner.head.lock();
            let in_memory = head.floor_as_of(index);
            let carried = head.carried_floor_as_of(index);
            let needs_scan = !head.covers_history_at(index);
            (carried, in_memory, needs_scan)
        };
        if !needs_scan {
            return in_memory;
        }
        // Release `head` before taking `log` to preserve the `log -> head`
        // lock order used everywhere else.
        let log = self.inner.log.read();
        match trim_floor_through(&log, index) {
            Ok(scanned) => scanned.max(carried),
            Err(err) => {
                tracing::warn!(
                    log = self.inner.label,
                    %index,
                    %err,
                    "could not scan trims for floor_as_of; using in-memory head entries",
                );
                in_memory
            }
        }
    }

    pub fn carried_floor(&self) -> Option<CarriedFloor> {
        self.inner.head.lock().carried()
    }

    /// The bytes the log's segments take on disk, without what the active
    /// one has reserved.
    pub fn segment_bytes(&self) -> u64 {
        let (sealed, active) = self.inner.log.read().sealed_sizes();
        sealed.iter().map(|(_, bytes)| bytes).sum::<u64>() + active
    }

    /// Adjust the active segment rollover target for `retention_bytes` against
    /// `configured_segment_bytes` so a small `retention_bytes` rolls smaller
    /// segments.
    pub fn bound_segment_size(&self, configured_segment_bytes: u64, retention_bytes: Option<u64>) {
        let target =
            LogConfig::effective_segment_size_bytes(configured_segment_bytes, retention_bytes);
        if self.inner.log.read().segment_bytes() != target {
            self.inner.log.write().set_segment_bytes(target);
        }
    }

    /// See [`DiskLog::retention_cut`](crate::DiskLog::retention_cut): where
    /// `bounds` would start the log, always a segment boundary. A size cut
    /// keeps at least `bounds.bytes` of the newest records so cutting at a
    /// fresh boundary never hides records just written. When an age bound
    /// drops every sealed segment and the active segment holds expired data
    /// records above the current floor, this seals and settles the active
    /// segment so the cut includes it. The leader hides what it names with a
    /// head trim; only a purge removes segments.
    pub async fn retention_cut(&self, bounds: Retention) -> Result<Option<Offset>> {
        if !bounds.is_set() {
            return Ok(None);
        }
        let hidden_below = self.inner.head_floor();
        let (pending_seal, cut) = self
            .blocking(move |inner| {
                inner.check_usable()?;
                let (sealed, active, active_holds_any) = {
                    let log = inner.log.read();
                    let (sealed, active) = log.sealed_sizes();
                    (sealed, active, log.active_holds_any())
                };
                let mut total = sealed.iter().map(|(_, bytes)| bytes).sum::<u64>()
                    + if active_holds_any { active } else { 0 };
                let max_age = bounds
                    .age
                    .map(|age| age.as_micros().min(u128::from(u64::MAX)) as u64);
                let now = now_micros();
                let mut cut = None;
                let mut all_sealed_dropped = true;
                for (next, bytes) in sealed {
                    // The segment ends at an index. Past the offset-rule marker
                    // its offset can be lower, and the cut is a trim's floor.
                    let Some(end) = inner.log.read().offset_at(next)? else {
                        all_sealed_dropped = false;
                        break;
                    };
                    let hidden = end <= hidden_below;
                    let over_size = bounds
                        .bytes
                        .is_some_and(|max| total.saturating_sub(bytes) >= max);
                    // The newest entry decides, so nothing younger than the
                    // bound goes; a segment whose last entry cannot be read is
                    // kept.
                    let too_old = !hidden
                        && match max_age {
                            Some(max_age) => inner
                                .newest_timestamp(next)?
                                .is_some_and(|newest| now.saturating_sub(newest) > max_age),
                            None => false,
                        };
                    if !hidden && !over_size && !too_old {
                        all_sealed_dropped = false;
                        break;
                    }
                    total = total.saturating_sub(bytes);
                    cut = Some(end);
                }
                let mut pending_seal = None;
                if all_sealed_dropped && let Some(max_age) = max_age {
                    let cuts = inner.cuts.load(Ordering::Acquire);
                    let active_info = inner.log.read().active_info();
                    if let Some(info) = active_info
                        && info.next_offset > hidden_below
                        && inner.active_expired_data(info, hidden_below, now, max_age)?
                    {
                        let _fence = inner.fence.read();
                        let mut log = inner.log.write();
                        if inner.cuts.load(Ordering::Acquire) == cuts
                            && let Some(seal) = log.roll_active_if_at(info.next_index)?
                        {
                            inner.moved(&log);
                            pending_seal = Some(seal);
                            cut = Some(info.next_offset);
                        }
                    }
                }
                Ok((pending_seal, cut))
            })
            .await?;
        if let Some(seal) = pending_seal {
            self.settle_seal(seal).await?;
        }
        Ok(cut)
    }

    pub fn carry_floor(&self, carried: CarriedFloor) -> Result<HeadTrim> {
        let _fence = self.inner.fenced()?;
        let mut head = self.inner.head.lock();
        let carried = head.carry(carried);
        self.inner
            .poison_on_sync_failure("the carried floor", carried)?;
        self.inner.apply_head(&mut head);
        Ok(head.trim().expect("a floor was just carried"))
    }
}

/// A frame log's state as a stream's log reports it. The same names as
/// [`RaftStore`]'s, which is not exported, so a reader outside this crate
/// can ask.
impl FrameStore {
    /// Where the oldest segment starts.
    pub fn base_offset(&self) -> Offset {
        self.inner.positions.base_offset()
    }

    /// Why a reader passing over `run` got none of it, when any offset of
    /// it lies in the jump a re-form left between an epoch's base and its
    /// first entry ([`FrameLog::reform_skip`]). Those offsets never hold a
    /// record.
    pub fn reform_skip(&self, run: std::ops::Range<Offset>) -> Option<ReformSkip> {
        self.inner.log.read().reform_skip(run)
    }

    /// The offset the next record gets.
    pub(crate) fn tail_offset_now(&self) -> Offset {
        self.inner.positions.next().1
    }

    /// The offset after the entry at `index`, or `None` when the log
    /// cannot say: neither that entry nor the one after it is in the log
    /// (a state machine ahead of a log not yet purged up to it, or one
    /// behind a log already purged past it). An error when the log holds
    /// the entry and could not read it: a caller that resumes from this
    /// must not guess.
    pub fn next_offset_after(&self, index: Index) -> Result<Option<Offset>> {
        let Some(next) = index.checked_next() else {
            return Ok(None);
        };
        let (base, tail) = self.inner.positions.bounds();
        if next < base || next > tail {
            return Ok(None);
        }
        self.inner.exact_offset_at(next)
    }

    /// The offset after the entry at `index`, from that entry's own frame:
    /// its base offset plus the records it holds. Below the purged id too,
    /// where a re-formed copy keeps its base; the index after a base's last
    /// entry is a gap, so no lookup by the next index can say this. `None`
    /// when the log does not hold the entry. May read its segment.
    pub fn end_offset_of(&self, index: Index) -> Result<Option<Offset>> {
        self.inner.check_usable()?;
        let log = self.inner.log.read();
        log.end_offset_of(index)
    }

    /// The offset of a re-form epoch's first entry, at index `first`, over
    /// a base whose last entry is `base_last` (`None`: an empty base):
    /// `planned`, the first offset the epoch's base records, or by index
    /// padding without one. The re-form's purged id and its gap snapshot
    /// both carry this end, so a voter and a learner that installs the
    /// snapshot start the epoch at one offset. `None` when the log no
    /// longer holds the base's last entry; an error when `planned` is below
    /// the base's end, where the epoch would give an offset out again.
    pub fn epoch_first_offset(
        &self,
        base_last: Option<Index>,
        first: Index,
        planned: Option<Offset>,
    ) -> Result<Option<Offset>> {
        let after = match base_last {
            Some(last) => match self.end_offset_of(last)? {
                Some(offset) => LogStart {
                    index: last.next(),
                    offset,
                },
                None => return Ok(None),
            },
            None => LogStart {
                index: Index::ZERO,
                offset: 0,
            },
        };
        let offset = super::frame_log::epoch_offset(after, first, planned);
        if offset < after.offset {
            return Err(StorageError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "{}: the epoch at index {first} starts at offset {offset}, below its base's \
                     end {}",
                    self.inner.label, after.offset
                ),
            )));
        }
        Ok(Some(offset))
    }

    /// Whether a re-form epoch after `base_last` comes after the offset-rule
    /// marker: the gap carries the base's rule over, read from the base's
    /// last frame. `None` when the log does not hold that entry.
    pub fn epoch_switched(&self, base_last: Option<Index>) -> Result<Option<bool>> {
        match base_last {
            Some(last) => self.switched_after(last),
            None => Ok(Some(false)),
        }
    }

    /// The offset the entry at `index` starts at and the offset rule it is
    /// under, read from the log, below the purged id too: what a learner
    /// staging a re-form base from this entry on starts its log at. `None`
    /// when the log does not hold the entry.
    pub fn start_of(&self, index: Index) -> Result<Option<super::CarriedEnd>> {
        self.inner.check_usable()?;
        let log = self.inner.log.read();
        Ok(log
            .offset_at(index)?
            .zip(log.switched_at(index)?)
            .map(|(end, switched)| super::CarriedEnd { end, switched }))
    }

    /// The index and the offset the log's next entry takes, read together.
    pub fn next_position(&self) -> (Index, Offset) {
        self.inner.positions.next()
    }

    /// The offset rule the log's next entry is under while it holds no
    /// entry, `None` once it holds one.
    pub fn empty_rule(&self) -> Option<bool> {
        let log = self.inner.log.read();
        log.last_held().is_none().then(|| log.next_switched())
    }

    /// Whether the entry after the one at `index` comes after the
    /// offset-rule marker, read from that entry's own frame. Below the
    /// purged id too, like
    /// [`Self::end_offset_of`]. `None` when the log does not hold the entry.
    pub fn switched_after(&self, index: Index) -> Result<Option<bool>> {
        self.inner.check_usable()?;
        let log = self.inner.log.read();
        // A read below the oldest entry is refused as trimmed; a log purged
        // past the entry simply does not hold it.
        if index < log.oldest_index() {
            return Ok(None);
        }
        Ok(log
            .read_held(index, index.saturating_next())?
            .first()
            .filter(|frame| frame.index == index)
            .map(|frame| frame.switched))
    }

    /// Whether the next entry appended comes after the offset-rule marker.
    pub fn next_switched(&self) -> bool {
        self.inner.log.read().next_switched()
    }

    /// The index of the entry holding `offset`, or of the first entry
    /// after it that holds a record, below the purged id too. The log's
    /// next index when nothing at or past `offset` is held. May read the
    /// segment holding `offset`.
    pub fn index_at_offset(&self, offset: Offset) -> Result<Index> {
        let log = self.inner.log.read();
        first_index_at(&log, offset)
    }

    /// The index of the last entry whose end offset is at or below `offset`,
    /// including zero-offset entries sitting at `offset` after the offset-rule
    /// marker, or the index before the first entry ending past `offset`.
    /// Searches the whole held log, including a re-formed base below the
    /// purged id.
    /// Returns `None` when the log is empty or index 0 already ends past
    /// `offset`.
    pub fn last_index_ending_by(&self, offset: Offset) -> Result<Option<Index>> {
        let log = self.inner.log.read();
        log.held_last_index_ending_by(offset)
    }

    /// Whether purging through `through` drops at least one sealed segment or
    /// advances the log's readable start offset.
    pub fn purge_frees_record_or_segment(&self, through: Index) -> bool {
        self.inner.log.read().purge_frees_record_or_segment(through)
    }

    /// Space usage of a cache shard's log relative to `last_snapshot`.
    pub fn cache_log_space(&self, last_snapshot: Option<Index>) -> CacheLogSpace {
        let (pending_seal, space) = {
            let log = self.inner.log.read();
            if let Some(seal) = log.sealing() {
                (Some(seal), CacheLogSpace::pending())
            } else {
                let (sealed, active) = log.sealed_sizes();
                let holds_any = log.active_holds_any();
                let next = log.next_index();
                let covered_next = last_snapshot.map(Index::saturating_next);
                let has_purgeable_sealed = sealed
                    .first()
                    .is_some_and(|(seg_next, _)| covered_next.is_some_and(|c| c >= *seg_next));
                let uncovered_sealed: u64 = sealed
                    .iter()
                    .filter(|(seg_next, _)| covered_next.is_none_or(|c| c < *seg_next))
                    .map(|(_, bytes)| *bytes)
                    .sum();
                let active_covered = holds_any && covered_next.is_some_and(|c| c >= next);
                let active_bytes = if holds_any { active } else { 0 };
                let uncovered_bytes = uncovered_sealed
                    + if holds_any && !active_covered {
                        active
                    } else {
                        0
                    };
                (
                    None,
                    CacheLogSpace {
                        pending_seal: false,
                        uncovered_bytes,
                        active_bytes,
                        active_covered,
                        has_purgeable_sealed,
                    },
                )
            }
        };
        if let Some(seal) = pending_seal {
            let store = self.clone();
            tokio::spawn(async move {
                let _ = store.settle_seal(seal).await;
            });
        }
        space
    }

    /// Seal a switched stream shard's active segment when it holds at least
    /// [`MIN_RECLAIM_SEAL_BYTES`] and the applied trim floor covers every
    /// record in it. If a seal is already pending, nudges it to settle and
    /// returns `Ok(false)`.
    pub async fn seal_trimmed_active(&self) -> Result<bool> {
        if let Some(seal) = self.inner.log.read().sealing() {
            let store = self.clone();
            tokio::spawn(async move {
                let _ = store.settle_seal(seal).await;
            });
            return Ok(false);
        }
        let pending_seal = self
            .blocking(move |inner| {
                inner.check_usable()?;
                let hidden_below = inner.head_floor();
                let _fence = inner.fence.read();
                let mut log = inner.log.write();
                if log.sealing().is_some()
                    || !log.next_switched()
                    || !log.active_holds_any()
                    || log.active_size_bytes() < MIN_RECLAIM_SEAL_BYTES
                    || hidden_below < log.next_offset()
                {
                    return Ok(None);
                }
                let next = log.next_index();
                let seal = log.roll_active_if_at(next)?;
                if seal.is_some() {
                    inner.moved(&log);
                }
                Ok(seal)
            })
            .await?;
        if let Some(seal) = pending_seal {
            self.settle_seal(seal).await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Seal the active segment when it holds at least `min_bytes` and no seal
    /// is pending. If a seal is already pending, nudges it to settle and
    /// returns `Ok(false)`.
    pub async fn seal_active_at_least(&self, min_bytes: u64) -> Result<bool> {
        if let Some(seal) = self.inner.log.read().sealing() {
            let store = self.clone();
            tokio::spawn(async move {
                let _ = store.settle_seal(seal).await;
            });
            return Ok(false);
        }
        let pending_seal = self
            .blocking(move |inner| {
                inner.check_usable()?;
                let _fence = inner.fence.read();
                let mut log = inner.log.write();
                if log.sealing().is_some()
                    || !log.active_holds_any()
                    || log.active_size_bytes() < min_bytes
                {
                    return Ok(None);
                }
                let next = log.next_index();
                let seal = log.roll_active_if_at(next)?;
                if seal.is_some() {
                    inner.moved(&log);
                }
                Ok(seal)
            })
            .await?;
        if let Some(seal) = pending_seal {
            self.settle_seal(seal).await?;
            return Ok(true);
        }
        Ok(false)
    }

    /// Whether the log was closed.
    pub fn is_closed(&self) -> bool {
        RaftStore::is_closed(self)
    }

    /// Whether a failed write or sync stopped the log.
    pub fn is_poisoned(&self) -> bool {
        RaftStore::is_poisoned(self)
    }

    pub fn fsync_mode(&self) -> FsyncMode {
        self.inner.config.fsync_mode
    }

    /// The directory the log lives in.
    pub fn dir(&self) -> &Path {
        &self.inner.dir
    }

    /// The name the log reports under.
    pub fn label(&self) -> &str {
        &self.inner.label
    }

    /// The settings this log was opened with, with any keyring installed since.
    pub fn config(&self) -> FrameStoreConfig {
        let mut config = self.inner.config.clone();
        config.frames.keys = self.segment_keys();
        config
    }

    /// The first index of every segment on disk, oldest first.
    pub fn segment_firsts(&self) -> Vec<Index> {
        let _log = self.inner.log.read();
        super::frame_log::segment_firsts(&self.inner.dir).unwrap_or_default()
    }

    /// Syncs that reached the disk since the log opened.
    pub fn flushes(&self) -> u64 {
        self.inner.syncs.load(Ordering::Relaxed)
    }

    /// Hold every sync of this log until the guard is dropped. Writes still
    /// land. For tests, in this crate and outside.
    #[doc(hidden)]
    pub async fn hold_flushes(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.inner.sync_turn.lock().await
    }

    /// Hold every head trim of this log, a purge's included, until the
    /// guard is dropped. For tests, in this crate and outside.
    #[doc(hidden)]
    pub async fn hold_head_trims(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.inner.trims.lock().await
    }

    /// Fail the first sync that would make the entry at `index` durable, as
    /// [`Self::fail_next_flush`] does. Syncs of earlier entries pass.
    pub fn fail_flush_past(&self, index: Index) {
        self.inner
            .fail_sync_past
            .store(index.get(), Ordering::Release);
    }

    /// Leave no poison marker when this log is poisoned, as a failed write
    /// of it would.
    pub fn fail_poison_marker(&self) {
        self.inner.fail_poison_marker.store(true, Ordering::Release);
    }

    /// Cut the log's entries and start again at `base`. Not an API.
    #[doc(hidden)]
    pub async fn reset_to_for_tests(&self, base: Offset) -> Result<()> {
        RaftStore::reset_to(self, Index::new(base), base, false).await
    }

    /// Cut the log's entries and start again at index `base`, whose entry
    /// takes `offset`. Not an API.
    #[doc(hidden)]
    pub async fn reset_to_at_for_tests(&self, base: Index, offset: Offset) -> Result<()> {
        RaftStore::reset_to(self, base, offset, false).await
    }

    /// Fail this log's next sync, as a failed fsync would: the log is
    /// poisoned and leaves its marker. For tests, in this crate and outside.
    pub fn fail_next_flush(&self) {
        self.inner.fail_next_sync.store(true, Ordering::Release);
    }

    /// Stop as a crash does: nothing is synced or saved, and the
    /// directory is free for another open.
    #[cfg(test)]
    pub(crate) fn crash_for_tests(&self) {
        // A spare build in flight finishes first, then the fence, so no
        // change that passed its check lands after the lock is let go.
        let _build = self.inner.spare_build.lock();
        let _fence = self.inner.fence.write();
        let _log = self.inner.log.write();
        self.inner.closed.store(true, Ordering::Release);
        self.inner.dir_lock.lock().take();
        self.inner.stop();
    }

    /// Force a sync of everything written.
    pub async fn sync(&self) -> Result<()> {
        RaftStore::sync(self).await
    }

    /// Return once everything below `target` is as durable as an append
    /// would have made it: at once unless every append waits for its sync.
    pub async fn ensure_durable(&self, target: Offset) -> Result<()> {
        if self.inner.written_commit() {
            return Ok(());
        }
        // The durable bound counts entries and `target` is a record offset,
        // so sync through the entry holding the record below it. Past the
        // offset-rule marker an index is no offset.
        let Some(last) = target.checked_sub(1) else {
            return Ok(());
        };
        // A reset that discarded every entry at or above the record leaves
        // it below the log: a snapshot covers it, so nothing is owed.
        let holding = self
            .blocking(move |inner| {
                let log = inner.log.read();
                let holding = first_index_at(&log, last)?;
                let below = holding >= log.next_index() && last < log.oldest_offset();
                Ok((!below).then_some(holding))
            })
            .await?;
        let Some(holding) = holding else {
            return Ok(());
        };
        self.sync_through(holding.next()).await
    }
}

/// Writes a test needs to put records in a frame log without a Raft log.
#[cfg(any(test, feature = "fault-injection"))]
impl FrameStore {
    /// Make the next write take `delay` longer, as a stalled disk does. Not
    /// an API.
    #[doc(hidden)]
    pub fn delay_next_write(&self, delay: Duration) {
        self.inner
            .write_delay
            .store(delay.as_millis() as u64, Ordering::Release);
    }

    /// Append `records` at `first`, written by `generation`. Not an API.
    #[doc(hidden)]
    pub async fn append_for_tests(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        generation: u64,
    ) -> Result<()> {
        let writers = WrittenBy::Writers(vec![crate::log::Epoch {
            generation,
            start_offset: first.get(),
        }]);
        match self
            .append_pending_at_timed(first, records, writers, None)
            .await
        {
            Ok(Some(_)) => Ok(()),
            Ok(None) => Err(StorageError::Unsupported("append did not follow the log")),
            Err(_) => Err(StorageError::Unsupported("append refused")),
        }
    }
}

#[cfg(any(test, feature = "fault-injection"))]
impl FrameStore {
    /// Leave `dir`, a copy no log has open whose last entry is `base_last`,
    /// ending at offset `base_end`, as a re-form does: `raft-epoch` names an
    /// epoch from `first_index` and the purged id is the entry before it,
    /// ending where the gap does. Not an API.
    #[doc(hidden)]
    pub fn re_form_for_tests(
        dir: &Path,
        base_last: Index,
        base_end: Offset,
        first_index: Index,
    ) -> Result<()> {
        Self::re_form_at_for_tests(dir, base_last, base_end, first_index, None)
    }

    /// [`Self::re_form_for_tests`] with the epoch's first offset recorded as
    /// `first_offset`, as a re-form planned in offsets records it. Not an
    /// API.
    #[doc(hidden)]
    pub fn re_form_at_for_tests(
        dir: &Path,
        base_last: Index,
        base_end: Offset,
        first_index: Index,
        first_offset: Option<Offset>,
    ) -> Result<()> {
        Self::re_form_lost_for_tests(dir, base_last, base_end, first_index, first_offset, None)
    }

    /// [`Self::re_form_at_for_tests`] with the re-form's lost range ending
    /// at `lost_end`. Not an API.
    #[doc(hidden)]
    pub fn re_form_lost_for_tests(
        dir: &Path,
        base_last: Index,
        base_end: Offset,
        first_index: Index,
        first_offset: Option<Offset>,
        lost_end: Option<Offset>,
    ) -> Result<()> {
        use crate::raft_copy::epoch_file::{self, EpochBase, EpochFile, EpochLogId};
        epoch_file::store(
            dir,
            &EpochFile {
                incarnation: 1,
                bases: vec![EpochBase {
                    base_last: Some(EpochLogId {
                        index: base_last.get(),
                        epoch: 0,
                        term: 1,
                    }),
                    first_index: first_index.get(),
                    first_offset,
                    lost_end,
                }],
            },
        )?;
        let after = LogStart {
            index: base_last.next(),
            offset: base_end,
        };
        let end = super::frame_log::epoch_offset(after, first_index, first_offset);
        purged::store(
            dir,
            &purged::Purged::ending_at(
                first_index.prev().expect("an epoch past index 0"),
                1,
                end,
                false,
            ),
        )?;
        Ok(())
    }

    /// Append one entry at `index` holding every one of `records`, as a
    /// batch entry takes one offset per record. Not an API.
    #[doc(hidden)]
    pub async fn append_batch_for_tests(
        &self,
        index: Index,
        records: Vec<AppendRecord>,
        generation: u64,
    ) -> Result<()> {
        use crate::segment::frame::{Frame, FrameBody, FrameRecord};
        self.blocking(move |inner| {
            let _fence = inner.fenced()?;
            let mut log = inner.log.write();
            if index != log.next_index() {
                return Err(StorageError::Unsupported("append did not follow the log"));
            }
            let records = records
                .into_iter()
                .map(|record| FrameRecord {
                    timestamp_micros: record.timestamp_micros,
                    payload: record.payload,
                    headers: record.headers.map(|headers| *headers),
                    publisher: record.publisher,
                })
                .collect();
            let frame = Frame {
                switched: log.next_switched(),
                kind: FrameKind::Data { producer: None },
                index,
                generation,
                base_offset: log.next_offset(),
                body: FrameBody::Records(records),
            };
            log.append(&[frame])?;
            log.sync()?;
            inner.moved(&log);
            Ok(())
        })
        .await
    }

    /// Commit through the entry at `index`, written by `generation`, as a
    /// Raft log saves it. Not an API.
    #[doc(hidden)]
    pub async fn save_committed_for_tests(&self, index: Index, generation: u64) -> Result<()> {
        RaftStore::save_committed(self, index, generation).await
    }

    /// Start the epoch [`Self::re_form_for_tests`] named, at `first`. Not
    /// an API.
    #[doc(hidden)]
    pub async fn open_epoch_for_tests(&self, first: Index) -> Result<()> {
        let planned = epochs(&self.inner.dir)?
            .into_iter()
            .find(|gap| gap.first == first)
            .and_then(|gap| gap.first_offset);
        let first_offset = {
            let log = self.inner.log.read();
            let after = LogStart {
                index: log.next_index(),
                offset: log.next_offset(),
            };
            super::frame_log::epoch_offset(after, first, planned)
        };
        RaftStore::open_gap(self, first, first_offset).await
    }
}

impl Inner {
    /// Refuses a closed log. A poisoned one still serves reads, as a
    /// record log does: what it wrote is still there, and a reader checks
    /// every frame.
    fn check_open(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(StorageError::Closed(self.label.clone()));
        }
        Ok(())
    }

    fn check_usable(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(StorageError::Closed(self.label.clone()));
        }
        match &*self.failed.lock() {
            Some(reason) => Err(StorageError::Poisoned {
                shard: self.label.clone(),
                reason: reason.clone(),
            }),
            None => Ok(()),
        }
    }

    /// The fence, for a change to the directory: see [`Inner::fence`].
    fn fenced(&self) -> Result<Fence<'_>> {
        let fence = self.fence.read();
        self.check_usable()?;
        Ok(fence)
    }

    /// Remove a spare the log will not use, unless the store is poisoned
    /// or closed: the next open removes every provisional file.
    fn remove_spare(&self, spare: &BlankSegment) {
        let _fence = self.fence.read();
        if self.check_usable().is_ok() {
            let _ = crate::fs::remove_file(spare.path());
        }
    }

    /// Set `closed` once every change that passed its check is done, write
    /// the last commit, remove the spare the log will not use, and hand back
    /// the lock on the directory with how the commit's write went.
    fn shut(&self) -> (Option<DirLock>, Result<()>) {
        // A spare build finishes first: its file must not land, or go,
        // after the directory is handed on.
        let _build = self.spare_build.lock();
        let _fence = self.fence.write();
        let usable = self.check_usable().is_ok();
        // The last commit is written at shutdown, whatever the interval.
        let saved = if usable {
            self.persist_commit()
        } else {
            Ok(())
        };
        self.closed.store(true, Ordering::Release);
        // Under `log`, so a write that checked under its read lock before
        // `closed` was set is done before the directory is handed on.
        let mut log = self.log.write();
        log.forget_indexes();
        if let Some(spare) = log.take_spare()
            && usable
        {
            let _ = crate::fs::remove_file(spare.path());
        }
        (self.dir_lock.lock().take(), saved)
    }

    /// The fence, the seal lock and `log`, for a call that may change the
    /// segments.
    /// When `seals_inline` says it will finish a pending seal itself,
    /// `syncing` is taken exclusively first, as a flush's rename takes it,
    /// and the poison is checked under it. Other calls never wait on a
    /// flush's fsyncs.
    fn lock_for_cut(&self, seals_inline: impl Fn(&FrameLog) -> bool) -> Result<CutLocks<'_>> {
        loop {
            let fence = self.fence.read();
            let seals = seals_inline(&self.log.read());
            let syncing = seals.then(|| self.syncing.write());
            let seal = self.seal.lock();
            let log = self.log.write();
            // A roll since the look: take `syncing` after all.
            if syncing.is_none() && seals_inline(&log) {
                continue;
            }
            self.check_usable()?;
            #[cfg(test)]
            self.gates.park(SealStep::CutChecked);
            return Ok((fence, syncing, seal, log));
        }
    }

    fn poison(&self, reason: String) {
        // First: a reopen that finds the log stopped must also find the
        // directory counted, whatever fails below.
        crate::disk_log::durable_mark::note_poisoned_dir(&self.dir);
        let reason_for_log = reason.clone();
        let first = {
            let mut failed = self.failed.lock();
            let first = failed.is_none();
            failed.get_or_insert(reason);
            first
        };
        if first && !self.fail_poison_marker.load(Ordering::Acquire) {
            tracing::error!(shard = %self.label, %reason_for_log, "log stopped; it will reject further appends");
            crate::disk_log::note_poisoned_frames(&self.label, &reason_for_log, &self.dir);
            // Not synced, as on a record log: a process restart finds it.
            let marker = crate::disk_log::durable_mark::poison_file_name();
            let _ = crate::fs::File::create(self.dir.join(marker));
        }
        self.stop();
        // A process crash from here on may have lost what this log
        // acknowledged, so the next start must not keep the storage id.
        if first {
            crate::run_state::forget_watched(&self.dir);
        }
    }

    /// Wake every waiter, to find the log stopped.
    fn stop(&self) {
        self.durable.stop();
        if let Some(progress) = self.progress.get() {
            progress();
        }
    }

    /// Poison the log on an error that may have left disk and memory apart.
    fn poison_on<T>(&self, what: &str, result: Result<T>) -> Result<T> {
        result.inspect_err(|err| self.poison(format!("{what} failed ({err})")))
    }

    /// Poison the log if `result` is a flush that failed, as a record log
    /// does for its small state files: the file on disk may be the new one,
    /// the old one or neither, and a retry could report success for pages
    /// the kernel dropped.
    fn poison_on_sync_failure<T>(&self, what: &str, result: Result<T>) -> Result<T> {
        if let Err(err) = &result
            && err.is_sync_failure()
        {
            self.poison(format!("a flush of {what} failed ({err})"));
        }
        result
    }

    /// The offset that follows the entries below `next_index`, for a
    /// reader's bound: see [`Positions::bound_at`].
    fn next_offset_at(&self, next_index: Index) -> Offset {
        self.positions
            .bound_at(&self.label, next_index, |index| self.read_offset(index))
    }

    /// The base offset of the entry at `next_index`, or the next offset at
    /// or past the tail. `None` below the oldest entry the log holds. Kept
    /// in memory from the committed index at open up, so a mark turns into
    /// an offset under one short lock. Below that it reads the entry's
    /// header, and fails rather than guess when it cannot.
    fn exact_offset_at(&self, next_index: Index) -> Result<Option<Offset>> {
        self.positions
            .exact_offset_at(next_index, |index| self.read_offset(index))
    }

    /// The base offset of the entry at `index`, read from its frame. `None`
    /// once a purge has taken it.
    fn read_offset(&self, index: Index) -> Result<Option<Offset>> {
        let log = self.log.read();
        match log.offset_at(index)? {
            Some(offset) => Ok(Some(offset)),
            // A purge since the caller looked took the entry: it is below
            // the log now.
            None if index < log.oldest_index() => Ok(None),
            None => Err(StorageError::Io(io::Error::other(format!(
                "{}: no frame at index {index}, which the log holds",
                self.label
            )))),
        }
    }

    fn moved(&self, log: &FrameLog) {
        self.pacing.set_overshoot(log.overshoot_bytes());
        self.positions
            .moved(log.oldest_index(), log.offset_runs(), log.oldest_offset());
        let settled = log.settled();
        self.ceiling
            .note_log(settled, log.sealing(), log.active_size_bytes());
        self.sealed.send_if_modified(|at| {
            let raised = settled > *at;
            *at = (*at).max(settled);
            raised
        });
    }

    /// Lower the durable bound to the log's end after a cut.
    fn cut(&self, log: &FrameLog) {
        self.moved(log);
        self.cuts.fetch_add(1, Ordering::AcqRel);
        let tail = log.next_index();
        self.durable.lower_to(tail);
    }

    /// Sync everything written. The fsync runs without the log's lock, so
    /// appends and reads go on meanwhile; the durable bound then rises only
    /// to the end noted before it, and only if no cut came in between (a cut
    /// syncs what it keeps and may have let later appends reuse the ids).
    /// The progress hook is told after.
    ///
    /// A seal pending when the point is taken is finished here: the sealed
    /// segment is synced, then the active one, then the active one is
    /// renamed and the directory synced, and only then does the bound rise.
    /// Returns whether this sync finished a seal. See
    /// `docs/storage-format.md`, "A Raft log of frames".
    fn sync_now(&self) -> Result<bool> {
        self.check_usable()?;
        self.pacing.flush_answered();
        let (point, through, cuts, written, bytes) = {
            let log = self.log.read();
            let point = self.poison_on("a sync", log.sync_point())?;
            let written = self.records_written.load(Ordering::Acquire);
            (
                point,
                log.next_index(),
                self.cuts.load(Ordering::Acquire),
                written,
                self.pacing.written(),
            )
        };
        #[cfg(test)]
        self.gates.hold_fsync();
        let started = std::time::Instant::now();
        let syncing = self.syncing.read();
        let sealed = point.sync_sealed();
        #[cfg(test)]
        let sealed =
            match point.seal().is_some() && self.fail_seal_sync.swap(false, Ordering::AcqRel) {
                true => Err(io::Error::other("injected")),
                false => sealed,
            };
        if let Err(err) = sealed {
            #[cfg(test)]
            self.gates.park(SealStep::SealSyncFailed);
            metrics::counter!(metrics_names::SYNC_FAILURES_TOTAL).increment(1);
            // Linux reports a writeback error once, so a later sync of the
            // same file could pass without its data on disk.
            return self.poison_on("a seal", Err(StorageError::SyncFailed(err.to_string())));
        }
        // Covers only the retired segment, the one the live-name rule needs.
        // No other flush syncs the active one meanwhile: `sync_turn` stays
        // with a sync whose caller went away.
        drop(syncing);
        #[cfg(test)]
        if point.seal().is_some() {
            self.gates.park(SealStep::SealedSynced);
        }
        let injected = self.fail_next_sync.swap(false, Ordering::AcqRel)
            || self
                .fail_sync_past
                .try_update(Ordering::AcqRel, Ordering::Acquire, |past| {
                    (through.get() > past).then_some(u64::MAX)
                })
                .is_ok();
        if let Err(err) = if injected {
            Err(io::Error::other("injected fsync failure"))
        } else {
            point.sync()
        } {
            #[cfg(test)]
            self.gates.park(SealStep::SyncFailed);
            metrics::counter!(metrics_names::SYNC_FAILURES_TOTAL).increment(1);
            return self.poison_on("a sync", Err(StorageError::SyncFailed(err.to_string())));
        }
        self.syncs.fetch_add(1, Ordering::Relaxed);
        metrics::counter!(metrics_names::SYNC_TOTAL).increment(1);
        metrics::histogram!(metrics_names::SYNC_DURATION_SECONDS)
            .record(started.elapsed().as_secs_f64());
        #[cfg(test)]
        if point.seal().is_none() {
            self.gates.park(SealStep::Synced);
        }
        if let Some(seal) = point.seal()
            && !self.rename_sealed(seal)?
        {
            return Ok(false);
        }
        {
            // `synced_by` writes the frame log's durable mark, so a poison
            // waits for it like any other change to the directory.
            let _fence = self.fence.read();
            let mut log = self.log.write();
            if self.cuts.load(Ordering::Acquire) != cuts {
                return Ok(false);
            }
            self.check_usable()?;
            if let Some(seal) = point.seal() {
                log.finish_seal(seal);
                self.moved(&log);
            }
            log.synced_by(&point);
            let covered = self.durable.synced(through, bytes);
            self.pacing.synced(bytes, covered, started.elapsed());
            // The group-commit fan-in, as a record log counts it: records
            // this flush covered, when appends wait for it.
            let covered =
                written.saturating_sub(self.records_flushed.fetch_max(written, Ordering::AcqRel));
            if covered > 0 && self.config.fsync_mode == FsyncMode::OnCommit {
                metrics::histogram!(metrics_names::SYNC_BATCH_APPENDS).record(covered as f64);
            }
        }
        if let Some(progress) = self.progress.get() {
            progress();
        }
        Ok(point.seal().is_some())
    }

    /// Steps 3 and 4 of a seal: give the active segment its live name under
    /// the seal lock and `log`, then sync the directory holding neither, so
    /// truncation and purges on the core never wait on it. A slot already
    /// renamed, by a flush whose caller went away, is not renamed again,
    /// but the directory is still synced here: the durable bound never rises
    /// on a rename this flush has not seen reach the disk. False when the
    /// seal is no longer pending.
    fn rename_sealed(&self, seal: u64) -> Result<bool> {
        #[cfg(test)]
        self.gates.park(SealStep::BeforeRename);
        {
            let _fence = self.fence.read();
            // A poisoned log never renames: see `sync_now` and `syncing`.
            // Taken before `seal`, so truncation and purges never wait out
            // another flush's fsyncs.
            let _syncing = self.syncing.write();
            let _seal = self.seal.lock();
            #[cfg(test)]
            self.gates.park(SealStep::InRename);
            self.check_usable()?;
            #[cfg(test)]
            self.gates.park(SealStep::PoisonChecked);
            let mut log = self.log.write();
            if !self.poison_on("a seal", log.rename_sealed(seal))? {
                return Ok(false);
            }
        }
        #[cfg(test)]
        self.gates.park(SealStep::Renamed);
        if let Err(err) = crate::io::sync_dir(&self.dir) {
            return self.poison_on("a seal", Err(StorageError::SyncFailed(err.to_string())));
        }
        #[cfg(test)]
        self.gates.park(SealStep::DirSynced);
        Ok(true)
    }

    /// Run `read` under the log's shared lock, loading each index it finds
    /// missing with the lock let go, and running it again. For reads of many
    /// entries, on the blocking pool: a load reads the disk, and one that
    /// finds the index file unusable scans the segment. With `share` what it
    /// loads goes into the cache.
    fn read_warm<T>(
        &self,
        warm: &mut Warm,
        share: bool,
        mut read: impl FnMut(&FrameLog, &Warm) -> std::result::Result<T, ReadError>,
    ) -> Result<T> {
        loop {
            let page = {
                let log = self.log.read();
                // Looked at again each time round, under the lock that a
                // close takes: once it is done the directory may be another
                // log's, and the segments it left listed never load.
                self.check_open()?;
                read(&log, warm)
            };
            let cold = match page {
                Ok(page) => {
                    warm.page_done();
                    return Ok(page);
                }
                Err(ReadError::Failed(err)) => return Err(err),
                Err(ReadError::Cold(cold)) => cold,
            };
            match self.load_index(&cold, share) {
                Ok(index) => warm.hold(&cold, index),
                Err(err) => {
                    // Under the lock, so a cut that has begun is done. A
                    // segment cut or removed under the load has nothing to
                    // report: the read looks at the log again without it, or
                    // finds the log closed.
                    let log = self.log.read();
                    log.check_usable()?;
                    if !cold.forgotten() {
                        return Err(err);
                    }
                }
            }
        }
    }

    /// Load the index of `cold`, and put it on disk if it had to be rebuilt.
    fn load_index(&self, cold: &ColdSegment, share: bool) -> Result<Arc<FrameIndex>> {
        #[cfg(test)]
        self.gates.park(SealStep::IndexCold);
        let loaded = cold.load(share)?;
        if loaded.rebuilt {
            self.rewrite_index(cold, &loaded.index);
        }
        Ok(loaded.index)
    }

    /// Put a rebuilt index on disk, unless the log stopped or let go of the
    /// segment: another file may have its name by now. A cut or a purge
    /// waits for the write on `seal`, before it takes `log`, so an append
    /// does not wait for it.
    fn rewrite_index(&self, cold: &ColdSegment, index: &FrameIndex) {
        let Ok(_fence) = self.fenced() else { return };
        let _seal = self.seal.lock();
        if !cold.forgotten() {
            cold.rewrite(index);
        }
    }

    /// Records from `range.start`, about `range.max_bytes` of them, and the
    /// end the read ran to. Skipping trims, a start below the readable base
    /// is refused as a record log refuses it; with them nothing is.
    fn read_records(
        &self,
        range: ReadRange,
        trims: TrimRecords,
    ) -> Result<(Vec<LogRecord>, Offset)> {
        let skip = matches!(trims, TrimRecords::Skip);
        // A client read is capped as a record log's is; the Raft log reads
        // by its own budget.
        let cap = if skip {
            self.config.max_records_per_read
        } else {
            usize::MAX
        };
        let mut page = Resumed::default();
        self.read_warm(&mut Warm::default(), true, |log, warm| {
            let page = page.at(self.log_at(log), || self.page_start(log, &range, skip))?;
            read_records_into(page, log, warm, &range, skip, cap)
        })?;
        let page = page.page;
        Ok((page.read, page.seen))
    }

    /// The page of records that starts at `range.start`.
    fn page_start(&self, log: &FrameLog, range: &ReadRange, skip: bool) -> Result<Page<LogRecord>> {
        if skip {
            // The oldest entry's own offset: past the offset-rule marker
            // indexes run ahead of offsets, so the index is no offset.
            let base = log.oldest_offset();
            let mut head = self.head.lock();
            self.apply_head(&mut head);
            let oldest = base.max(head.floor());
            if range.start < oldest {
                return Err(StorageError::Trimmed {
                    requested: range.start,
                    oldest,
                    trim_headers: head.trim().map(|trim| trim.headers),
                });
            }
        }
        Ok(Page {
            from: first_index_at(log, range.start)?,
            seen: range.start,
            ..Page::default()
        })
    }

    /// What a page read over several goes must find unchanged.
    fn log_at(&self, log: &FrameLog) -> (u64, Index) {
        (self.cuts.load(Ordering::Acquire), log.oldest_index())
    }

    /// See [`RaftStore::read_entries`]. Each entry is one frame: its index is
    /// the frame's, never one derived from the record's offset.
    fn read_entries(&self, start: Index, max_bytes: usize) -> Result<Vec<(Index, LogRecord)>> {
        let mut page = Resumed::default();
        self.read_warm(&mut Warm::default(), true, |log, warm| {
            let page = page.at(self.log_at(log), || {
                Ok(Page {
                    // Below the oldest segment there is nothing to read; the
                    // caller sees the first index it gets back and decides.
                    from: start.max(log.oldest_index()),
                    ..Page::default()
                })
            })?;
            read_entries_into(page, log, warm, max_bytes)
        })?;
        Ok(page.page.read)
    }

    /// The time of the entry just below index `next`.
    fn newest_timestamp(&self, next: Index) -> Result<Option<u64>> {
        let Some(last) = next.prev() else {
            return Ok(None);
        };
        let frame = self.log.read().read_held(last, next)?.into_iter().next();
        let Some(frame) = frame.filter(|frame| frame.index == last) else {
            return Ok(None);
        };
        let records = records_from_frame(frame).map_err(StorageError::Io)?;
        Ok(records.last().map(|record| record.timestamp_micros))
    }

    /// Whether the active segment described by `info` holds at least one data
    /// record above `hidden_below` and its newest entry (and newest data
    /// record, when the last entry is non-data before the offset-rule marker)
    /// is older than `max_age`.
    fn active_expired_data(
        &self,
        info: ActiveSegmentInfo,
        hidden_below: Offset,
        now: u64,
        max_age: u64,
    ) -> Result<bool> {
        let Some(last) = info.next_index.prev() else {
            return Ok(false);
        };
        let frame = self
            .log
            .read()
            .read_held(last, info.next_index)?
            .into_iter()
            .next();
        let Some(frame) = frame.filter(|frame| frame.index == last) else {
            return Ok(false);
        };
        let records = records_from_frame(frame).map_err(StorageError::Io)?;
        let Some(newest) = records.last() else {
            return Ok(false);
        };
        if now.saturating_sub(newest.timestamp_micros) <= max_age {
            return Ok(false);
        }
        if records.iter().any(|record| record.mark.is_data()) {
            return Ok(true);
        }
        if info.switched {
            // Past the offset-rule marker, only data records advance offsets.
            // Checking against `base_offset.max(hidden_below)` confirms at
            // least one unhidden data record landed in this active segment.
            return Ok(info.next_offset > info.base_offset.max(hidden_below));
        }
        // Before the offset-rule marker, walk backwards within the active
        // segment so an idle segment holding only non-data entries (such as a
        // previous retention trim) is not sealed in a loop.
        let mut cursor = last;
        while cursor > info.first_index {
            let Some(prev) = cursor.prev() else {
                break;
            };
            let frame = self.log.read().read_held(prev, cursor)?.into_iter().next();
            let Some(frame) = frame.filter(|frame| frame.index == prev) else {
                return Ok(false);
            };
            let end_offset = offset_after(frame.base_offset, frame.count(), frame.switched)
                .unwrap_or(frame.base_offset);
            if end_offset <= hidden_below {
                return Ok(false);
            }
            let records = records_from_frame(frame).map_err(StorageError::Io)?;
            if let Some(data) = records.iter().rev().find(|record| record.mark.is_data()) {
                return Ok(now.saturating_sub(data.timestamp_micros) > max_age);
            }
            cursor = prev;
        }
        Ok(false)
    }

    /// Keep the trims of what `log` still holds.
    fn keep_head(&self, log: &FrameLog) -> Result<()> {
        let mut head = self.head.lock();
        let (base, tail) = (log.oldest_index(), log.next_index());
        if head.needs_rebuild_after_keep(base, tail) {
            *head = head_of(&self.dir, log, self.head_apply_bound())?;
        } else {
            head.keep(base, tail);
        }
        self.apply_head(&mut head);
        Ok(())
    }

    /// Where a trim's floor starts to apply: below the durable bound and
    /// the commit. An entry above either can still be lost to a crash or
    /// cut by a later leader, and its floor would hide records nobody asked
    /// to hide.
    fn head_apply_bound(&self) -> Index {
        self.durable.through().min(self.committed.next())
    }

    fn apply_head(&self, head: &mut FrameHead) {
        let pending = head.apply(self.head_apply_bound());
        self.head_floor.store(head.floor(), Ordering::Release);
        self.head_pending.store(pending, Ordering::Release);
    }

    fn head_floor(&self) -> Offset {
        if self.head_pending.load(Ordering::Acquire) {
            let mut head = self.head.lock();
            self.apply_head(&mut head);
        }
        self.head_floor.load(Ordering::Acquire)
    }

    /// Persist the applied head trim floor to `raft-floor` when the file does
    /// not yet hold it, so a purge that drops the trim entry keeps the floor
    /// and its headers. Caller must hold `self.fence` shared (not `self.log`).
    fn carry_floor_in_force(&self) -> Result<()> {
        let mut head = self.head.lock();
        self.apply_head(&mut head);
        if let Some(trim) = head.trim()
            && head
                .carried()
                .is_none_or(|carried| carried.floor < trim.floor)
        {
            let carried = head.carry(CarriedFloor {
                offset: trim.offset,
                floor: trim.floor,
                headers: trim.headers,
            });
            self.poison_on_sync_failure("the carried floor", carried)?;
            self.apply_head(&mut head);
        }
        Ok(())
    }

    fn written_commit(&self) -> bool {
        self.config.fsync_mode != FsyncMode::OnCommit
    }
}

impl FrameStore {
    fn blocking<T: Send + 'static>(
        &self,
        work: impl FnOnce(&Inner) -> Result<T> + Send + 'static,
    ) -> impl Future<Output = Result<T>> + Send + 'static {
        let inner = Arc::clone(&self.inner);
        async move {
            felix_common::blocking::spawn(move || work(&inner))
                .await
                .map_err(|err| StorageError::Io(io::Error::other(err)))?
        }
    }

    /// Wait until a sync has covered everything below `target`, syncing if
    /// none is on its way.
    async fn sync_through(&self, target: Index) -> Result<()> {
        if let Some(done) = self.inner.synced_now(target) {
            return done;
        }
        let mut turn = Arc::clone(&self.inner.sync_turn).lock_owned().await;
        loop {
            // A sync that held the turn while this waited may have covered
            // it, and a sync that spanned a cut raised nothing.
            if let Some(done) = self.inner.synced_now(target) {
                return done;
            }
            if self.tail_index_now() < target {
                return Err(StorageError::Io(io::Error::other(format!(
                    "{}: entries below {target} were cut before a sync covered them",
                    self.inner.label
                ))));
            }
            let (synced, kept) = self.sync_holding(turn).await;
            if synced? {
                build_spare(&self.inner);
            }
            turn = kept.ok_or_else(|| {
                StorageError::Io(io::Error::other("a sync's blocking task was lost"))
            })?;
        }
    }

    /// Run [`Inner::sync_now`] on a blocking thread that holds `turn` until
    /// the sync returns, then hand the turn back. A caller that stops waiting
    /// leaves the sync running, and Linux reports a writeback error to one
    /// fsync of a file: a second sync started beside it could pass and raise
    /// the durable bound before the first poisons the log. The turn is
    /// `None` only if the task was lost.
    async fn sync_holding(
        &self,
        turn: tokio::sync::OwnedMutexGuard<()>,
    ) -> (Result<bool>, Option<tokio::sync::OwnedMutexGuard<()>>) {
        let inner = Arc::clone(&self.inner);
        match felix_common::blocking::spawn(move || (inner.sync_now(), turn)).await {
            Ok((synced, turn)) => (synced, Some(turn)),
            Err(err) => (Err(StorageError::Io(io::Error::other(err))), None),
        }
    }

    /// Flush now, so a roll's seal finishes about one flush after it rather
    /// than at the next periodic sync. It takes `sync_turn` like any other.
    fn request_flush(&self) {
        let store = self.clone();
        tokio::spawn(async move {
            let _ = store.sync_through(store.tail_index_now()).await;
            // It runs no sync when another has covered the tail.
            store.inner.pacing.flush_answered();
        });
    }

    /// Wait for seal `seal` to settle, or for the log to stop.
    async fn wait_settled(&self, seal: u64) {
        let mut sealed = self.inner.sealed.subscribe();
        tokio::select! {
            _ = sealed.wait_for(|at| *at >= seal) => {}
            () = self.inner.durable.wait_stopped() => {}
        }
    }

    /// The shard's rotating encryption keyring, when the log seals on disk.
    pub fn segment_keys(&self) -> Option<crate::encryption::SegmentKeys> {
        self.inner.keys.get().cloned()
    }

    /// Install `keys` on a log opened in the clear so every segment and small
    /// state file written from now on is sealed. Any pending seal is settled
    /// first under the cut locks; the active plaintext segment rolls to a
    /// sealed segment on the next append.
    pub async fn begin_sealing(&self, keys: crate::encryption::SegmentKeys) -> Result<()> {
        if self.inner.keys.get().is_some() {
            return Ok(());
        }
        let pending = self.inner.log.read().sealing();
        if let Some(seal) = pending {
            self.settle_seal(seal).await?;
        }
        self.blocking(move |inner| {
            if inner.keys.get().is_some() {
                return Ok(());
            }
            let (_fence, _syncing, _seal, mut log) =
                inner.lock_for_cut(|log| log.sealing().is_some())?;
            if log.sealing().is_some() {
                inner.poison_on("beginning encryption", log.finish_pending_seal())?;
                inner.moved(&log);
            }
            log.set_keys(keys.clone());
            inner.producers.lock().set_keys(keys.clone());
            inner.head.lock().set_keys(keys.clone());
            let _ = inner.keys.set(keys);
            Ok(())
        })
        .await
    }

    /// Drive a pending seal through its sync and rename until settled.
    async fn settle_seal(&self, seal: u64) -> Result<()> {
        let mut turn = Arc::clone(&self.inner.sync_turn).lock_owned().await;
        loop {
            if self.inner.log.read().settled() >= seal {
                return Ok(());
            }
            self.inner.check_usable()?;
            let (synced, kept) = self.sync_holding(turn).await;
            if synced? {
                build_spare(&self.inner);
            }
            turn = kept.ok_or_else(|| {
                StorageError::Io(io::Error::other("a sync's blocking task was lost"))
            })?;
        }
    }
}

#[cfg(test)]
impl FrameStore {
    /// Hold every sync until the guard drops.
    pub(crate) async fn hold_syncs(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.inner.sync_turn.lock().await
    }

    pub(crate) fn syncs(&self) -> u64 {
        self.flushes()
    }

    /// How many appends have stopped at the ceiling.
    pub(crate) fn ceiling_stops(&self) -> u64 {
        self.inner.ceiling.stops()
    }

    /// The first index of the active segment.
    pub(crate) fn active_first(&self) -> Index {
        self.inner.log.read().active_first()
    }

    /// Fail the next sync of a sealed segment.
    pub(crate) fn fail_next_seal_sync(&self) {
        self.inner.fail_seal_sync.store(true, Ordering::Release);
    }

    pub(crate) fn sealing(&self) -> Option<u64> {
        self.inner.log.read().sealing()
    }

    /// How many seals were begun.
    pub(crate) fn seals(&self) -> u64 {
        self.inner.log.read().seals()
    }

    pub(crate) fn roll_creates(&self) -> u64 {
        self.inner.log.read().roll_creates()
    }

    pub(crate) fn spare_path(&self) -> Option<PathBuf> {
        self.inner.log.read().spare_path().map(Path::to_path_buf)
    }

    pub(crate) fn read_from_offset(
        &self,
        offset: Offset,
        max_bytes: u64,
    ) -> Result<Vec<crate::segment::frame::Frame>> {
        self.inner.log.read().read_from_offset(offset, max_bytes)
    }

    pub(crate) fn read_held(
        &self,
        from: Index,
        until: Index,
    ) -> Result<Vec<crate::segment::frame::Frame>> {
        self.inner.log.read().read_held(from, until)
    }
}

impl RaftStore for FrameStore {
    type Pending = FramePending;

    fn seals(&self) -> bool {
        self.inner.keys.get().is_some()
    }

    fn base_index(&self) -> Index {
        self.inner.positions.base_index()
    }

    fn tail_index_now(&self) -> Index {
        self.inner.positions.tail_index()
    }

    fn index_bounds(&self) -> (Index, Index) {
        self.inner.positions.bounds()
    }

    async fn tail_index(&self) -> Result<Index> {
        self.inner.check_usable()?;
        Ok(self.tail_index_now())
    }

    fn switched_at(&self, index: Index) -> Result<bool> {
        self.inner
            .log
            .read()
            .switched_at(index)?
            .ok_or(StorageError::Trimmed {
                requested: index.get(),
                oldest: RaftStore::base_index(self).get(),
                trim_headers: None,
            })
    }

    fn next_offset_after(&self, index: Index) -> Result<Offset> {
        // `None` is below the log, where a caller that derives offsets has
        // nothing to derive from.
        self.inner
            .exact_offset_at(index.next())?
            .ok_or(StorageError::Trimmed {
                requested: index.next().get(),
                oldest: RaftStore::base_index(self).get(),
                trim_headers: None,
            })
    }

    fn offset_after_record(
        &self,
        index: Index,
        base: Offset,
        record: &AppendRecord,
        switched: bool,
    ) -> io::Result<Offset> {
        let frame = frame_ref(record, UNKNOWN_WRITER, index, base, switched)?;
        offset_after(base, frame.count(), frame.switched)
            .ok_or_else(|| io::Error::other("frame offsets run past the largest offset"))
    }

    fn cuts(&self) -> u64 {
        self.inner.cuts.load(Ordering::Acquire)
    }

    fn attach_tail(&self, tail: Arc<super::tail_cache::Tail>) {
        let _ = self.inner.tail.set(tail);
    }

    fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }

    fn is_poisoned(&self) -> bool {
        self.inner.failed.lock().is_some()
    }

    /// Poison the store and wait out every change to the directory that
    /// passed its poison check, so none follows this. It may wait for one
    /// fsync. Never called from inside the store, which holds the fence.
    fn poison(&self, reason: String) {
        self.inner.poison(reason);
        drop(self.inner.fence.write());
    }

    fn write_while_open<T>(&self, write: impl FnOnce() -> io::Result<T>) -> Result<T> {
        // Under the fence, so a close waits for the write. Under the log's
        // lock too, so no append or cut runs beside it.
        let _fence = self.inner.fence.read();
        let _log = self.inner.log.read();
        if self.is_closed() {
            return Err(StorageError::Closed(self.inner.label.clone()));
        }
        write().map_err(StorageError::Io)
    }

    fn writer_at(&self, index: Index) -> impl Future<Output = Result<WriterAt>> + Send {
        self.blocking(move |inner| {
            inner.check_usable()?;
            let log = inner.log.read();
            if index < log.oldest_index() || index >= log.next_index() {
                return Ok(WriterAt::Absent);
            }
            Ok(match log.read_held(index, index.next())?.first() {
                Some(frame) if frame.index == index => WriterAt::Generation(frame.generation),
                _ => WriterAt::Absent,
            })
        })
    }

    fn last_writer(&self) -> impl Future<Output = Result<Option<(Index, WriterAt)>>> + Send {
        self.blocking(|inner| {
            inner.check_usable()?;
            Ok(inner
                .log
                .read()
                .last_held()
                .map(|last| (last.index, WriterAt::Generation(last.generation))))
        })
    }

    fn read_entries(
        &self,
        start: Index,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Vec<(Index, LogRecord)>>> + Send {
        self.blocking(move |inner| {
            inner.check_open()?;
            inner.read_entries(start, max_bytes)
        })
    }

    async fn append_pending_at_timed(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
        clock: Option<&Arc<WriteClock>>,
    ) -> Appended<FramePending> {
        self.append_at(first, records, writers, clock).await
    }

    fn sync_target(&self, pending: &FramePending) -> Option<Index> {
        (self.inner.written_commit() && !pending.holds_trim).then_some(pending.target)
    }

    fn commit_now(&self, pending: &FramePending) -> Option<Result<()>> {
        if self.inner.written_commit() && !pending.holds_trim {
            return Some(Ok(()));
        }
        self.inner.synced_now(pending.target)
    }

    async fn synced(&self, pending: &FramePending) -> Result<()> {
        if self.inner.written_commit() && !pending.holds_trim {
            self.wait_durable(pending.target).await
        } else {
            self.sync_through(pending.target).await
        }
    }

    fn synced_now(&self, target: Index) -> Option<Result<()>> {
        self.inner.synced_now(target)
    }

    fn on_durable(&self, progress: impl Fn() + Send + Sync + 'static) -> bool {
        self.inner.progress.set(Box::new(progress)).is_ok()
    }

    async fn sync(&self) -> Result<()> {
        self.sync_through(self.tail_index_now()).await
    }

    fn truncate(&self, index: Index) -> impl Future<Output = Result<()>> + Send {
        self.blocking(move |inner| {
            inner.check_usable()?;
            // At or past the active segment's first entry, a pending seal
            // is finished here.
            let (_fence, _syncing, _seal, mut log) = inner.lock_for_cut(|log| {
                log.sealing().is_some() && index >= log.active_first() && index < log.next_index()
            })?;
            if index >= log.next_index() {
                return Ok(());
            }
            // As a record log refuses it: Raft never cuts a committed entry,
            // so a cut below the commit is a caller's bug, and this copy may
            // be the last to hold what it would discard.
            let commit = inner.committed.next();
            if index < commit {
                return Err(StorageError::BelowCommit {
                    offset: index.get(),
                    commit: commit.get(),
                });
            }
            if index < log.first_index() {
                return Err(StorageError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "{}: a truncation at {index} is below the log's first index {}",
                        inner.label,
                        log.first_index()
                    ),
                )));
            }
            let kept = index.prev().filter(|_| index > log.first_index());
            inner.poison_on("a truncation", log.truncate_after(kept))?;
            inner.cut(&log);
            inner.poison_on("a truncation", inner.keep_head(&log))?;
            let producers = inner.poison_on("a truncation", producers_of(&inner.dir, &log))?;
            *inner.producers.lock() = producers;
            Ok(())
        })
    }

    fn reset_to(
        &self,
        base: Index,
        offset: Offset,
        switched: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        self.blocking(move |inner| {
            let _fence = inner.fenced()?;
            inner.carry_floor_in_force()?;
            let _seal = inner.seal.lock();
            let mut log = inner.log.write();
            if base == log.next_index() && log.last_held().is_none() {
                return Ok(());
            }
            // Saved before the records go: a batch the log held part of
            // below the new base stays refused.
            inner.poison_on("a reset", inner.producers.lock().forget_before(offset))?;
            if let Some(purged) = base.prev() {
                inner.poison_on("a reset", log.purge_through(purged))?;
            }
            let start = LogStart {
                index: base,
                offset,
            };
            inner.poison_on("a reset", log.restart_at(start, switched))?;
            inner.cut(&log);
            inner.poison_on("a reset", inner.producers.lock().reset_done())?;
            inner.poison_on("a reset", inner.keep_head(&log))?;
            let producers = inner.poison_on("a reset", producers_of(&inner.dir, &log))?;
            *inner.producers.lock() = producers;
            // Nothing below the new start is held, so nothing is owed.
            inner.durable.raise_to(base);
            Ok(())
        })
    }

    fn open_gap(
        &self,
        first: Index,
        first_offset: Offset,
    ) -> impl Future<Output = Result<()>> + Send {
        self.blocking(move |inner| {
            inner.check_usable()?;
            let gap = epochs(&inner.dir)?
                .into_iter()
                .find(|gap| gap.first == first)
                .ok_or_else(|| {
                    StorageError::Io(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "{}: no re-form epoch in raft-epoch starts at index {first}",
                            inner.label
                        ),
                    ))
                })?;
            // Starting an epoch finishes a pending seal first.
            let (_fence, _syncing, _seal, mut log) =
                inner.lock_for_cut(|log| log.sealing().is_some())?;
            // The base ends where the log does; `open_epoch` refuses any
            // other end.
            let epoch = gap.at(log.next_offset());
            if epoch.first.offset != first_offset {
                return Err(StorageError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "{}: the epoch at index {first} starts at offset {}, not {first_offset}",
                        inner.label, epoch.first.offset
                    ),
                )));
            }
            let purged = first.prev().ok_or(StorageError::Unsupported(
                "an epoch cannot start at index 0",
            ))?;
            inner.poison_on("starting an epoch", log.open_epoch(epoch, purged))?;
            inner.moved(&log);
            Ok(())
        })
    }

    fn carry_floor_before_purge(&self) -> Result<()> {
        let _fence = self.inner.fenced()?;
        self.inner.carry_floor_in_force()
    }

    fn trim_before(&self, before: Index) -> impl Future<Output = Result<()>> + Send {
        let store = self.clone();
        async move {
            // Taken before the fence, which a guard held across an await
            // cannot be.
            let turn = Arc::clone(&store.inner.trims).lock_owned().await;
            store
                .blocking(move |inner| {
                    let _turn = turn;
                    // Held through the unlinks, so a poison or a close waits
                    // for them.
                    let _fence = inner.fenced()?;
                    inner.carry_floor_in_force()?;
                    let Some(purged) = before.prev() else {
                        return Ok(());
                    };
                    let (dropped, prune_keys) = {
                        let _seal = inner.seal.lock();
                        let mut log = inner.log.write();
                        // The forgotten batches are saved first: once the
                        // segments go, no record holds them.
                        inner
                            .producers
                            .lock()
                            .prune(log.oldest_after_purge(purged).offset)?;
                        let keys_before = log.segment_key_ids();
                        let plaintext_before = log.plaintext_segments();
                        let dropped = inner.poison_on("a purge", log.drop_through(purged))?;
                        inner.moved(&log);
                        inner.poison_on("a purge", inner.keep_head(&log))?;
                        (
                            dropped,
                            !keys_before.is_subset(&log.segment_key_ids())
                                || log.plaintext_segments() < plaintext_before,
                        )
                    };
                    // Unlinked and synced off the log's lock, so appends and
                    // reads never wait on the device for a purge (#3263).
                    #[cfg(test)]
                    inner.gates.hold_unlink();
                    // A failure stops the log: the segments are off its list,
                    // and a later reset would leave them beside its new base.
                    inner.poison_on("a purge", remove_segments(&inner.dir, &dropped))?;
                    // The last segment under a key went, or a plaintext segment
                    // aged out: scan off the lock to drop unused keys and
                    // refresh the plaintext segment gauge.
                    if prune_keys && let Some(keys) = inner.keys.get() {
                        keys.prune_in_background();
                    }
                    Ok(())
                })
                .await
        }
    }

    fn accepted_vote(&self) -> (u64, Option<Arc<str>>, bool) {
        self.inner.vote.lock().accepted()
    }

    fn save_vote(
        &self,
        generation: u64,
        leader: &str,
        committed: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        let leader = leader.to_owned();
        self.blocking(move |inner| {
            let _fence = inner.fenced()?;
            let mut vote = inner.vote.lock();
            let saved = vote.save(&inner.dir, &inner.label, generation, &leader, committed);
            inner.poison_on_sync_failure("the vote", saved)
        })
    }

    fn committed(&self) -> (Index, u64) {
        self.inner.committed.get()
    }

    async fn save_committed(&self, index: Index, generation: u64) -> Result<()> {
        let Some(write) = self.inner.committed.raise(index.next(), generation) else {
            return Ok(());
        };
        if write {
            self.write_commit_now();
        } else {
            self.write_commit_later();
        }
        Ok(())
    }
}

impl FrameStore {
    /// Serve `range` from the attached Raft tail cache when the entire
    /// covered span is still held in memory and no cut, purge, trim floor
    /// change, or concurrent append moved the log underneath it.
    fn try_read_tail(&self, range: &ReadRange) -> Result<Option<ReadPage>> {
        let Some(tail) = self.inner.tail.get() else {
            return Ok(None);
        };
        self.inner.check_open()?;
        let cuts = self.cuts();
        let base_index = RaftStore::base_index(self);
        if range.start < self.readable_base() {
            return Ok(None);
        }
        let Some(hit) = tail.read_records(
            cuts,
            range.start,
            range.max_bytes,
            self.inner.config.max_records_per_read,
        ) else {
            return Ok(None);
        };
        self.inner.check_open()?;
        if self.cuts() != cuts
            || RaftStore::base_index(self) != base_index
            || range.start < self.readable_base()
        {
            return Ok(None);
        }
        if !hit.full && hit.next_index != self.tail_index_now() {
            return Ok(None);
        }
        self.inner.tail_reads.fetch_add(1, Ordering::Relaxed);
        let next = hit
            .records
            .last()
            .map_or(hit.seen.max(range.start), |record| record.offset + 1);
        Ok(Some(ReadPage {
            records: hit.records,
            next,
        }))
    }

    #[doc(hidden)]
    pub fn tail_reads_for_tests(&self) -> u64 {
        self.inner.tail_reads.load(Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn segment_page_reads_for_tests(&self) -> u64 {
        self.inner.segment_page_reads.load(Ordering::Relaxed)
    }

    #[doc(hidden)]
    pub fn clear_tail_for_tests(&self) {
        if let Some(tail) = self.inner.tail.get() {
            tail.clear();
        }
    }
}

/// A frame log read as a stream's log, with a record log's read rules.
/// Entries are written and cut only through the Raft log, so the calls
/// that would write or cut one are refused.
// Named in full, so a caller with `RaftStore` in scope is not left with
// two `truncate`s.
impl crate::log::AppendOnlyLog for FrameStore {
    fn append(&self, _records: &[AppendRecord]) -> BoxFuture<'_, Result<AppendResult>> {
        Box::pin(async { Err(written_through_raft()) })
    }

    fn read_range(&self, range: ReadRange) -> BoxFuture<'_, Result<ReadPage>> {
        match self.try_read_tail(&range) {
            Ok(Some(page)) => return Box::pin(async move { Ok(page) }),
            Err(err) => return Box::pin(async move { Err(err) }),
            Ok(None) => {}
        }
        let start = range.start;
        let read = self.blocking(move |inner| {
            inner.check_open()?;
            inner.segment_page_reads.fetch_add(1, Ordering::Relaxed);
            inner.read_records(range, TrimRecords::Skip)
        });
        Box::pin(async move {
            let (records, end) = read.await?;
            // An empty page skipped nothing but trims, so the next read
            // starts past them.
            let next = records
                .last()
                .map_or(end.max(start), |record| record.offset + 1);
            Ok(ReadPage { records, next })
        })
    }

    fn read_range_with_trims(&self, range: ReadRange) -> BoxFuture<'_, Result<Vec<LogRecord>>> {
        Box::pin(self.blocking(move |inner| {
            inner.check_open()?;
            inner
                .read_records(range, TrimRecords::Include)
                .map(|(records, _)| records)
        }))
    }

    fn tail_offset(&self) -> BoxFuture<'_, Result<Offset>> {
        Box::pin(async move {
            self.inner.check_usable()?;
            Ok(self.tail_offset_now())
        })
    }

    fn truncate(&self, _offset: Offset) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Err(written_through_raft()) })
    }

    fn seal(&self) -> BoxFuture<'_, Result<SealedSegment>> {
        Box::pin(async { Err(written_through_raft()) })
    }
}

fn written_through_raft() -> StorageError {
    StorageError::Unsupported("a frame log is written and cut only through its Raft log")
}

/// Load the indexes that lookups find unusable on the blocking pool, as a
/// page read would: the lookup itself holds the log's lock.
fn repair_indexes(inner: &Arc<Inner>) {
    let weak = Arc::downgrade(inner);
    let repair = Repair(Box::new(move |cold| {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let weak = Weak::clone(&weak);
        let _runtime = runtime.enter();
        drop(felix_common::blocking::spawn(move || {
            if let Some(inner) = weak.upgrade()
                && let Err(err) = inner.load_index(&cold, true)
                && !cold.forgotten()
            {
                tracing::warn!(log = inner.label, %err, "could not repair a sealed segment's index");
            }
        }));
    }));
    inner.log.write().repair_with(repair);
}

/// Build a spare segment for the next roll on the blocking pool, unless the
/// log has one or no runtime is here to run it.
fn build_spare(inner: &Arc<Inner>) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    if inner.check_usable().is_err() {
        return;
    }
    let Some((path, reserve)) = inner.log.write().spare_wanted() else {
        return;
    };
    let inner = Arc::downgrade(inner);
    let _runtime = runtime.enter();
    drop(felix_common::blocking::spawn(move || {
        let Some(inner) = inner.upgrade() else {
            return;
        };
        let _build = inner.spare_build.lock();
        let built = match inner.fenced() {
            // A failed directory flush puts the directory's other entries in
            // doubt too, so it stops the log; anything else only costs the
            // spare.
            Ok(_fence) => {
                let built = BlankSegment::create(&path, reserve, true);
                #[cfg(test)]
                if built.as_ref().is_err_and(StorageError::is_sync_failure) {
                    inner.gates.park(SealStep::SpareSyncFailed);
                }
                inner
                    .poison_on_sync_failure("a spare segment", built)
                    .inspect_err(|err| tracing::warn!(path = %path.display(), %err, "could not make a spare frame segment"))
                    .ok()
            }
            Err(_) => None,
        };
        // Outside the fence, so a held build never holds off a poison.
        #[cfg(test)]
        inner.gates.park(SealStep::SpareMade);
        let unused = {
            let mut log = inner.log.write();
            // Checked under `log`, which `close` takes the spare under.
            if inner.closed.load(Ordering::Acquire) {
                log.install_spare(None);
                built
            } else {
                log.install_spare(built)
            }
        };
        if let Some(unused) = unused {
            inner.remove_spare(&unused);
        }
    }));
}

/// The re-form epochs in `dir`'s `raft-epoch`, by index: the frame log
/// finds their offsets where their bases end.
pub(crate) fn epochs(dir: &Path) -> Result<Vec<EpochGap>> {
    let Some(file) = crate::raft_copy::epoch_file::load(dir)? else {
        return Ok(Vec::new());
    };
    Ok(file
        .bases
        .iter()
        .filter(|base| base.first_index > base.base_end())
        .map(|base| EpochGap {
            after: Index::new(base.base_end()),
            first: Index::new(base.first_index),
            first_offset: base.first_offset,
            lost_end: base.lost_end,
        })
        .collect())
}

/// Sync every `interval` while something written is not yet durable, on the
/// same ticks as every other periodic log flush. Ends once the log is gone
/// or stopped. False outside a Tokio runtime.
fn sync_every(inner: Weak<Inner>, interval: Duration) -> bool {
    let ended = Arc::new(AtomicBool::new(false));
    let done = {
        let (ended, inner) = (Arc::clone(&ended), inner.clone());
        move || ended.load(Ordering::Acquire) || inner.strong_count() == 0
    };
    crate::disk_log::sync::sync_aligned(interval, done, move || {
        let (ended, inner) = (Arc::clone(&ended), inner.clone());
        async move {
            let Some(inner) = inner.upgrade() else {
                return ended.store(true, Ordering::Release);
            };
            if inner.durable.is_stopped() {
                return ended.store(true, Ordering::Release);
            }
            let store = FrameStore { inner };
            let tail = store.tail_index_now();
            // A failure poisons the log, which ends these ticks next time round.
            let _ = store.sync_through(tail).await;
        }
    })
}

fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros() as u64)
}

/// A page read, as far as it has come.
struct Page<T> {
    read: Vec<T>,
    bytes: usize,
    /// The index to go on at.
    from: Index,
    /// The offset the read ran to.
    seen: Offset,
    steps: ReadStep,
}

impl<T> Default for Page<T> {
    fn default() -> Self {
        Self {
            read: Vec::new(),
            bytes: 0,
            from: Index::ZERO,
            seen: 0,
            steps: ReadStep::default(),
        }
    }
}

/// A page read that lets the log's lock go to load an index and then goes
/// on where it stopped. It starts over if entries were cut or removed
/// meanwhile, so a page never joins entries from both sides of a cut.
struct Resumed<T> {
    page: Page<T>,
    at: Option<(u64, Index)>,
}

impl<T> Default for Resumed<T> {
    fn default() -> Self {
        Self {
            page: Page::default(),
            at: None,
        }
    }
}

impl<T> Resumed<T> {
    /// The page so far, or the one `start` gives when the log is not where
    /// it was `at`.
    fn at(
        &mut self,
        at: (u64, Index),
        start: impl FnOnce() -> Result<Page<T>>,
    ) -> Result<&mut Page<T>> {
        if self.at != Some(at) {
            self.page = start()?;
            self.at = Some(at);
        }
        Ok(&mut self.page)
    }
}

/// The next frames of a page, or none at the log's end. A cold index leaves
/// the page as it was.
fn next_frames<T>(
    page: &mut Page<T>,
    log: &FrameLog,
    warm: &Warm,
    max_bytes: usize,
) -> std::result::Result<Vec<Frame>, ReadError> {
    let end = log.next_index();
    let step = page.steps.next(max_bytes.saturating_sub(page.bytes));
    let until = page.from.forward(step).min(end);
    let frames = log.read_page(page.from, until, warm)?;
    if !frames.is_empty() {
        return Ok(frames);
    }
    // A re-form's gap has no indexes: go on at the first entry past it, if
    // the log has one. Held, not read by offset: a later re-form's purged id
    // hides an earlier epoch's entries from offset reads, and they are still
    // the stream's records.
    match log.next_held_index(until) {
        Some(next) => log.read_page(next, next.forward(step).min(end), warm),
        None => Ok(Vec::new()),
    }
}

/// [`Inner::read_records`] under the log's lock, up to `cap` records.
fn read_records_into(
    page: &mut Page<LogRecord>,
    log: &FrameLog,
    warm: &Warm,
    range: &ReadRange,
    skip: bool,
    cap: usize,
) -> std::result::Result<(), ReadError> {
    let full = |page: &Page<LogRecord>| page.bytes >= range.max_bytes || page.read.len() >= cap;
    while page.from < log.next_index() && (page.read.is_empty() || !full(page)) {
        let frames = next_frames(page, log, warm, range.max_bytes)?;
        if frames.is_empty() {
            break;
        }
        let (read, spent) = (frames.len(), page.bytes);
        'frames: for frame in frames {
            page.from = frame.index.next();
            // Below the offset-rule marker an entry that holds no record
            // (a trim, a blank) still takes an offset and moves the read
            // past it. Past the marker it takes none and is not read: it
            // shares its base offset with the record after it.
            let frame_end = offset_after(frame.base_offset, frame.count(), frame.switched)
                .unwrap_or(Offset::MAX);
            if frame_end == frame.base_offset {
                page.seen = page.seen.max(frame_end);
                continue;
            }
            for record in records_from_frame(frame).map_err(StorageError::Io)? {
                // A batch entry holding the start has records before it.
                if record.offset < range.start {
                    continue;
                }
                page.seen = page.seen.max(record.offset.saturating_add(1));
                if skip && record.mark.is_trim() {
                    continue;
                }
                page.bytes += record.payload.len();
                page.read.push(record);
                if full(page) {
                    break 'frames;
                }
            }
            page.seen = page.seen.max(frame_end);
        }
        page.steps.saw(read, page.bytes - spent);
    }
    Ok(())
}

/// [`Inner::read_entries`] under the log's lock.
fn read_entries_into(
    page: &mut Page<(Index, LogRecord)>,
    log: &FrameLog,
    warm: &Warm,
    max_bytes: usize,
) -> std::result::Result<(), ReadError> {
    while page.from < log.next_index() && (page.read.is_empty() || page.bytes < max_bytes) {
        let frames = next_frames(page, log, warm, max_bytes)?;
        if frames.is_empty() {
            break;
        }
        let (read, spent) = (frames.len(), page.bytes);
        for frame in frames {
            page.from = frame.index.next();
            let index = frame.index;
            let record = record_from_frame(frame).map_err(StorageError::Io)?;
            page.bytes += record.payload.len();
            page.read.push((index, record));
            if page.bytes >= max_bytes {
                return Ok(());
            }
        }
        page.steps.saw(read, page.bytes - spent);
    }
    Ok(())
}

/// The producer table and the head of `log`, read from every record it
/// holds in one pass. Applied trims below `apply_bound` are compacted as
/// pages are scanned so memory stays bounded even when a log holds many
/// historical trim records.
fn tables_of(
    dir: &Path,
    log: &FrameLog,
    apply_bound: Index,
) -> Result<(FrameProducers, FrameHead)> {
    let mut head = FrameHead::open(dir, log.keys().cloned())?;
    let mut from = log.oldest_index();
    let mut warm = Warm::default();
    let producers = FrameProducers::rebuild(
        dir,
        log.keys().cloned(),
        log.oldest_offset(),
        log.next_offset(),
        || {
            let frames = warm.read(|warm| held_page(log, from, warm))?;
            if let Some(last) = frames.last() {
                from = last.index.next();
            }
            for frame in frames
                .iter()
                .filter(|frame| matches!(frame.kind, FrameKind::Trim { .. }))
            {
                let index = frame.index;
                let record = record_from_frame(frame.clone()).map_err(StorageError::Io)?;
                head.observe_record(index, &record);
            }
            head.apply(apply_bound);
            records_of(frames)
        },
    )?;
    Ok((producers, head))
}

/// Rebuild the head of `log` by scanning every trim frame it holds,
/// compacting applied trims below `apply_bound` along the way.
fn head_of(dir: &Path, log: &FrameLog, apply_bound: Index) -> Result<FrameHead> {
    let mut head = FrameHead::open(dir, log.keys().cloned())?;
    let mut from = log.oldest_index();
    let mut warm = Warm::default();
    loop {
        let frames = warm.read(|warm| held_page(log, from, warm))?;
        let Some(last) = frames.last() else {
            break;
        };
        let next = last.index.next();
        for frame in frames
            .into_iter()
            .filter(|frame| matches!(frame.kind, FrameKind::Trim { .. }))
        {
            let index = frame.index;
            let record = record_from_frame(frame).map_err(StorageError::Io)?;
            head.observe_record(index, &record);
        }
        head.apply(apply_bound);
        from = next;
    }
    Ok(head)
}

/// The highest trim floor recorded by any held frame at or below `through`.
fn trim_floor_through(log: &FrameLog, through: Index) -> Result<Offset> {
    let mut floor = 0;
    let mut from = log.oldest_index();
    let mut warm = Warm::default();
    while from <= through {
        let frames = warm.read(|warm| held_page(log, from, warm))?;
        let Some(last) = frames.last() else {
            break;
        };
        for frame in &frames {
            if frame.index > through {
                return Ok(floor);
            }
            if let FrameKind::Trim { floor: trim_floor } = frame.kind {
                floor = floor.max(trim_floor);
            }
        }
        let Some(next) = last.index.checked_next() else {
            break;
        };
        from = next;
    }
    Ok(floor)
}

/// The index of the entry holding `offset`, or the first one after it.
/// Offsets and indexes part at a re-form's gap and wherever an entry takes
/// other than one offset, so this reads frame headers.
fn first_index_at(log: &FrameLog, offset: Offset) -> Result<Index> {
    Ok(log
        .held_index_at_offset(offset)?
        .unwrap_or_else(|| log.next_index()))
}

/// The producer table of `log`, read from every record it holds.
fn producers_of(dir: &Path, log: &FrameLog) -> Result<FrameProducers> {
    let mut from = log.oldest_index();
    let mut warm = Warm::default();
    FrameProducers::rebuild(
        dir,
        log.keys().cloned(),
        log.oldest_offset(),
        log.next_offset(),
        || {
            let frames = warm.read(|warm| held_page(log, from, warm))?;
            if let Some(last) = frames.last() {
                from = last.index.next();
            }
            records_of(frames)
        },
    )
}

/// Every record `frames` hold, in order.
fn records_of(frames: Vec<crate::segment::frame::Frame>) -> Result<Vec<LogRecord>> {
    let mut records = Vec::with_capacity(frames.len());
    for frame in frames {
        records.extend(records_from_frame(frame).map_err(StorageError::Io)?);
    }
    Ok(records)
}

/// A few entries from index `from` on, below the purged id too; none past
/// the end.
fn held_page(
    log: &FrameLog,
    from: Index,
    warm: &Warm,
) -> std::result::Result<Vec<Frame>, ReadError> {
    const STEP: u64 = 64;
    log.read_page(from, from.forward(STEP), warm)
}

/// Minimum size counted for a durable shard (1 MiB): a segment reserves up to
/// 1 MiB when created, so empty shards still count toward tenant storage usage.
pub const MIN_SHARD_STORAGE_BYTES: u64 = 1024 * 1024;

impl FrameStore {
    /// Bytes held by the log's sealed segments plus its active segment, as
    /// retention weighs them.
    pub fn log_bytes(&self) -> u64 {
        let (sealed, active) = self.inner.log.read().sealed_sizes();
        sealed
            .into_iter()
            .map(|(_, bytes)| bytes)
            .fold(active, u64::saturating_add)
    }

    /// Exact bytes held by this shard's log segments plus its `raft-snapshot`
    /// file, before applying [`MIN_SHARD_STORAGE_BYTES`].
    pub fn storage_bytes(&self) -> u64 {
        let log = self.log_bytes();
        let snapshot = crate::fs::metadata(self.inner.dir.join(super::snapshot::FILE_NAME))
            .map(|meta| meta.len())
            .unwrap_or(0);
        log.saturating_add(snapshot)
    }

    /// Bytes counted for this shard in tenant storage usage reports:
    /// `max(log_bytes + snapshot_bytes, 1 MiB)`.
    pub fn counted_storage_bytes(&self) -> u64 {
        self.storage_bytes().max(MIN_SHARD_STORAGE_BYTES)
    }

    /// Whether this shard seals frames on disk (each frame carries a 16-byte
    /// authentication tag).
    pub fn is_sealed(&self) -> bool {
        self.inner.keys.get().is_some()
    }
}

#[cfg(test)]
pub(crate) mod tests;
