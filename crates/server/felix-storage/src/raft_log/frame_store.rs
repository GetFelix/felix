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

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use tokio::sync::watch;

use super::entry_frame::{frame_from_record, frame_ref, record_from_frame, records_from_frame};
use super::frame_log::{
    EpochGap, FrameLog, FrameLogConfig, LogStart, OffsetRuns, Wrote, offset_after, remove_segments,
};
use super::purged;
use super::store::{Appended, RaftStore};
use crate::disk_log::dir_lock::DirLock;
use crate::disk_log::{
    COMMIT_PERSIST_INTERVAL, CarriedFloor, ForgottenCuts, FrameHead, FrameProducers, HeadTrim,
    InlineWrites, ProducerSequence, Refused, UnfinishedBatch, VoteFile, WriteClock, WriterAt,
};
use crate::log::Index;
use crate::log::position::one_per_entry;
use crate::log::{
    AppendRecord, AppendResult, BoxFuture, CondPiece, FsyncMode, LogConfig, LogRecord, Offset,
    ReadPage, ReadRange, RecordMark, Retention, SealedSegment, UNKNOWN_WRITER, WrittenBy,
};
use crate::segment::TrimRecords;
use crate::segment::frame::writer::BlankSegment;
use crate::segment::frame::{FrameKind, FrameRef, WriteFrame};
use crate::{Result, StorageError, metrics_names};

/// The most records one client read returns: a record log's default.
const MAX_RECORDS_PER_READ: usize = 10_000;

/// The file the commit id is kept in.
pub(crate) const COMMITTED_FILE: &str = "raft-committed";

/// The most a leader's appends wait at the ceiling for one pending seal,
/// all together, before they write on. openraft's core awaits each append,
/// and holds the leader's heartbeats and its answers to votes while it
/// does, so the wait stays well under a heartbeat, and a slow seal costs
/// it once rather than on every append. A follower does not wait at all.
const APPEND_WAIT: Duration = Duration::from_millis(100);

/// The longest one sleep of a paced write. The wait is rechecked after
/// each, so a rate sample far too low cannot hold a write once a sync has
/// caught the log up.
const ADMIT_STEP: Duration = Duration::from_millis(50);

/// How far behind its disk a leader's log must be, in time to sync the
/// backlog at the measured rate, before its writes are paced. A disk that
/// keeps up but is synced only every interval (`Periodic`) builds a backlog
/// in bytes that it clears in a moment; that is no reason to pace.
const ADMIT_LAG: Duration = Duration::from_millis(500);

/// A paced write owing less than this goes at once and carries the debt to
/// the next: a timer cannot sleep that briefly, and the proposer drains
/// writes one at a time, so rounding each share up to a timer tick would
/// cap the drains and add latency on a disk that is barely behind.
const ADMIT_LEAST: Duration = Duration::from_millis(2);

/// The least a sync must cover for the rate it shows to count: a small
/// sync's time is mostly the flush's fixed cost.
const RATE_SAMPLE_BYTES: u64 = 1 << 20;

/// How a [`FrameStore`] lays out and syncs its log.
#[derive(Debug, Clone, Copy)]
pub struct FrameStoreConfig {
    pub frames: FrameLogConfig,
    pub fsync_mode: FsyncMode,
}

impl From<&LogConfig> for FrameStoreConfig {
    /// The settings a frame log takes from a record log's. The one place a
    /// group's [`LogConfig`] becomes a frame store's.
    fn from(config: &LogConfig) -> Self {
        Self {
            frames: FrameLogConfig {
                segment_bytes: config.segment_size_bytes,
                index_spacing_bytes: config.index_spacing_bytes,
                preallocate: config.preallocate_segments,
                repair_checksum_tail: config.repair_checksum_tail,
            },
            fsync_mode: config.fsync_mode,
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

/// What [`Inner::tail_at`] keeps.
struct TailAt {
    /// The oldest index. `offsets.next()` pairs the next index with the
    /// next offset.
    base: Index,
    offsets: OffsetRuns,
}

struct Inner {
    label: String,
    dir: PathBuf,
    config: FrameStoreConfig,
    log: parking_lot::RwLock<FrameLog>,
    /// The log's next index and oldest index, readable without the lock.
    tail: AtomicU64,
    base: AtomicU64,
    /// The oldest index with the base offsets up to the tail together, so
    /// a reader never pairs one move's base with another's tail.
    tail_at: parking_lot::Mutex<TailAt>,
    base_offset: AtomicU64,
    cuts: AtomicU64,
    durable: watch::Sender<Durable>,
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
    /// `syncing`, this, `log`. `commit_write` comes after `fence` and is
    /// never taken with `log` held. `committed` is taken last of all.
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
    /// The log's settled seal (see [`FrameLog::settled`]), for appends that
    /// wait for one at the ceiling.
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
    /// Frame bytes appended since the open. A sync notes how far it covered
    /// in [`Durable::bytes`].
    bytes_written: AtomicU64,
    /// [`Durable::bytes`], read without the watch's lock.
    durable_bytes: AtomicU64,
    /// The rate syncs make data durable, in bytes a second (`f64` bits),
    /// averaged; 0 until measured. Each sample is the bytes one sync covered
    /// over the time that sync took.
    sync_rate: AtomicU64,
    /// The last sync that covered anything ended with at least as many
    /// bytes newly written as it covered: the disk is falling behind the
    /// log, not just an interval behind it.
    behind: AtomicBool,
    /// Whether this log's member leads its group, as the group last said.
    /// Only a leader's append waits at the ceiling. True until told, for a
    /// log no group runs.
    leading: AtomicBool,
    /// When the next admitted write may go, while pacing.
    admit_at: parking_lot::Mutex<Option<tokio::time::Instant>>,
    /// The backlog at which pacing starts, fixed by a test (0 when not).
    admit_backlog_fixed: AtomicU64,
    /// [`FrameLog::overshoot_bytes`] as of the last append, so admission
    /// takes no lock on the log.
    overshoot: AtomicU64,
    /// [`APPEND_WAIT`], which a test may raise (nanoseconds).
    ceiling_wait: AtomicU64,
    /// The seal a leader's appends last waited on at the ceiling, and how
    /// long they have waited on it in all.
    ceiling_spent: parking_lot::Mutex<(u64, Duration)>,
    /// The pending seal an append has written past the ceiling for, or
    /// `u64::MAX`. Later appends go past it inline until that seal settles:
    /// stopping each at the ceiling cost every one a flush request and a
    /// second trip to a blocking worker.
    passed_seal: AtomicU64,
    /// Appends that stopped at the ceiling.
    #[cfg(test)]
    ceiling_stops: AtomicU64,
    #[cfg(test)]
    extensions_applied: AtomicU64,
    failed: parking_lot::Mutex<Option<String>>,
    closed: AtomicBool,
    /// Fails the next sync, for a test.
    fail_next_sync: AtomicBool,
    /// Fails the first sync that reaches past this index, for a test.
    fail_sync_past: AtomicU64,
    /// Leaves out the poison marker, as a failed write of it would.
    fail_poison_marker: AtomicBool,
    /// A write of the commit id waits for its interval.
    commit_trailing: AtomicBool,
    /// The lock on `dir`, held while the log is open. Taken out by a close,
    /// so a log opened after it returns finds the directory free.
    dir_lock: parking_lot::Mutex<Option<DirLock>>,
    progress: OnceLock<Box<dyn Fn() + Send + Sync>>,
    vote: parking_lot::Mutex<VoteFile>,
    committed: parking_lot::Mutex<Committed>,
    /// Holds `dir` tracked while this log is open: see `io::sync_dir`.
    _tracked: crate::io::TrackedDir,
    /// Held across each write of the commit file, so the last one to land
    /// is of the newest id. `committed` is never held across one: every
    /// `save_committed` and read takes it.
    commit_write: parking_lot::Mutex<()>,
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
    /// Appends written on their caller's thread.
    #[cfg(test)]
    inline_appends: AtomicU64,
    /// Stops fsyncs just before they start, for a test.
    #[cfg(test)]
    fsync_gate: (parking_lot::Mutex<FsyncGate>, parking_lot::Condvar),
    /// Fsyncs that reached the gate.
    #[cfg(test)]
    at_fsync: AtomicU64,
    /// Stops a trim's unlinks just before they start, for a test.
    #[cfg(test)]
    unlink_gate: (parking_lot::Mutex<bool>, parking_lot::Condvar),
    /// Trims that reached the gate.
    #[cfg(test)]
    at_unlink: AtomicU64,
    /// Stops a flush at a step of a seal, for a test.
    #[cfg(test)]
    seal_gate: (parking_lot::Mutex<SealGate>, parking_lot::Condvar),
    /// The next sync of a sealed segment fails, for a test.
    #[cfg(test)]
    fail_seal_sync: AtomicBool,
    /// Reads of an entry's base offset from disk fail, for a test.
    #[cfg(test)]
    fail_offset_reads: AtomicBool,
    /// Added to what `offset_after_record` says, for a test.
    #[cfg(test)]
    skew_offset_after_record: AtomicU64,
}

/// The steps of a flush that finishes a seal, where a test can stop it.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum SealStep {
    /// The sync of the sealed segment failed; the log is not yet poisoned.
    SealSyncFailed,
    /// The sealed segment was synced.
    SealedSynced,
    /// The active segment was synced; the seal lock is not yet taken.
    BeforeRename,
    /// The seal lock is held; `log` is not yet taken.
    InRename,
    /// The poison was checked and the rename has not run. The fence is
    /// held, so a poison waits.
    PoisonChecked,
    /// The active segment was renamed; the directory is not yet synced.
    Renamed,
    /// The directory was synced; the durable bound has not risen.
    DirSynced,
    /// The active segment was synced by a flush that captured no seal.
    Synced,
    /// The sync of the active segment failed; the log is not yet poisoned.
    SyncFailed,
    /// A spare's directory sync failed; the log is not yet poisoned.
    SpareSyncFailed,
    /// A spare segment was made and not yet handed to the log.
    SpareMade,
    /// A truncation or an epoch start holds its locks and has checked the
    /// poison. The fence is held, so a poison waits.
    CutChecked,
}

#[cfg(test)]
#[derive(Debug, Default)]
struct SealGate {
    held: std::collections::HashSet<SealStep>,
    reached: std::collections::HashMap<SealStep, u64>,
}

/// What one pass of an append wrote.
enum AppendStep {
    /// The log's next index was not the append's first.
    Stale,
    /// Every frame, and whether the append rolled a segment.
    Done(FramePending, Vec<AppendRecord>, bool),
    /// Frames from the rest wait for seal `seal`.
    Waiting {
        seal: u64,
        rest: Vec<crate::segment::frame::Frame>,
        records: Vec<AppendRecord>,
        holds_trim: bool,
    },
}

#[cfg(test)]
#[derive(Debug, Default)]
struct FsyncGate {
    held: bool,
    passes: u64,
}

/// Everything below `through` is on disk. `stopped` is set once the log is
/// poisoned or closed, so waiters stop waiting.
#[derive(Debug, Clone, Copy, Default)]
struct Durable {
    /// One past the last index a sync covered.
    through: Index,
    stopped: bool,
    /// [`Inner::bytes_written`] as of the last sync that raised `through`.
    bytes: u64,
}

#[derive(Debug, Default)]
struct Committed {
    /// One past the committed index, and its generation.
    next: Index,
    generation: u64,
    /// When the id was last written to disk.
    saved_at: Option<tokio::time::Instant>,
    /// What was last written.
    on_disk: (Index, u64),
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
        let mut log =
            FrameLog::open_with_gaps(dir, label, config.frames, start, switched, None, &epochs)?;
        if let Some(purged) = purged {
            log.hide_through(purged);
        }
        let vote = VoteFile::open(dir)?;
        let committed = load_committed(dir, &log)?;
        // Every mark starts at or above the committed index.
        log.know_offsets_from(committed.0)?;
        let (producers, head) = tables_of(dir, &log)?;
        let tail = log.next_index();
        let overshoot = log.overshoot_bytes();
        let inner = Arc::new(Inner {
            label: label.to_owned(),
            dir: dir.to_path_buf(),
            config,
            tail: AtomicU64::new(tail.get()),
            base: AtomicU64::new(log.oldest_index().get()),
            tail_at: parking_lot::Mutex::new(TailAt {
                base: log.oldest_index(),
                offsets: log.offset_runs().clone(),
            }),
            base_offset: AtomicU64::new(log.oldest_offset()),
            log: parking_lot::RwLock::new(log),
            cuts: AtomicU64::new(0),
            // The open synced what it found.
            durable: watch::Sender::new(Durable {
                through: tail,
                stopped: false,
                bytes: 0,
            }),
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
            bytes_written: AtomicU64::new(0),
            durable_bytes: AtomicU64::new(0),
            sync_rate: AtomicU64::new(0),
            behind: AtomicBool::new(false),
            leading: AtomicBool::new(true),
            admit_at: parking_lot::Mutex::new(None),
            admit_backlog_fixed: AtomicU64::new(0),
            overshoot: AtomicU64::new(overshoot),
            ceiling_wait: AtomicU64::new(APPEND_WAIT.as_nanos() as u64),
            ceiling_spent: parking_lot::Mutex::new((0, Duration::ZERO)),
            passed_seal: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            ceiling_stops: AtomicU64::new(0),
            #[cfg(test)]
            extensions_applied: AtomicU64::new(0),
            failed: parking_lot::Mutex::new(None),
            closed: AtomicBool::new(false),
            fail_next_sync: AtomicBool::new(false),
            fail_sync_past: AtomicU64::new(u64::MAX),
            fail_poison_marker: AtomicBool::new(false),
            commit_trailing: AtomicBool::new(false),
            dir_lock: parking_lot::Mutex::new(Some(lock)),
            progress: OnceLock::new(),
            vote: parking_lot::Mutex::new(vote),
            _tracked: tracked,
            committed: parking_lot::Mutex::new(Committed {
                next: committed.0,
                generation: committed.1,
                saved_at: None,
                on_disk: committed,
            }),
            commit_write: parking_lot::Mutex::new(()),
            producers: parking_lot::Mutex::new(producers),
            head: parking_lot::Mutex::new(head),
            head_floor: AtomicU64::new(0),
            // Applied at the first read.
            head_pending: AtomicBool::new(true),
            syncs: AtomicU64::new(0),
            inline: InlineWrites::default(),
            #[cfg(test)]
            inline_appends: AtomicU64::new(0),
            #[cfg(test)]
            fsync_gate: Default::default(),
            #[cfg(test)]
            at_fsync: AtomicU64::new(0),
            #[cfg(test)]
            unlink_gate: Default::default(),
            #[cfg(test)]
            at_unlink: AtomicU64::new(0),
            #[cfg(test)]
            seal_gate: Default::default(),
            #[cfg(test)]
            fail_seal_sync: AtomicBool::new(false),
            #[cfg(test)]
            fail_offset_reads: AtomicBool::new(false),
            #[cfg(test)]
            skew_offset_after_record: AtomicU64::new(0),
        });
        build_spare(&inner);
        if let FsyncMode::Periodic { interval } = config.fsync_mode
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

    /// Whether an entry of `generation` ends where the entry at index
    /// `point` starts. That entry took the offset below the cut, or is a
    /// blank after it that took none: a backup point names the term of the
    /// last entry its leader acknowledged, which may be either. Several
    /// entries end there only after the offset-rule marker; before it this
    /// reads the entry at `point - 1` alone. `purged` stands in when the
    /// walk passes the log's start.
    async fn ends_with_generation(
        &self,
        point: Index,
        generation: u64,
        purged: Option<u64>,
    ) -> Result<bool> {
        self.blocking(move |inner| {
            inner.check_usable()?;
            let log = inner.log.read();
            let mut at = point;
            while let Some(index) = at.prev()
                && index >= log.oldest_index()
            {
                let Some(frame) = log
                    .read_held(index, index.next())?
                    .into_iter()
                    .find(|frame| frame.index == index)
                else {
                    return Ok(false);
                };
                if frame.generation == generation {
                    return Ok(true);
                }
                if frame.end_offset() != Some(frame.base_offset) {
                    return Ok(false);
                }
                at = index;
            }
            Ok(at > Index::ZERO && purged == Some(generation))
        })
        .await
    }

    /// Cut the log back to `point`, an index (see [`Self::index_at_point`]),
    /// and save `point` as one past the committed index, raised or lowered: a restore goes back in time
    /// on purpose. Refused with [`StorageError::OutsideLog`] when the log
    /// ends before `point` or begins after it, and with nothing written
    /// unless an entry ending at `point` was written by `generation` (see
    /// [`Self::ends_with_generation`]). `purged`
    /// is the generation of the purged or snapshotted id at `point - 1`,
    /// which stands in when the log starts at `point`. Running it again is
    /// a no-op.
    pub(crate) async fn restore_to(
        &self,
        point: Index,
        generation: Option<u64>,
        purged: Option<u64>,
    ) -> Result<()> {
        let (base, tail) = {
            let at = self.inner.tail_at.lock();
            (at.base, at.offsets.next().0)
        };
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
        if let Some(expect) = generation
            && !self.ends_with_generation(point, expect, purged).await?
        {
            let why = if below == 0 {
                "no record of its term, so this copy cannot show it holds the point".to_string()
            } else {
                format!(
                    "the entry below {point} is of generation {below}, but the point's is {expect}; this copy holds another leader's entries there"
                )
            };
            return Err(StorageError::Io(io::Error::other(format!(
                "{}: {why}",
                self.inner.label
            ))));
        }
        // On disk before anything is cut, so a restore interrupted between
        // the two can be run again.
        self.blocking(move |inner| {
            inner.check_usable()?;
            let _writing = inner.commit_write.lock();
            if inner.committed.lock().on_disk != (point, below) {
                inner.poison_on_sync_failure(
                    "the commit file",
                    store_committed(&inner.dir, point, below),
                )?;
            }
            let mut committed = inner.committed.lock();
            committed.on_disk = (point, below);
            committed.next = point;
            committed.generation = below;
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

    pub fn producer_unfinished(&self, producer_id: u64, sequence: u64) -> Option<UnfinishedBatch> {
        self.inner
            .producers
            .lock()
            .state()
            .unfinished(producer_id, sequence)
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

    /// The cut batches a copy of this log that starts at `base` has to
    /// refuse by name. Read from the log's oldest record a few entries at a
    /// time, so appends go on in between; a purge meanwhile starts it over.
    pub async fn forgotten_cuts_from(&self, base: Offset) -> Result<ForgottenCuts> {
        self.blocking(move |inner| {
            'scan: loop {
                let (oldest, mut from, mut carried) = {
                    let log = inner.log.read();
                    inner.check_usable()?;
                    let carried = inner.producers.lock().carried_from();
                    (log.oldest_index(), log.oldest_index(), carried)
                };
                while one_per_entry::offset_at(from) < base {
                    let frames = {
                        let log = inner.log.read();
                        inner.check_usable()?;
                        if log.oldest_index() != oldest {
                            continue 'scan;
                        }
                        held_frames(&log, from)?
                    };
                    let Some(last) = frames.last() else { break };
                    from = last.index.next();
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

    /// Take in the cut batches a snapshot at `base` carries, saved before
    /// this returns, ahead of the reset to `base`.
    pub async fn remember_forgotten_cuts(&self, base: Offset, cuts: ForgottenCuts) -> Result<()> {
        self.blocking(move |inner| {
            let _fence = inner.fenced()?;
            let installed = inner.producers.lock().install(base, cuts);
            inner.poison_on_sync_failure("the forgotten cuts", installed)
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
        RaftStore::base_offset(self).max(self.inner.head_floor())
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
        self.inner.head.lock().floor_as_of(index)
    }

    pub fn carried_floor(&self) -> Option<CarriedFloor> {
        self.inner.head.lock().carried()
    }

    /// See [`DiskLog::retention_cut`](crate::DiskLog::retention_cut): where
    /// `bounds` would start the log, always a segment boundary. The leader
    /// hides what it names with a head trim; only a purge removes segments.
    pub async fn retention_cut(&self, bounds: Retention) -> Result<Option<Offset>> {
        if !bounds.is_set() {
            return Ok(None);
        }
        let hidden_below = self.inner.head_floor();
        self.blocking(move |inner| {
            inner.check_usable()?;
            let (sealed, active) = inner.log.read().sealed_sizes();
            let mut total = sealed.iter().map(|(_, bytes)| bytes).sum::<u64>() + active;
            let max_age = bounds
                .age
                .map(|age| age.as_micros().min(u128::from(u64::MAX)) as u64);
            let now = now_micros();
            let mut cut = None;
            for (next, bytes) in sealed {
                // The segment ends at an index. Past the offset-rule marker
                // its offset can be lower, and the cut is a trim's floor.
                let Some(end) = inner.log.read().offset_at(next)? else {
                    break;
                };
                let hidden = end <= hidden_below;
                let over_size = bounds.bytes.is_some_and(|max| total > max);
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
                    break;
                }
                total = total.saturating_sub(bytes);
                cut = Some(end);
            }
            Ok(cut)
        })
        .await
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
        RaftStore::base_offset(self)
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
        if next < RaftStore::base_index(self) || next > RaftStore::tail_index_now(self) {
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
    /// a base whose last entry is `base_last` (`None`: an empty base). The
    /// re-form's purged id and its gap snapshot both carry this end, so a
    /// voter and a learner that installs the snapshot start the epoch at
    /// one offset. `None` when the log no longer holds the base's last entry.
    pub fn epoch_first_offset(
        &self,
        base_last: Option<Index>,
        first: Index,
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
        Ok(Some(super::frame_log::gap_end_offset(after, first)))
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
        self.inner.tail_at.lock().offsets.next()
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

    /// The index of the entry holding `offset`, or of the first entry
    /// after it that holds a record, below the purged id too. The log's
    /// next index when nothing at or past `offset` is held. May read the
    /// segment holding `offset`.
    pub fn index_at_offset(&self, offset: Offset) -> Result<Index> {
        let log = self.inner.log.read();
        first_index_at(&log, offset)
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

    /// The settings this log was opened with.
    pub fn config(&self) -> FrameStoreConfig {
        self.inner.config
    }

    /// One past the committed index.
    pub fn committed_next_index(&self) -> Index {
        RaftStore::committed(self).0
    }

    /// The offset after the last committed entry: what a reader may be
    /// served through.
    pub fn committed_offset(&self) -> Offset {
        self.inner.next_offset_at(self.committed_next_index())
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

    /// Wait, before a leader proposes `bytes` more, while its log is ahead of
    /// the disk: far enough ahead that syncing would take a while. Each write then
    /// waits its share, `bytes` over the rate syncs measured, so writes go
    /// at the disk's pace and each pays a little instead of a few paying a
    /// seal. Not on the Raft core, where a wait would hold up heartbeats.
    pub async fn admit(&self, bytes: u64) {
        if !self.paced() {
            return;
        }
        let wait = self.inner.admission(bytes);
        if wait < ADMIT_LEAST {
            return;
        }
        let began = tokio::time::Instant::now();
        let until = began + wait;
        // In steps, rechecking the backlog after each: one skewed rate
        // sample must not hold a write long after a sync caught the log up.
        loop {
            let left = until.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                break;
            }
            tokio::time::sleep(left.min(ADMIT_STEP)).await;
            if !self.inner.paced() {
                *self.inner.admit_at.lock() = None;
                break;
            }
        }
        metrics::histogram!(metrics_names::RAFT_LOG_ADMIT_WAIT_SECONDS)
            .record(began.elapsed().as_secs_f64());
    }

    /// Whether [`Self::admit`] would pace a write now: the log is far enough
    /// ahead of its disk. A few relaxed loads and no lock, for a caller to
    /// skip [`Self::admit`] on the common path.
    pub fn paced(&self) -> bool {
        self.inner.paced() && self.inner.sync_rate() > 0.0
    }

    /// Say whether this log's member leads its group. Only a leader's
    /// append waits at the ceiling for a pending seal; a follower's writes
    /// past it at once, since openraft's core awaits every append.
    pub fn set_leading(&self, leading: bool) {
        self.inner.leading.store(leading, Ordering::Release);
    }

    /// The rate syncs have measured, in bytes a second; 0 until measured.
    pub fn sync_rate(&self) -> f64 {
        self.inner.sync_rate()
    }

    /// Set the most a leader's appends wait at the ceiling for one seal.
    /// For tests, in this crate and outside.
    #[doc(hidden)]
    pub fn set_ceiling_wait_for_tests(&self, wait: Duration) {
        self.inner
            .ceiling_wait
            .store(wait.as_nanos() as u64, Ordering::Relaxed);
    }

    /// Fix the sync rate and the backlog at which [`Self::admit`] paces.
    /// For tests, in this crate and outside.
    #[doc(hidden)]
    pub fn set_admission_for_tests(&self, rate_bytes_per_sec: f64, backlog: u64) {
        let inner = &self.inner;
        inner
            .sync_rate
            .store(rate_bytes_per_sec.to_bits(), Ordering::Relaxed);
        inner.admit_backlog_fixed.store(backlog, Ordering::Relaxed);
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

    /// Wait until the commit file holds the id in memory: `save_committed`
    /// writes it behind the call. Panics after ten seconds of wall time
    /// (paused test time would race past a write on the blocking pool), so
    /// a write that never comes fails the test.
    #[cfg(test)]
    pub(crate) async fn commit_written(&self) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            {
                let committed = self.inner.committed.lock();
                if committed.on_disk == (committed.next, committed.generation) {
                    return;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{}: the commit was never written",
                self.inner.label
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    }

    /// Move the commit (one past the committed index) in memory and leave
    /// what is saved, which nothing outside a test can do.
    #[cfg(test)]
    pub(crate) fn move_commit_offset_for_tests(&self, next: Index) {
        self.inner.committed.lock().next = next;
    }

    /// One past the committed index the commit file holds: what a restart
    /// reads back. At or below [`Self::committed_next_index`], which is
    /// saved behind the caller.
    pub fn saved_committed_next_index(&self) -> Index {
        let committed = self.inner.committed.lock();
        committed.on_disk.0.min(committed.next)
    }

    /// The offset form of [`Self::saved_committed_next_index`].
    pub fn saved_committed_offset(&self) -> Offset {
        self.inner.next_offset_at(self.saved_committed_next_index())
    }

    /// Every entry below this index survives a crash.
    pub fn durable_next_index(&self) -> Index {
        self.inner.durable.borrow().through
    }

    /// Everything below this offset survives a crash.
    pub fn durable_offset(&self) -> Offset {
        self.inner.next_offset_at(self.durable_next_index())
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
        let Some(last) = target.checked_sub(1) else {
            return Ok(());
        };
        // The durable bound counts entries, so sync through the entry holding
        // the last offset: past the offset-rule marker an offset is not an
        // index. Capped at the tail, since an offset the log never took is
        // what a cut would leave too.
        let holding = self
            .blocking(move |inner| first_index_at(&inner.log.read(), last))
            .await?;
        let through = holding.saturating_next().min(self.tail_index_now());
        self.sync_through(through).await
    }
}

/// Writes a test needs to put records in a frame log without a Raft log.
#[cfg(any(test, feature = "fault-injection"))]
impl FrameStore {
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
                }],
            },
        )?;
        let after = LogStart {
            index: base_last.next(),
            offset: base_end,
        };
        let end = super::frame_log::gap_end_offset(after, first_index);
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
        let first_offset = {
            let log = self.inner.log.read();
            let after = LogStart {
                index: log.next_index(),
                offset: log.next_offset(),
            };
            super::frame_log::gap_end_offset(after, first)
        };
        RaftStore::open_gap(self, first, first_offset).await
    }
}

impl Inner {
    /// Write the commit id as it stands, if the file holds another.
    fn persist_commit(&self) -> Result<()> {
        let _writing = self.commit_write.lock();
        let (now, on_disk) = {
            let committed = self.committed.lock();
            ((committed.next, committed.generation), committed.on_disk)
        };
        if on_disk != now {
            self.poison_on_sync_failure(
                "the commit file",
                store_committed(&self.dir, now.0, now.1),
            )?;
            self.committed.lock().on_disk = now;
        }
        Ok(())
    }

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
            self.park(SealStep::CutChecked);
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
        self.durable.send_modify(|durable| durable.stopped = true);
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
    /// reader's bound: [`Self::exact_offset_at`], with the index below the
    /// log, where no frame says (a bound never held here, such as a durable
    /// bound that starts at zero, or one a purge just passed).
    fn next_offset_at(&self, next_index: Index) -> Offset {
        match self.exact_offset_at(next_index) {
            Ok(Some(offset)) => offset,
            Ok(None) => one_per_entry::offset_at(next_index),
            // The oldest offset is below any the entry could have, so a
            // bound built on it holds readers back rather than passing them
            // over an uncommitted record. Only for a reader: anything that
            // derives an offset it keeps uses `exact_offset_at`.
            Err(error) => {
                tracing::warn!(
                    log = %self.label,
                    index = %next_index,
                    %error,
                    "no base offset for an entry the log should hold"
                );
                self.base_offset.load(Ordering::Acquire)
            }
        }
    }

    /// The base offset of the entry at `next_index`, or the next offset at
    /// or past the tail. `None` below the oldest entry the log holds. Kept
    /// in memory from the committed index at open up, so a mark turns into
    /// an offset under one short lock. Below that it reads the entry's
    /// header, and fails rather than guess when it cannot.
    fn exact_offset_at(&self, next_index: Index) -> Result<Option<Offset>> {
        let (base, tail) = {
            let at = self.tail_at.lock();
            if let Some(offset) = at.offsets.offset_at(next_index) {
                return Ok(Some(offset));
            }
            (at.base, at.offsets.next())
        };
        if next_index < base {
            return Ok(None);
        }
        if next_index > tail.0 {
            return Ok(Some(tail.1));
        }
        let log = self.log.read();
        #[cfg(test)]
        if self.fail_offset_reads.load(Ordering::Acquire) {
            return Err(StorageError::Io(io::Error::other("an offset read failed")));
        }
        match log.offset_at(next_index)? {
            Some(offset) => Ok(Some(offset)),
            // A purge between `tail_at` and the read took the entry: it is
            // below the log now, as if `base` had said so.
            None if next_index < log.oldest_index() => Ok(None),
            None => Err(StorageError::Io(io::Error::other(format!(
                "{}: no frame at index {next_index}, which the log holds",
                self.label
            )))),
        }
    }

    fn moved(&self, log: &FrameLog) {
        let overshoot = log.overshoot_bytes();
        if self.overshoot.load(Ordering::Relaxed) != overshoot {
            self.overshoot.store(overshoot, Ordering::Relaxed);
        }
        self.tail.store(log.next_index().get(), Ordering::Release);
        self.base.store(log.oldest_index().get(), Ordering::Release);
        {
            let mut at = self.tail_at.lock();
            at.base = log.oldest_index();
            at.offsets.copy_from(log.offset_runs());
        }
        self.base_offset
            .store(log.oldest_offset(), Ordering::Release);
        let settled = log.settled();
        self.sealed.send_if_modified(|at| {
            let raised = settled > *at;
            *at = (*at).max(settled);
            raised
        });
    }

    /// Count the records in frames just written, for the group-commit
    /// fan-in. Blanks, membership changes, trims and group writes hold none.
    fn note_records(&self, kinds: impl Iterator<Item = FrameKind>) {
        let records = kinds.filter(|kind| kind.holds_records()).count() as u64;
        self.records_written.fetch_add(records, Ordering::Release);
    }

    /// Count frame bytes just written. Called under `log`, so a sync that
    /// reads the count under it covers exactly that many.
    fn note_bytes(&self, log: &mut FrameLog) {
        let bytes = log.take_written();
        if bytes > 0 {
            self.bytes_written.fetch_add(bytes, Ordering::Release);
        }
    }

    /// Whether a leader may pace its writes. Not under `None`, which syncs
    /// only when asked.
    fn may_pace(&self) -> bool {
        self.config.fsync_mode != FsyncMode::None
    }

    fn sync_rate(&self) -> f64 {
        f64::from_bits(self.sync_rate.load(Ordering::Relaxed))
    }

    /// Fold a sync that made `covered` more bytes durable in `took` into
    /// the rate. Timed over the sync alone, so a disk that keeps up shows
    /// what it can take rather than what it was given.
    fn note_synced(&self, covered: u64, took: Duration) {
        let took = took.as_secs_f64();
        if covered < RATE_SAMPLE_BYTES || took <= 0.0 {
            return;
        }
        self.fold_rate(covered as f64 / took);
    }

    fn fold_rate(&self, sample: f64) {
        let old = self.sync_rate();
        let rate = if old == 0.0 {
            sample
        } else {
            (old * 3.0 + sample) / 4.0
        };
        self.sync_rate.store(rate.to_bits(), Ordering::Relaxed);
    }

    /// Bytes written that no finished sync has covered.
    fn backlog(&self) -> u64 {
        self.bytes_written
            .load(Ordering::Relaxed)
            .saturating_sub(self.durable_bytes.load(Ordering::Relaxed))
    }

    /// How long a write of `bytes` should wait before it goes to the log.
    /// Zero while the backlog is under its bound. Each write reserves its
    /// share after the last one's, so concurrent writes are spread evenly.
    fn admission(&self, bytes: u64) -> Duration {
        let rate = self.sync_rate();
        let now = tokio::time::Instant::now();
        let mut at = self.admit_at.lock();
        if rate <= 0.0 || !self.paced() {
            *at = None;
            return Duration::ZERO;
        }
        let next = at.map_or(now, |at| at.max(now)) + Duration::from_secs_f64(bytes as f64 / rate);
        *at = Some(next);
        next.saturating_duration_since(now)
    }

    /// Whether a leader's writes are paced: the last sync fell behind the
    /// log, more than half the ceiling's overshoot is unsynced, and syncing
    /// it at the measured rate would take longer than [`ADMIT_LAG`]. A disk
    /// that keeps up is never paced, however much one interval leaves
    /// unsynced: pacing would cap writes at a rate that undercounts it. A seal then has about that much to flush,
    /// and the active segment grows about as much meanwhile, so it stays
    /// short of the ceiling. A test's fixed bound replaces both.
    fn paced(&self) -> bool {
        if !self.may_pace() {
            return false;
        }
        let backlog = self.backlog();
        match self.admit_backlog_fixed.load(Ordering::Relaxed) {
            0 => {
                self.behind.load(Ordering::Relaxed)
                    && backlog >= self.overshoot.load(Ordering::Relaxed) / 2
                    && backlog as f64 >= self.sync_rate() * ADMIT_LAG.as_secs_f64()
            }
            fixed => backlog >= fixed,
        }
    }

    /// How long a leader's append at the ceiling may still wait for `seal`:
    /// what is left of [`APPEND_WAIT`] for that seal.
    fn ceiling_left(&self, seal: u64) -> Duration {
        let budget = Duration::from_nanos(self.ceiling_wait.load(Ordering::Relaxed));
        let mut spent = self.ceiling_spent.lock();
        if spent.0 != seal {
            *spent = (seal, Duration::ZERO);
        }
        budget.saturating_sub(spent.1)
    }

    /// Charge `waited` to `seal`'s ceiling budget.
    fn ceiling_waited(&self, seal: u64, waited: Duration) {
        let mut spent = self.ceiling_spent.lock();
        if spent.0 == seal {
            spent.1 += waited;
        }
    }

    /// Keep the reservation steps the last write left, for
    /// [`apply_extensions`] to run once the append is done.
    fn note_extensions(&self, log: &mut FrameLog) {
        let due = log.take_extensions();
        if !due.is_empty() {
            self.extensions.lock().extend(due);
            self.extension_due.store(true, Ordering::Release);
        }
    }

    /// Lower the durable bound to the log's end after a cut.
    fn cut(&self, log: &FrameLog) {
        self.moved(log);
        self.cuts.fetch_add(1, Ordering::AcqRel);
        let tail = log.next_index();
        self.durable
            .send_modify(|durable| durable.through = durable.through.min(tail));
    }

    fn append(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
    ) -> std::result::Result<AppendStep, Refused> {
        let _fence = match self.fenced() {
            Ok(fence) => fence,
            Err(error) => return Err(refusal(error, Some(records))),
        };
        let digests = FrameProducers::digests(&records);
        let mut log = self.log.write();
        if first != log.next_index() {
            return Ok(AppendStep::Stale);
        }
        let frames = match frames(
            &records,
            first,
            (log.next_offset(), log.next_switched()),
            &writers,
        ) {
            Ok(frames) => frames,
            Err(err) => return Err(refusal(StorageError::Io(err), None)),
        };
        match self.write_frames(&mut log, None, &frames, &records, &digests) {
            Ok(written) => Ok(written.step(&log, records)),
            Err((error, kept)) => Err(refusal(error, kept.then_some(records))),
        }
    }

    /// [`Self::append`] on the caller's thread, as a record log writes a
    /// small append: a hop to the blocking pool costs more than the write.
    /// Only when the locks are free and the frames fit in the active
    /// segment, so the write is one `pwrite` into the page cache and never
    /// a roll's file work. Otherwise the records and writers come back,
    /// with nothing changed.
    #[allow(clippy::type_complexity)]
    fn append_inline(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
    ) -> std::result::Result<std::result::Result<AppendStep, Refused>, (Vec<AppendRecord>, WrittenBy)>
    {
        if !self.inline.allow(&records) {
            return Err((records, writers));
        }
        let digests = FrameProducers::digests(&records);
        let Some(_fence) = self.fence.try_read() else {
            return Err((records, writers));
        };
        if let Err(error) = self.check_usable() {
            return Ok(Err(refusal(error, Some(records))));
        }
        let Some(mut log) = self.log.try_write() else {
            return Err((records, writers));
        };
        if first != log.next_index() {
            return Ok(Ok(AppendStep::Stale));
        }
        let frames = match frames(
            &records,
            first,
            (log.next_offset(), log.next_switched()),
            &writers,
        ) {
            Ok(frames) => frames,
            Err(err) => return Ok(Err(refusal(StorageError::Io(err), None))),
        };
        if !log.fits_active(&frames) {
            return Err((records, writers));
        }
        // Taken now, so the write never waits on it after landing: a
        // snapshot install holds it through an fsync.
        let Some(producers) = self.producers.try_lock() else {
            return Err((records, writers));
        };
        let began = std::time::Instant::now();
        let written = self.write_frames(&mut log, Some(producers), &frames, &records, &digests);
        self.inline.note_write(began.elapsed());
        #[cfg(test)]
        self.inline_appends.fetch_add(1, Ordering::Relaxed);
        Ok(match written {
            Ok(written) => Ok(written.step(&log, records)),
            Err((error, kept)) => Err(refusal(error, kept.then_some(records))),
        })
    }

    /// Write `frames`, made from `records`, at the log's next index. An
    /// error comes with whether the log is unchanged, in which case the
    /// caller gets the records back to retry.
    fn write_frames(
        &self,
        log: &mut FrameLog,
        producers: Option<parking_lot::MutexGuard<'_, FrameProducers>>,
        frames: &[FrameRef<'_>],
        records: &[AppendRecord],
        digests: &[u64],
    ) -> std::result::Result<Written, (StorageError, bool)> {
        let first = log.next_index();
        let first_offset = log.next_offset();
        let sealing = log.sealing();
        let passed = sealing.is_some_and(|seal| seal == self.passed_seal.load(Ordering::Acquire));
        let wrote = match if passed {
            log.append_past_ceiling(frames)
        } else {
            log.append_until_sealed(frames)
        } {
            Ok(wrote) => wrote,
            // Refused before anything was written: the log is as it was,
            // and the same append would be refused again.
            Err(error) if is_refusal(&error) && log.next_index() == first => {
                return Err((error, false));
            }
            // A write the disk refused (full, or an I/O error) was cut back
            // off, so the log is as it was and the append can be tried
            // again, as a record log's is.
            Err(error @ (StorageError::Full(_) | StorageError::Io(_)))
                if log.next_index() == first && log.writable() =>
            {
                return Err((error, true));
            }
            // Anything else may have left part of the append on disk, so the
            // log stops rather than write over it.
            Err(error) => {
                self.poison(format!("an append at index {first} failed ({error})"));
                return Err((error, false));
            }
        };
        let done = match wrote {
            Wrote::All => frames.len(),
            Wrote::Until { frames: done, .. } => done,
        };
        self.note_records(frames[..done].iter().map(|frame| frame.kind));
        self.note_bytes(log);
        // The frames a pending seal held back, owned, since the wait for it
        // outlives this borrow of the records.
        let rest = match wrote {
            Wrote::All => None,
            Wrote::Until { frames: done, seal } => {
                let rest = frames[done..]
                    .iter()
                    .zip(&records[done..])
                    .map(|(frame, record)| {
                        frame_from_record(
                            record.clone(),
                            frame.generation,
                            frame.index,
                            frame.base_offset,
                            frame.switched,
                        )
                    })
                    .collect::<io::Result<Vec<_>>>();
                match rest {
                    Ok(rest) => Some((seal, rest)),
                    Err(err) => {
                        let error = StorageError::Io(err);
                        self.poison(format!("an append at index {first} failed ({error})"));
                        return Err((error, false));
                    }
                }
            }
        };
        // The whole append is in the tables from here: a failure writing
        // the rest of it poisons the log.
        producers
            .unwrap_or_else(|| self.producers.lock())
            .observe(first_offset, records, digests);
        let holds_trim = records
            .iter()
            .any(|record| matches!(record.mark, RecordMark::Trim { .. }));
        if holds_trim {
            self.head.lock().observe(first, records);
            self.head_pending.store(true, Ordering::Release);
        }
        self.moved(log);
        self.note_extensions(log);
        Ok(Written {
            rest,
            holds_trim,
            rolled: log.sealing().is_some() && log.sealing() != sealing,
        })
    }

    /// Append what an append left at the ceiling, once the seal it waited
    /// for settled. Part of the append is written already, so a failure
    /// here poisons the log.
    /// With `past_ceiling`, the seal did not settle in time and every frame
    /// goes into the active segment, past the ceiling if need be.
    fn append_rest(
        &self,
        mut rest: Vec<crate::segment::frame::Frame>,
        records: Vec<AppendRecord>,
        holds_trim: bool,
        past_ceiling: bool,
    ) -> std::result::Result<AppendStep, Refused> {
        let step = (|| {
            let _fence = self.fenced()?;
            let mut log = self.log.write();
            if rest
                .first()
                .is_some_and(|frame| frame.index != log.next_index())
            {
                return Err(StorageError::Io(io::Error::other(
                    "the log moved while an append waited for a seal",
                )));
            }
            let sealing = log.sealing();
            if past_ceiling && let Some(seal) = sealing {
                self.passed_seal.store(seal, Ordering::Release);
            }
            let wrote = match past_ceiling {
                true => log.append_past_ceiling(&rest)?,
                false => log.append_until_sealed(&rest)?,
            };
            let done = match wrote {
                Wrote::All => rest.len(),
                Wrote::Until { frames: done, .. } => done,
            };
            self.note_records(rest[..done].iter().map(|frame| frame.kind));
            self.note_bytes(&mut log);
            self.moved(&log);
            self.note_extensions(&mut log);
            let written = Written {
                rest: match wrote {
                    Wrote::All => None,
                    Wrote::Until { frames: done, seal } => {
                        rest.drain(..done);
                        Some((seal, rest))
                    }
                },
                holds_trim,
                rolled: log.sealing().is_some() && log.sealing() != sealing,
            };
            Ok(written.step(&log, records))
        })();
        step.map_err(|error| {
            self.poison(format!("the rest of an append failed ({error})"));
            refusal(error, None)
        })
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
        let (point, through, cuts, written, bytes) = {
            let log = self.log.read();
            let point = self.poison_on("a sync", log.sync_point())?;
            let written = self.records_written.load(Ordering::Acquire);
            (
                point,
                log.next_index(),
                self.cuts.load(Ordering::Acquire),
                written,
                self.bytes_written.load(Ordering::Acquire),
            )
        };
        #[cfg(test)]
        self.hold_fsync();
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
            self.park(SealStep::SealSyncFailed);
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
            self.park(SealStep::SealedSynced);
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
            self.park(SealStep::SyncFailed);
            metrics::counter!(metrics_names::SYNC_FAILURES_TOTAL).increment(1);
            return self.poison_on("a sync", Err(StorageError::SyncFailed(err.to_string())));
        }
        self.syncs.fetch_add(1, Ordering::Relaxed);
        metrics::counter!(metrics_names::SYNC_TOTAL).increment(1);
        metrics::histogram!(metrics_names::SYNC_DURATION_SECONDS)
            .record(started.elapsed().as_secs_f64());
        #[cfg(test)]
        if point.seal().is_none() {
            self.park(SealStep::Synced);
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
            let mut covered = 0;
            self.durable.send_if_modified(|durable| {
                let raised = through > durable.through || bytes > durable.bytes;
                covered = bytes.saturating_sub(durable.bytes);
                durable.through = durable.through.max(through);
                durable.bytes = durable.bytes.max(bytes);
                self.durable_bytes.store(durable.bytes, Ordering::Release);
                raised
            });
            self.note_synced(covered, started.elapsed());
            if covered > 0 {
                let during = self
                    .bytes_written
                    .load(Ordering::Acquire)
                    .saturating_sub(bytes);
                self.behind.store(during >= covered, Ordering::Relaxed);
            }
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
        self.park(SealStep::BeforeRename);
        {
            let _fence = self.fence.read();
            // A poisoned log never renames: see `sync_now` and `syncing`.
            // Taken before `seal`, so truncation and purges never wait out
            // another flush's fsyncs.
            let _syncing = self.syncing.write();
            let _seal = self.seal.lock();
            #[cfg(test)]
            self.park(SealStep::InRename);
            self.check_usable()?;
            #[cfg(test)]
            self.park(SealStep::PoisonChecked);
            let mut log = self.log.write();
            if !self.poison_on("a seal", log.rename_sealed(seal))? {
                return Ok(false);
            }
        }
        #[cfg(test)]
        self.park(SealStep::Renamed);
        if let Err(err) = crate::io::sync_dir(&self.dir) {
            return self.poison_on("a seal", Err(StorageError::SyncFailed(err.to_string())));
        }
        #[cfg(test)]
        self.park(SealStep::DirSynced);
        Ok(true)
    }

    #[cfg(test)]
    fn park(&self, step: SealStep) {
        let (gate, opened) = &self.seal_gate;
        let mut gate = gate.lock();
        *gate.reached.entry(step).or_default() += 1;
        opened.notify_all();
        while gate.held.contains(&step) {
            opened.wait(&mut gate);
        }
    }

    #[cfg(test)]
    fn hold_unlink(&self) {
        let (held, opened) = &self.unlink_gate;
        let mut held = held.lock();
        self.at_unlink.fetch_add(1, Ordering::AcqRel);
        while *held {
            opened.wait(&mut held);
        }
    }

    #[cfg(test)]
    fn hold_fsync(&self) {
        let (gate, opened) = &self.fsync_gate;
        let mut gate = gate.lock();
        self.at_fsync.fetch_add(1, Ordering::AcqRel);
        while gate.held && gate.passes == 0 {
            opened.wait(&mut gate);
        }
        gate.passes = gate.passes.saturating_sub(1);
    }

    fn synced_now(&self, target: Index) -> Option<Result<()>> {
        if self.durable.borrow().through >= target {
            return Some(Ok(()));
        }
        self.check_usable().err().map(Err)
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
            MAX_RECORDS_PER_READ
        } else {
            usize::MAX
        };
        let log = self.log.read();
        if skip {
            let base = one_per_entry::offset_at(log.oldest_index());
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
        let end = log.next_index();
        let mut records = Vec::new();
        let mut bytes = 0;
        let mut from = first_index_at(&log, range.start)?;
        let mut seen = range.start;
        // Some at a time, so a read of a long log stops near its budget.
        const STEP: u64 = 64;
        while from < end && records.len() < cap && (records.is_empty() || bytes < range.max_bytes) {
            let until = from.forward(STEP).min(end);
            let mut frames = log.read_held(from, until)?;
            if frames.is_empty() {
                // A re-form's gap has no indexes: go on at the first entry
                // past it, if the log has one. Held, not read by offset:
                // a later re-form's purged id hides an earlier epoch's
                // entries from offset reads, and they are still the
                // stream's records.
                match log.next_held_index(until) {
                    Some(next) => frames = log.read_held(next, next.forward(STEP).min(end))?,
                    None => break,
                }
                if frames.is_empty() {
                    break;
                }
            }
            'frames: for frame in frames {
                from = frame.index.next();
                // Below the offset-rule marker an entry that holds no record
                // (a trim, a blank) still takes an offset and moves the read
                // past it. Past the marker it takes none and is not read: it
                // shares its base offset with the record after it.
                let frame_end = offset_after(frame.base_offset, frame.count(), frame.switched)
                    .unwrap_or(Offset::MAX);
                if frame_end == frame.base_offset {
                    seen = seen.max(frame_end);
                    continue;
                }
                for record in records_from_frame(frame).map_err(StorageError::Io)? {
                    // A batch entry holding the start has records before it.
                    if record.offset < range.start {
                        continue;
                    }
                    seen = seen.max(record.offset.saturating_add(1));
                    if skip && record.mark.is_trim() {
                        continue;
                    }
                    bytes += record.payload.len();
                    records.push(record);
                    if bytes >= range.max_bytes || records.len() >= cap {
                        break 'frames;
                    }
                }
                seen = seen.max(frame_end);
            }
        }
        Ok((records, seen))
    }

    /// See [`RaftStore::read_entries`]. Each entry is one frame: its index is
    /// the frame's, never one derived from the record's offset.
    fn read_entries(&self, start: Index, max_bytes: usize) -> Result<Vec<(Index, LogRecord)>> {
        let log = self.log.read();
        let end = log.next_index();
        let mut entries = Vec::new();
        let mut bytes = 0;
        // Below the oldest segment there is nothing to read; the caller sees
        // the first index it gets back and decides.
        let mut from = start.max(log.oldest_index());
        const STEP: u64 = 64;
        while from < end && (entries.is_empty() || bytes < max_bytes) {
            let until = from.forward(STEP).min(end);
            let mut frames = log.read_held(from, until)?;
            if frames.is_empty() {
                // A re-form's gap has no indexes, as in `read_records`.
                match log.next_held_index(until) {
                    Some(next) => frames = log.read_held(next, next.forward(STEP).min(end))?,
                    None => break,
                }
                if frames.is_empty() {
                    break;
                }
            }
            for frame in frames {
                from = frame.index.next();
                let index = frame.index;
                let record = record_from_frame(frame).map_err(StorageError::Io)?;
                bytes += record.payload.len();
                entries.push((index, record));
                if bytes >= max_bytes {
                    return Ok(entries);
                }
            }
        }
        Ok(entries)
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

    /// Keep the trims of what `log` still holds.
    fn keep_head(&self, log: &FrameLog) {
        let mut head = self.head.lock();
        head.keep(log.oldest_index(), log.next_index());
        self.apply_head(&mut head);
    }

    /// Where a trim's floor starts to apply: below the durable bound and
    /// the commit. An entry above either can still be lost to a crash or
    /// cut by a later leader, and its floor would hide records nobody asked
    /// to hide.
    fn head_apply_bound(&self) -> Index {
        let durable = self.durable.borrow().through;
        durable.min(self.committed.lock().next)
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

    /// Write the commit file on the blocking pool, behind the caller.
    /// openraft awaits `save_committed` before it applies, so a slow or
    /// failing write there would hold back an entry a majority already
    /// holds, and a failed one would stop the group before it answers. A
    /// failed flush poisons the log from here instead.
    fn write_commit_now(&self) {
        let inner = Arc::downgrade(&self.inner);
        drop(felix_common::blocking::spawn(move || {
            let Some(inner) = inner.upgrade() else {
                return;
            };
            if let Ok(_fence) = inner.fenced() {
                let _ = inner.persist_commit();
            }
        }));
    }

    /// A commit the interval held back is written once it passes, so a
    /// group that goes quiet leaves the file at its last commit.
    fn write_commit_later(&self) {
        if self.inner.commit_trailing.swap(true, Ordering::AcqRel) {
            return;
        }
        let inner = Arc::downgrade(&self.inner);
        tokio::spawn(async move {
            tokio::time::sleep(COMMIT_PERSIST_INTERVAL).await;
            let Some(inner) = inner.upgrade() else {
                return;
            };
            // Before the write, so a commit that lands during it schedules
            // another.
            inner.commit_trailing.store(false, Ordering::Release);
            let store = FrameStore { inner };
            let _ = store
                .blocking(|inner| {
                    let _fence = inner.fenced()?;
                    inner.persist_commit()?;
                    inner.committed.lock().saved_at = Some(tokio::time::Instant::now());
                    Ok(())
                })
                .await;
        });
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
        });
    }

    /// Wait for seal `seal` to settle, or for the log to stop.
    async fn wait_settled(&self, seal: u64) {
        let mut sealed = self.inner.sealed.subscribe();
        let mut durable = self.inner.durable.subscribe();
        tokio::select! {
            _ = sealed.wait_for(|at| *at >= seal) => {}
            _ = durable.wait_for(|durable| durable.stopped) => {}
        }
    }

    /// Wait for a sync someone else starts.
    async fn wait_durable(&self, target: Index) -> Result<()> {
        let mut durable = self.inner.durable.subscribe();
        let _ = durable
            .wait_for(|durable| durable.through >= target || durable.stopped)
            .await;
        self.inner.synced_now(target).unwrap_or(Ok(()))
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

    /// Stop every fsync just before it starts, until [`Self::pass_fsyncs`]
    /// or [`Self::release_fsyncs`].
    pub(crate) fn hold_fsyncs(&self) {
        self.inner.fsync_gate.0.lock().held = true;
    }

    /// Let `count` held fsyncs through.
    pub(crate) fn pass_fsyncs(&self, count: u64) {
        let (gate, opened) = &self.inner.fsync_gate;
        gate.lock().passes += count;
        opened.notify_all();
    }

    pub(crate) fn release_fsyncs(&self) {
        let (gate, opened) = &self.inner.fsync_gate;
        gate.lock().held = false;
        opened.notify_all();
    }

    /// How many appends have stopped at the ceiling.
    pub(crate) fn ceiling_stops(&self) -> u64 {
        self.inner.ceiling_stops.load(Ordering::Relaxed)
    }

    /// How many fsyncs have reached the point [`Self::hold_fsyncs`] stops at.
    pub(crate) fn fsyncs_started(&self) -> u64 {
        self.inner.at_fsync.load(Ordering::Acquire)
    }

    /// Stop every purge's unlinks just before they start, after the log's
    /// lock is let go, until [`Self::release_unlinks`].
    pub(crate) fn hold_unlinks(&self) {
        *self.inner.unlink_gate.0.lock() = true;
    }

    pub(crate) fn release_unlinks(&self) {
        let (held, opened) = &self.inner.unlink_gate;
        *held.lock() = false;
        opened.notify_all();
    }

    /// How many purges have reached the point [`Self::hold_unlinks`] stops at.
    pub(crate) fn unlinks_started(&self) -> u64 {
        self.inner.at_unlink.load(Ordering::Acquire)
    }

    /// Stop every flush that reaches `step` of a seal, until
    /// [`Self::release_seals`].
    pub(crate) fn hold_seal(&self, step: SealStep) {
        self.inner.seal_gate.0.lock().held.insert(step);
    }

    pub(crate) fn release_seal(&self, step: SealStep) {
        let (gate, opened) = &self.inner.seal_gate;
        gate.lock().held.remove(&step);
        opened.notify_all();
    }

    /// The first index of the active segment.
    pub(crate) fn active_first(&self) -> Index {
        self.inner.log.read().active_first()
    }

    /// Fail the next sync of a sealed segment.
    pub(crate) fn fail_next_seal_sync(&self) {
        self.inner.fail_seal_sync.store(true, Ordering::Release);
    }

    /// Fail every read of an entry's base offset from disk while `fail`.
    pub(crate) fn fail_offset_reads(&self, fail: bool) {
        self.inner.fail_offset_reads.store(fail, Ordering::Release);
    }

    /// Make `offset_after_record` say `by` more offsets than the log takes.
    pub(crate) fn skew_offset_after_record(&self, by: u64) {
        self.inner
            .skew_offset_after_record
            .store(by, Ordering::Release);
    }

    pub(crate) fn release_seals(&self) {
        let (gate, opened) = &self.inner.seal_gate;
        gate.lock().held.clear();
        opened.notify_all();
    }

    /// How many times a flush reached `step`.
    pub(crate) fn seal_reached(&self, step: SealStep) -> u64 {
        self.inner
            .seal_gate
            .0
            .lock()
            .reached
            .get(&step)
            .copied()
            .unwrap_or(0)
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

    pub(crate) fn durable_through(&self) -> Index {
        self.inner.durable.borrow().through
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

    fn label(&self) -> &str {
        &self.inner.label
    }

    fn dir(&self) -> &Path {
        &self.inner.dir
    }

    fn is_raft_log(&self) -> bool {
        true
    }

    fn fsync_mode(&self) -> FsyncMode {
        self.inner.config.fsync_mode
    }

    fn segment_size_bytes(&self) -> u64 {
        self.inner.config.frames.segment_bytes
    }

    fn base_index(&self) -> Index {
        Index::new(self.inner.base.load(Ordering::Acquire))
    }

    fn base_offset(&self) -> Offset {
        self.inner.base_offset.load(Ordering::Acquire)
    }

    fn tail_index_now(&self) -> Index {
        Index::new(self.inner.tail.load(Ordering::Acquire))
    }

    async fn tail_index(&self) -> Result<Index> {
        self.inner.check_usable()?;
        Ok(self.tail_index_now())
    }

    fn tail_offset_now(&self) -> Offset {
        // From `tail_at`, which a move sets whole with the log held.
        self.inner.tail_at.lock().offsets.next().1
    }

    async fn tail_offset(&self) -> Result<Offset> {
        self.inner.check_usable()?;
        Ok(self.tail_offset_now())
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
        #[cfg(test)]
        let base = base + self.inner.skew_offset_after_record.load(Ordering::Acquire);
        offset_after(base, frame.count(), frame.switched)
            .ok_or_else(|| io::Error::other("frame offsets run past the largest offset"))
    }

    fn cuts(&self) -> u64 {
        self.inner.cuts.load(Ordering::Acquire)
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

    fn cond_piece_at(&self, index: Index) -> Result<Option<CondPiece>> {
        let log = self.inner.log.read();
        if index < log.oldest_index() || index >= log.next_index() {
            return Ok(None);
        }
        Ok(log
            .read_held(index, index.next())?
            .first()
            .filter(|frame| frame.index == index)
            .and_then(|frame| match frame.kind {
                FrameKind::Piece(piece) => match super::entry_frame::mark_of(piece) {
                    Some(RecordMark::CondPiece(piece)) => Some(piece),
                    _ => None,
                },
                _ => None,
            }))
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

    fn read_range_with_trims(
        &self,
        range: ReadRange,
    ) -> impl Future<Output = Result<Vec<LogRecord>>> + Send {
        self.blocking(move |inner| {
            inner.check_open()?;
            inner
                .read_records(range, TrimRecords::Include)
                .map(|(records, _)| records)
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
        _clock: Option<&Arc<WriteClock>>,
    ) -> Appended<FramePending> {
        let mut step = match self.inner.append_inline(first, records, writers) {
            Ok(step) => step,
            Err((records, writers)) => {
                let inner = Arc::clone(&self.inner);
                felix_common::blocking::spawn(move || inner.append(first, records, writers))
                    .await
                    .unwrap_or_else(|err| {
                        Err(refusal(StorageError::Io(io::Error::other(err)), None))
                    })
            }
        };
        loop {
            if self.inner.extension_due.load(Ordering::Acquire) {
                apply_extensions(&self.inner);
            }
            match step? {
                AppendStep::Stale => return Ok(None),
                AppendStep::Done(pending, records, rolled) => {
                    if rolled {
                        self.request_flush();
                    }
                    return Ok(Some((pending, records)));
                }
                AppendStep::Waiting {
                    seal,
                    rest,
                    records,
                    holds_trim,
                } => {
                    #[cfg(test)]
                    self.inner.ceiling_stops.fetch_add(1, Ordering::Relaxed);
                    // At the ceiling. The core awaits this append, so only a
                    // leader waits, as a backstop to its pacing, and only
                    // for what is left of the seal's budget; a follower
                    // writes on at once. The wait holds no lock and no
                    // blocking worker: the flush that settles the seal needs
                    // both. A seal still pending lets the segment grow.
                    self.request_flush();
                    let left = self.inner.ceiling_left(seal);
                    let settled = if self.inner.leading.load(Ordering::Acquire) && !left.is_zero() {
                        let began = tokio::time::Instant::now();
                        let settled = tokio::time::timeout(left, self.wait_settled(seal))
                            .await
                            .is_ok();
                        let waited = began.elapsed();
                        self.inner.ceiling_waited(seal, waited);
                        metrics::histogram!(metrics_names::RAFT_LOG_CEILING_WAIT_SECONDS)
                            .record(waited.as_secs_f64());
                        settled
                    } else {
                        // Polled once: settled already, or not waited for.
                        tokio::time::timeout(Duration::ZERO, self.wait_settled(seal))
                            .await
                            .is_ok()
                    };
                    if !settled {
                        metrics::counter!(metrics_names::RAFT_LOG_CEILING_PASSED_TOTAL)
                            .increment(1);
                    }
                    let inner = Arc::clone(&self.inner);
                    step = felix_common::blocking::spawn(move || {
                        inner.append_rest(rest, records, holds_trim, !settled)
                    })
                    .await
                    .unwrap_or_else(|err| {
                        let error = StorageError::Io(io::Error::other(err));
                        self.inner
                            .poison(format!("the rest of an append failed ({error})"));
                        Err(refusal(error, None))
                    });
                }
            }
        }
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
            let commit = inner.committed.lock().next;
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
            inner.keep_head(&log);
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
            inner.keep_head(&log);
            let producers = inner.poison_on("a reset", producers_of(&inner.dir, &log))?;
            *inner.producers.lock() = producers;
            // Nothing below the new start is held, so nothing is owed.
            inner
                .durable
                .send_modify(|durable| durable.through = durable.through.max(base));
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
                    let Some(purged) = before.prev() else {
                        return Ok(());
                    };
                    let dropped = {
                        let _seal = inner.seal.lock();
                        let mut log = inner.log.write();
                        // The forgotten batches are saved first: once the
                        // segments go, no record holds them.
                        inner
                            .producers
                            .lock()
                            .prune(log.oldest_after_purge(purged).offset)?;
                        let dropped = inner.poison_on("a purge", log.drop_through(purged))?;
                        inner.moved(&log);
                        inner.keep_head(&log);
                        dropped
                    };
                    // Unlinked and synced off the log's lock, so appends and
                    // reads never wait on the device for a purge (#3263).
                    #[cfg(test)]
                    inner.hold_unlink();
                    // A failure stops the log: the segments are off its list,
                    // and a later reset would leave them beside its new base.
                    inner.poison_on("a purge", remove_segments(&inner.dir, &dropped))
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
        let committed = self.inner.committed.lock();
        (committed.next, committed.generation)
    }

    async fn save_committed(&self, index: Index, generation: u64) -> Result<()> {
        let offset = index.next();
        let write = {
            let mut committed = self.inner.committed.lock();
            if offset <= committed.next {
                return Ok(());
            }
            committed.next = offset;
            committed.generation = generation;
            let due = committed
                .saved_at
                .is_none_or(|at| at.elapsed() >= COMMIT_PERSIST_INTERVAL);
            if due {
                committed.saved_at = Some(tokio::time::Instant::now());
            }
            due
        };
        if write {
            self.write_commit_now();
        } else {
            self.write_commit_later();
        }
        Ok(())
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
        let start = range.start;
        let read = self.blocking(move |inner| {
            inner.check_open()?;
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
        Box::pin(RaftStore::read_range_with_trims(self, range))
    }

    fn tail_offset(&self) -> BoxFuture<'_, Result<Offset>> {
        Box::pin(RaftStore::tail_offset(self))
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

/// The frames that hold `records` from index `first`, each at the base
/// offset and under the offset rule the one before it derives, borrowing
/// the records. `start` is the log's next offset and rule.
fn frames<'a>(
    records: &'a [AppendRecord],
    first: Index,
    (mut offset, mut switched): (Offset, bool),
    writers: &WrittenBy,
) -> io::Result<Vec<FrameRef<'a>>> {
    let WrittenBy::Writers(runs) = writers else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a Raft frame log takes only records with their writers",
        ));
    };
    let mut runs = runs.iter().peekable();
    let mut generation = UNKNOWN_WRITER;
    let mut frames = Vec::with_capacity(records.len());
    for (index, record) in (first.get()..).map(Index::new).zip(records) {
        // A Raft store's writer runs start at indexes, under the record
        // log's name.
        while let Some(run) = runs.next_if(|run| run.start_offset <= index.get()) {
            generation = run.generation;
        }
        let frame = frame_ref(record, generation, index, offset, switched)?;
        offset = offset_after(offset, frame.count(), frame.switched)
            .ok_or_else(|| io::Error::other("frame offsets run past the largest offset"))?;
        switched = frame.switched;
        frames.push(frame);
    }
    Ok(frames)
}

/// What one pass of an append wrote, before its records go into the step.
struct Written {
    /// The seal a ceiling made the rest wait for, and the rest.
    rest: Option<(u64, Vec<crate::segment::frame::Frame>)>,
    holds_trim: bool,
    rolled: bool,
}

impl Written {
    fn step(self, log: &FrameLog, records: Vec<AppendRecord>) -> AppendStep {
        match self.rest {
            None => AppendStep::Done(
                FramePending {
                    target: log.next_index(),
                    holds_trim: self.holds_trim,
                },
                records,
                self.rolled,
            ),
            Some((seal, rest)) => AppendStep::Waiting {
                seal,
                rest,
                records,
                holds_trim: self.holds_trim,
            },
        }
    }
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
                    inner.park(SealStep::SpareSyncFailed);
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
        inner.park(SealStep::SpareMade);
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

/// Reserve the blocks appends left due, on the blocking pool, so an append
/// writes into reserved blocks without ever waiting on an fallocate. One
/// that has not run yet only means a write allocates as it goes. A close
/// waits for one in flight through `spare_build`, and none runs after.
fn apply_extensions(inner: &Arc<Inner>) {
    if !inner.extension_due.swap(false, Ordering::AcqRel) {
        return;
    }
    let due = std::mem::take(&mut *inner.extensions.lock());
    if due.is_empty() {
        return;
    }
    let inner = Arc::downgrade(inner);
    drop(felix_common::blocking::spawn(move || {
        let Some(inner) = inner.upgrade() else {
            return;
        };
        let _build = inner.spare_build.lock();
        if inner.check_usable().is_err() {
            return;
        }
        for extension in due {
            if let Err(err) = extension.apply() {
                metrics::counter!(metrics_names::SEGMENT_RESERVE_FAILED_TOTAL).increment(1);
                tracing::warn!(log = %inner.label, %err, "could not reserve ahead of a frame segment's writes");
            }
            #[cfg(test)]
            inner.extensions_applied.fetch_add(1, Ordering::Relaxed);
        }
    }));
}

/// Whether `error` is the frame log refusing an append before writing it.
fn is_refusal(error: &StorageError) -> bool {
    match error {
        StorageError::Unsupported(_) => true,
        StorageError::Io(err) => err.kind() == io::ErrorKind::InvalidData,
        _ => false,
    }
}

fn refusal(error: StorageError, records: Option<Vec<AppendRecord>>) -> Refused {
    Refused { error, records }
}

/// The re-form epochs in `dir`'s `raft-epoch`, by index: the frame log
/// finds their offsets where their bases end.
fn epochs(dir: &Path) -> Result<Vec<EpochGap>> {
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
            if inner.durable.borrow().stopped {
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

/// Save `next`, one past the committed index, and its generation as
/// `dir`'s commit id, whether or not a store has the directory open.
pub(crate) fn store_committed(dir: &Path, next: Index, generation: u64) -> Result<()> {
    let body = [next.get().to_be_bytes(), generation.to_be_bytes()].concat();
    let crc = crate::segment::format::crc32(&[&body]);
    crate::state_file::store(dir, COMMITTED_FILE, &[&body, &crc.to_be_bytes()])
        .map_err(StorageError::Io)
}

/// The commit id `dir` saved, as written, read without opening the log:
/// zeros when it saved none. A file that does not decode is an error.
pub(crate) fn saved_committed(dir: &Path) -> Result<(Index, u64)> {
    let Some(bytes) = crate::state_file::load(dir, COMMITTED_FILE)? else {
        return Ok((Index::ZERO, 0));
    };
    let damaged = || {
        StorageError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} in {} does not decode", COMMITTED_FILE, dir.display()),
        ))
    };
    let (body, crc) = bytes.split_at_checked(16).ok_or_else(damaged)?;
    if crc.len() != 4 || crate::segment::format::crc32(&[body]).to_be_bytes() != crc {
        return Err(damaged());
    }
    let next = u64::from_be_bytes(body[..8].try_into().expect("eight bytes"));
    let generation = u64::from_be_bytes(body[8..].try_into().expect("eight bytes"));
    Ok((Index::new(next), generation))
}

/// The producer table and the head of `log`, read from every record it
/// holds in one pass.
fn tables_of(dir: &Path, log: &FrameLog) -> Result<(FrameProducers, FrameHead)> {
    let mut trims = Vec::new();
    let mut from = log.oldest_index();
    let producers = FrameProducers::rebuild(dir, log.oldest_offset(), log.next_offset(), || {
        let frames = held_frames(log, from)?;
        if let Some(last) = frames.last() {
            from = last.index.next();
        }
        for frame in frames
            .iter()
            .filter(|frame| matches!(frame.kind, FrameKind::Trim { .. }))
        {
            let index = frame.index;
            let record = record_from_frame(frame.clone()).map_err(StorageError::Io)?;
            trims.push((index, record));
        }
        records_of(frames)
    })?;
    Ok((producers, FrameHead::rebuild(dir, &trims)?))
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
    FrameProducers::rebuild(dir, log.oldest_offset(), log.next_offset(), || {
        let frames = held_frames(log, from)?;
        if let Some(last) = frames.last() {
            from = last.index.next();
        }
        records_of(frames)
    })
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
fn held_frames(log: &FrameLog, from: Index) -> Result<Vec<crate::segment::frame::Frame>> {
    const STEP: u64 = 64;
    log.read_held(from, from.forward(STEP))
}

/// The saved commit id, checked against `log`: lowered to the log's end when
/// a crash took entries it named, dropped when its entry is of another
/// generation. A file that does not decode fails the open.
///
/// One at or below the purged id is kept as saved. Only committed entries
/// are purged, so it is true, and a re-form start saves it there for the
/// vouch rule (#2640): held as 0 in memory, the next save could write a
/// lower commit over it.
fn load_committed(dir: &Path, log: &FrameLog) -> Result<(Index, u64)> {
    let (next, generation) = saved_committed(dir)?;
    if let Some(index) = next.prev()
        && purged::load(dir)?.is_some_and(|purged| index <= purged.index)
    {
        return Ok((next, generation));
    }
    let Some(last) = log.last_held() else {
        return Ok((Index::ZERO, 0));
    };
    let (next, generation) = if next > last.index.next() {
        (last.index.next(), last.generation)
    } else {
        (next, generation)
    };
    let Some(index) = next.prev() else {
        return Ok((Index::ZERO, 0));
    };
    let held = if index < log.oldest_index() {
        None
    } else {
        log.read_held(index, index.next())?
            .first()
            .map(|frame| frame.generation)
    };
    Ok(match held {
        Some(held) if held == generation => (next, generation),
        _ => (Index::ZERO, 0),
    })
}

#[cfg(test)]
pub(crate) mod tests;
