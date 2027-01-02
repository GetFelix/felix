//! A log of records read as an openraft log: one record is one entry, the
//! record's offset is the entry's index, and the generation in the record's
//! header gives its term.
//!
//! [`RaftLog`] implements openraft's `RaftLogStorage` (append, truncate,
//! purge and the vote) and [`LogReader`] its `RaftLogReader`.
//! [`SnapshotStore`] keeps a group's snapshot for the state machine that
//! runs beside the log. The design is in `docs/replication-engine.md`,
//! "Raft log on the segment store". [`memory::MemLog`] is the same contract
//! kept in memory, for groups whose data does not outlive the process.
//!
//! These rules hold everywhere in this module:
//!
//! - **A record's generation is its entry's term plus one.** openraft writes
//!   its first entry at term 0, and generation 0 in a record header means
//!   "writer unknown" ([`UNKNOWN_WRITER`]). Shifting by one keeps the two
//!   apart, so a record whose writer is unknown is an error and never a
//!   term-0 entry.
//! - **Blank and membership entries are records readers skip.** A blank
//!   entry is a [`RecordMark::GenerationStart`] record and a membership entry
//!   a [`RecordMark::Membership`] record. Each takes an offset, because the
//!   offset is the Raft index, but no client read returns it and a delivered
//!   batch's `skipped_before` counts it, so a consumer still reads any other
//!   jump in offsets as a drop.
//! - **A record that cannot be an entry stops the read.** A record with no
//!   generation, one below the log's first index, or a missing offset is an
//!   error, never a guess.
//! - **The log starts after the purged id.** The id is on disk before a
//!   purge deletes anything, and segments go whole, so records at or below
//!   it can remain. They are never read as entries. Under
//!   [`RaftLog::purge_hides_past`] an id past the stored snapshot is kept
//!   in memory only and read the same way.
//!
//! openraft types stay inside this module and the engine that drives it.

pub(crate) mod adopted;
mod codec;
pub mod entry_frame;
mod flush_queue;
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "used once Raft groups open on frame logs")
)]
pub(crate) mod frame_copy;
pub mod frame_log;
pub(crate) mod frame_store;
#[cfg(feature = "fuzzing")]
pub(crate) mod fuzzing;
pub(crate) mod held;
mod hide;
pub mod memory;
pub(crate) mod purged;
mod reader;
mod removal;
pub(crate) mod reserved;
pub(crate) mod snapshot;
mod synced;
pub(crate) use crate::state_file;
mod slow;
mod store;
mod tail_cache;
#[cfg(test)]
pub(crate) mod tests;
pub mod transfer;
mod writer;
mod written;

pub use crate::disk_log::CarriedFloor;
pub use codec::EntryCodec;
pub(crate) use codec::{LogEntry, record_from_entry};
pub use frame_store::{FramePending, FrameStore, FrameStoreConfig};
/// The leader id in a log id: for this log, the term. Named in the bounds
/// of everything generic over [`LogTypes`].
pub use openraft::type_config::alias::CommittedLeaderIdOf;
pub use reader::LogReader;
#[cfg(any(test, feature = "fault-injection"))]
#[doc(hidden)]
pub use slow::SlowCall;
pub use snapshot::{
    CarriedEnd, SNAPSHOT_END_PREFIX, SnapshotData, SnapshotEnd, SnapshotId, SnapshotStore,
    StagedSnapshot, StoredReader, StoredSnapshot,
};
pub use tail_cache::TailBudget;
pub use written::{WrittenAt, WrittenPoint, WrittenToken};

use std::io;
use std::ops::Deref;
use std::sync::Arc;

use openraft::RaftTypeConfig;
use openraft::entry::{Entry, EntryPayload};
use openraft::storage::LogState;
use openraft::type_config::alias::LogIdOf;

use self::flush_queue::FlushQueue;
use self::frame_log::EpochGap;
use self::hide::{Bounds, Covering, PastSnapshot};
pub(crate) use self::store::RaftStore;
use self::store::Setup;
use self::tail_cache::Tail;
use crate::DiskLog;
use crate::disk_log::WriterAt;
use crate::log::Index;
use crate::log::{FsyncMode, Offset};
#[cfg(doc)]
use crate::log::{LogConfig, RecordMark, UNKNOWN_WRITER};
use crate::raft_copy::{CopyMarks, LogMarkMode};
use crate::waiters::{Queue, Waiters};

/// The openraft type configs this log stores: a log id is a term and an
/// index, and an entry is openraft's own [`Entry`].
///
/// `leader_id_std::LeaderId` gives the first. The adapter has no place to
/// keep the node id that `leader_id_adv` puts in a log id, so a config using
/// it does not satisfy this trait.
pub trait LogTypes:
    RaftTypeConfig<
        Term = u64,
        Entry = Entry<
            CommittedLeaderIdOf<Self>,
            EntryPayload<<Self as RaftTypeConfig>::D, <Self as RaftTypeConfig>::Membership>,
        >,
        Payload = EntryPayload<<Self as RaftTypeConfig>::D, <Self as RaftTypeConfig>::Membership>,
    >
where
    CommittedLeaderIdOf<Self>: From<u64> + Deref<Target = u64>,
{
}

impl<C> LogTypes for C
where
    C: RaftTypeConfig<
            Term = u64,
            Entry = Entry<
                CommittedLeaderIdOf<C>,
                EntryPayload<<C as RaftTypeConfig>::D, <C as RaftTypeConfig>::Membership>,
            >,
            Payload = EntryPayload<<C as RaftTypeConfig>::D, <C as RaftTypeConfig>::Membership>,
        >,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
{
}

/// A log of records as an openraft log, kept in a [`DiskLog`] unless `S`
/// names another store. Cheap to clone; every clone and every [`LogReader`]
/// reads the same log.
pub struct RaftLog<C, K, S: RaftStore = DiskLog> {
    shared: Arc<Shared<K, S>>,
    types: std::marker::PhantomData<fn() -> C>,
}

/// One entry of a log: its index and the term that wrote it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LogPoint {
    pub term: u64,
    pub index: Index,
}

/// How far a Raft log has got since it was opened, by the last entry of
/// each kind. `None` until this adapter's first append.
///
/// `written` moves as soon as an append has handed its entries to the log,
/// before the fsync, so a power cut can take what it names. `flushed` moves
/// once they are on disk, and is the only one Raft is told about. A
/// truncation moves both back.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LogPositions {
    pub written: Option<LogPoint>,
    pub flushed: Option<LogPoint>,
}

impl LogPositions {
    /// Drop what a truncation to `kept` cut.
    fn cut_to(&mut self, kept: Option<LogPoint>) {
        for point in [&mut self.written, &mut self.flushed] {
            if point.is_some_and(|at| kept.is_none_or(|kept| at.index > kept.index)) {
                *point = kept;
            }
        }
    }
}

/// The positions' watch, and a queue for each position beside it so a
/// write waiting on one is woken only once it gets there.
#[derive(Default)]
struct Positions {
    sent: tokio::sync::watch::Sender<LogPositions>,
    written: Queue<(u64, Index)>,
    flushed: Queue<(u64, Index)>,
}

impl Positions {
    fn send_modify(&self, modify: impl FnOnce(&mut LogPositions)) {
        self.sent.send_modify(modify);
        // Read back rather than taken from `modify`: a flush callback on
        // another thread may have sent since.
        let now = *self.sent.borrow();
        let key = |at: Option<LogPoint>| at.map(|at| (at.term, at.index));
        self.written.advance(key(now.written));
        self.flushed.advance(key(now.flushed));
    }
}

struct Shared<K, S: RaftStore = DiskLog> {
    log: S,
    setup: Setup,
    codec: K,
    positions: Positions,
    /// The last purged entry.
    bounds: parking_lot::Mutex<Bounds>,
    /// Set by [`RaftLog::purge_within`] or [`RaftLog::purge_hides_past`]:
    /// the snapshot that bounds a purge, and what a purge past it does.
    covering: std::sync::OnceLock<Covering>,
    /// Appends whose callback has not fired. A truncation waits for it to
    /// empty.
    flushes: FlushQueue<S>,
    /// Purged segments still to unlink, behind the purges that asked.
    removals: removal::Removals,
    /// Times each of openraft's calls once [`RaftLog::warn_slow_calls`] set
    /// a threshold.
    slow: slow::SlowCalls,
    /// Written-commit appends that wait for nothing but a sync to raise
    /// `flushed`.
    synced: synced::Synced,
    /// The newest entries, so replication reads them without the segments.
    tail: Arc<Tail>,
    /// Holds the next paged read after its first page: the read signals the
    /// sender, then waits for the receiver.
    #[cfg(test)]
    pause_after_page: parking_lot::Mutex<Option<tests::PagePause>>,
    /// Reads of the segments, as against the tail cache.
    #[cfg(test)]
    segment_reads: std::sync::atomic::AtomicU64,
    /// The root's marks for this copy, once [`RaftLog::mark_with`] set them.
    marking: std::sync::OnceLock<Marking>,
    /// The log does not wait for its fsync before an append's callback: Raft
    /// counts an entry once it is written. Only on a root that rotates on a
    /// crash ([`run_state::rotates_on_crash`](crate::run_state::rotates_on_crash)).
    written_commit: bool,
    /// The copy's reservation (`raft-reserved`): no callback fires for an
    /// entry above it.
    reserved: tokio::sync::Mutex<Option<reserved::Reservation>>,
    /// Told when each vote save begins and ends, once
    /// [`RaftLog::time_vote_saves`] set it.
    vote_timer: std::sync::OnceLock<Arc<dyn VoteTimer>>,
    /// Set by [`RaftLog::stop_retrying`]: a write the disk refuses fails at
    /// once instead of waiting for the disk.
    stopping: tokio::sync::watch::Sender<bool>,
    /// Cold-frame corruption seen during replication reads when tolerated so a
    /// damaged sealed segment fails only the replica reading it instead of
    /// stopping the leader's core (#4019).
    replication_damage: ReplicationDamageState,
}

/// A damaged cold frame discovered while a leader was reading its log to
/// replicate to a follower or learner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicationDamage {
    /// First index of the replication read that hit the damaged frame.
    pub index: Index,
    /// Storage corruption detail.
    pub error: String,
}

/// Cold-frame corruption recorded during replication reads.
struct ReplicationDamageState {
    tolerate: std::sync::atomic::AtomicBool,
    by_start: parking_lot::Mutex<std::collections::BTreeMap<Index, String>>,
    latest: tokio::sync::watch::Sender<Option<ReplicationDamage>>,
}

impl Default for ReplicationDamageState {
    fn default() -> Self {
        Self {
            tolerate: std::sync::atomic::AtomicBool::new(false),
            by_start: parking_lot::Mutex::default(),
            latest: tokio::sync::watch::Sender::new(None),
        }
    }
}

impl ReplicationDamageState {
    fn tolerated(&self) -> bool {
        self.tolerate.load(std::sync::atomic::Ordering::Acquire)
    }

    fn enable(&self) {
        self.tolerate
            .store(true, std::sync::atomic::Ordering::Release);
    }

    fn record(&self, index: Index, error: String) {
        self.by_start.lock().insert(index, error.clone());
        let damage = ReplicationDamage { index, error };
        self.latest.send_if_modified(|current| {
            if current.as_ref() == Some(&damage) {
                false
            } else {
                *current = Some(damage);
                true
            }
        });
    }

    fn at(&self, index: Index, first_index: Index) -> Option<ReplicationDamage> {
        if index < first_index {
            return None;
        }
        self.by_start
            .lock()
            .get(&index)
            .cloned()
            .map(|error| ReplicationDamage { index, error })
    }

    fn active(&self, first_index: Index) -> Option<ReplicationDamage> {
        let mut by_start = self.by_start.lock();
        by_start.retain(|index, _| *index >= first_index);
        by_start
            .iter()
            .next()
            .map(|(&index, error)| ReplicationDamage {
                index,
                error: error.clone(),
            })
    }

    fn watch(&self) -> tokio::sync::watch::Receiver<Option<ReplicationDamage>> {
        self.latest.subscribe()
    }
}

/// Told when each vote save begins and how long it took, its wait for the
/// disk included.
pub trait VoteTimer: Send + Sync {
    /// A vote save begins. What this returns is handed back to
    /// [`Self::ended`].
    fn began(&self) -> u64;
    /// The save `began` returned `ticket` for is over: it took `took`, or
    /// it failed (`None`).
    fn ended(&self, ticket: u64, took: Option<std::time::Duration>);
}

/// How this log keeps its marks at the data root.
struct Marking {
    marks: CopyMarks,
    /// The log mark is written with every flush, not in batches.
    exact: bool,
}

impl<K, S: RaftStore> Shared<K, S> {
    /// Put the data root's head-trim marker on disk before this log stores
    /// a trim entry, on every member alike, so that a copy holding one
    /// refuses a fleet that has not finalized `head_trim`
    /// ([`crate::run_state::head_trimmed`]). A log without marks has no
    /// root to mark.
    async fn mark_head_trimmed(&self) -> io::Result<()> {
        let Some(marking) = self.marking.get() else {
            return Ok(());
        };
        marking.marks.mark_log().mark_head_trimmed().await
    }

    /// The same for a record with a key or headers block, so a copy holding
    /// one refuses a fleet that has not finalized `record_headers`
    /// ([`crate::run_state::has_record_headers`]).
    async fn mark_headers_stored(&self) -> io::Result<()> {
        let Some(marking) = self.marking.get() else {
            return Ok(());
        };
        marking.marks.mark_log().mark_record_headers().await
    }

    /// The same before a sealing log's first write, so the root says it
    /// may hold sealed segments ([`crate::run_state::has_encrypted_storage`])
    /// before any is on disk.
    async fn mark_encrypted_storage(&self) -> io::Result<()> {
        let Some(marking) = self.marking.get() else {
            return Ok(());
        };
        marking.marks.mark_log().mark_encrypted_storage().await
    }
}

impl<C, K, S: RaftStore> RaftLog<C, K, S> {
    /// Whether [`Self::mark_ahead`] has a marker to write for entries that
    /// hold `trim` and `headers`. Cheap enough to ask before every append.
    pub fn marks_due(&self, trim: bool, headers: bool) -> bool {
        let shared = &self.shared;
        let Some(marking) = shared.marking.get() else {
            return false;
        };
        let root = marking.marks.mark_log();
        (trim && !root.is_head_trimmed_marked())
            || (headers && !root.is_record_headers_marked())
            || (shared.log.seals() && !root.is_encrypted_storage_marked())
    }

    /// Write the data root's markers an append is about to need, so the
    /// append finds them there and openraft's core does not wait on their
    /// sync. `trim` and `headers` say what the entries hold. Call before
    /// handing them to openraft.
    ///
    /// A failure is only logged: the append writes a missing marker itself
    /// before it stores anything, and fails if it cannot.
    pub async fn mark_ahead(&self, trim: bool, headers: bool) {
        let shared = &self.shared;
        let marked = async {
            if trim {
                shared.mark_head_trimmed().await?;
            }
            if headers {
                shared.mark_headers_stored().await?;
            }
            if shared.log.seals() {
                shared.mark_encrypted_storage().await?;
            }
            io::Result::Ok(())
        };
        if let Err(err) = marked.await {
            tracing::warn!(
                shard = %shared.label(),
                error = %err,
                "could not write a root marker ahead of its append"
            );
        }
    }
}

impl<C, K, S: RaftStore> Clone for RaftLog<C, K, S> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
            types: std::marker::PhantomData,
        }
    }
}

impl<C, K> RaftLog<C, K>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    /// Use `log` as a Raft log, with `codec` turning records into entries.
    ///
    /// Refused unless the log was opened with [`LogConfig::raft_log`]: any
    /// other log starts on a format with no generations and may delete
    /// entries by retention.
    ///
    /// Under [`FsyncMode::OnCommit`] an append's callback fires after its
    /// fsync. Under `Periodic` or `None` it fires once the entries are
    /// written and the copy's reservation covers them, so Raft counts an
    /// entry a power cut can still take. That is refused unless the log is
    /// under a root whose run rotates its storage id after a machine crash
    /// ([`run_state::rotates_on_crash`](crate::run_state::rotates_on_crash)),
    /// so a copy that loses a counted entry no longer votes. See
    /// `docs/per-shard-raft.md`, "Proposal: commit on a written majority".
    ///
    /// In every mode no callback fires for an entry above the copy's
    /// `raft-reserved`, which an append raises (synced) before its write and
    /// an open raises over the entries already on disk. Refused when that
    /// file does not decode or the raise fails: nothing can rebuild it.
    pub fn new(log: DiskLog, codec: K) -> io::Result<Self> {
        Self::with_tail_budget(log, codec, TailBudget::process())
    }

    /// As [`Self::new`], with this log's tail cache counted against `budget`
    /// instead of the process's. Every log of one broker shares one.
    pub fn with_tail_budget(log: DiskLog, codec: K, budget: Arc<TailBudget>) -> io::Result<Self> {
        let setup = Setup::of_disk_log(&log)?;
        Self::over(log, setup, codec, budget)
    }

    /// The log underneath.
    pub fn disk_log(&self) -> &DiskLog {
        &self.shared.log
    }
}

impl<C, K> RaftLog<C, K, FrameStore>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    /// Use `store`, a log of batch frames, as a Raft log, with the rules
    /// [`RaftLog::new`] states for a [`DiskLog`]. No group opens on one yet.
    pub fn on_frames(store: FrameStore, codec: K, budget: Arc<TailBudget>) -> io::Result<Self> {
        let setup = Setup::of_frames(&store);
        Self::over(store, setup, codec, budget)
    }

    /// The frame log underneath.
    pub fn frame_store(&self) -> &FrameStore {
        &self.shared.log
    }
}

impl<C, K, S: RaftStore> RaftLog<C, K, S>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    K: EntryCodec<C>,
{
    /// [`RaftLog::with_tail_budget`] over any store.
    fn over(log: S, setup: Setup, codec: K, budget: Arc<TailBudget>) -> io::Result<Self> {
        let dir = setup.dir.as_path();
        let written_commit = setup.fsync_mode != FsyncMode::OnCommit;
        if written_commit && !crate::run_state::rotates_on_crash(dir) {
            return Err(invalid(format!(
                "{} is a Raft log under {:?} on a root whose run does not rotate on a crash; it must fsync on commit",
                setup.label, setup.fsync_mode
            )));
        }
        let purged = purged::load(dir)?;
        // The purged id the install wrote ends an adopted base's hiding;
        // a crash before the mark went leaves it behind.
        let adopted = adopted::held(dir)?;
        if adopted && purged.is_some() {
            adopted::remove(dir)?;
        }
        let shown_from = (adopted && purged.is_none()).then(|| log.tail_index_now());
        let mut reserved = reserved::load_reservation(dir)?;
        // Raft counts every entry it finds at start as flushed, so the
        // reservation covers them before the log is handed over, in every
        // fsync mode. A copy written by a build that reserved only under
        // written commit can hold entries above it.
        let tail = log.tail_index_now();
        if let Some(last) = tail.prev() {
            // The offset after the last entry: a batch entry takes many,
            // and the reservation has to cover every one of them. A log
            // whose entries were all purged holds none above the reservation
            // that covered them when they were written.
            let end = match log.next_offset_after(last) {
                Ok(end) => end,
                Err(crate::StorageError::Trimmed { .. }) => last.get().saturating_add(1),
                Err(err) => return Err(io::Error::other(err)),
            };
            let held = reserved::Reservation {
                index: last,
                next_offset: end,
            };
            if !reserved.is_some_and(|reserved| reserved.covers(held)) {
                let next = raised(reserved, held);
                // A blocking synced write, like the loads above: this
                // constructor is not async and runs once per open, before
                // the log takes any traffic.
                reserved::store(dir, next)?;
                reserved = Some(next);
            }
        }
        let tail_cache = Tail::new(budget);
        Ok(Self {
            shared: Arc::new_cyclic(|shared: &std::sync::Weak<Shared<K, S>>| {
                // Weak: the log holds the hook, and the hook must not keep
                // this adapter alive.
                let shared = shared.clone();
                let told = written_commit
                    && log.on_durable(move || {
                        if let Some(shared) = shared.upgrade() {
                            shared.on_synced();
                        }
                    });
                log.attach_tail(Arc::clone(&tail_cache));
                Shared {
                    log,
                    setup,
                    codec,
                    positions: Positions::default(),
                    bounds: parking_lot::Mutex::new(Bounds {
                        on_disk: purged,
                        hidden: None,
                        shown_from,
                    }),
                    covering: std::sync::OnceLock::new(),
                    flushes: FlushQueue::default(),
                    removals: removal::Removals::default(),
                    slow: slow::SlowCalls::default(),
                    synced: synced::Synced::new(told),
                    tail: tail_cache,
                    #[cfg(test)]
                    pause_after_page: parking_lot::Mutex::new(None),
                    #[cfg(test)]
                    segment_reads: std::sync::atomic::AtomicU64::new(0),
                    marking: std::sync::OnceLock::new(),
                    written_commit,
                    reserved: tokio::sync::Mutex::new(reserved),
                    vote_timer: std::sync::OnceLock::new(),
                    stopping: tokio::sync::watch::Sender::new(false),
                    replication_damage: ReplicationDamageState::default(),
                }
            }),
            types: std::marker::PhantomData,
        })
    }

    /// Record cold-frame `StorageError::Corruption` encountered during
    /// replication reads (`limited_get_log_entries`) instead of returning a
    /// fatal storage error that stops openraft's core (#4019).
    pub fn tolerate_replication_corruption(&self) {
        self.shared.replication_damage.enable();
    }

    /// Cold-frame corruption recorded at replication start `index`, if that
    /// index is still held in the log (at or above `first_index`).
    pub fn replication_damage_at(&self, index: Index) -> Option<ReplicationDamage> {
        self.shared
            .replication_damage
            .at(index, self.shared.first_index())
    }

    /// Earliest active cold-frame corruption recorded during replication that
    /// is still at or above `first_index`.
    pub fn replication_damage(&self) -> Option<ReplicationDamage> {
        self.shared
            .replication_damage
            .active(self.shared.first_index())
    }

    /// Watch for cold-frame corruption encountered during replication reads.
    pub fn watch_replication_damage(
        &self,
    ) -> tokio::sync::watch::Receiver<Option<ReplicationDamage>> {
        self.shared.replication_damage.watch()
    }

    /// Keep this copy's marks at the data root from here on: the vote mark
    /// is synced before [`RaftLogStorage::save_vote`] returns, and the log
    /// mark follows the flushed log as `mode` says. Set once, before the
    /// log is handed to Raft.
    ///
    /// [`RaftLogStorage::save_vote`]: openraft::storage::RaftLogStorage::save_vote
    pub fn mark_with(&self, marks: CopyMarks, mode: LogMarkMode) -> io::Result<()> {
        let exact = match mode {
            LogMarkMode::Exact => true,
            LogMarkMode::Batched(_) => false,
        };
        let batch = marks.clone();
        self.shared
            .marking
            .set(Marking { marks, exact })
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("{}: the log already keeps marks", self.shared.label()),
                )
            })?;
        if let LogMarkMode::Batched(interval) = mode {
            batch.batch_from(self.positions(), interval);
        }
        Ok(())
    }

    /// Mark the log as it was recovered: sync it, then raise the log mark
    /// to its last entry. Until the first append the batch has no flushed
    /// position to mark, so without this a reopened copy's mark could trail
    /// what it holds for as long as it takes no append. Call it after
    /// [`Self::mark_with`] and before the log is handed to Raft.
    pub async fn mark_recovered(&self) -> io::Result<()> {
        let Some(marking) = self.shared.marking.get() else {
            return Ok(());
        };
        let log = &self.shared.log;
        log.sync().await.map_err(writer::io_error)?;
        let last = last_point(log, self.shared.dir()).await?;
        if last.is_some() {
            marking.marks.raise_log(last).await?;
        }
        Ok(())
    }

    /// Whether an append's callback fires at the write, before its fsync,
    /// so Raft counts this copy's written entries toward the commit.
    pub fn written_commit(&self) -> bool {
        self.shared.written_commit
    }

    /// Tell `timer` about every vote save. The first call sets it; a later
    /// one is ignored.
    pub fn time_vote_saves(&self, timer: Arc<dyn VoteTimer>) {
        let _ = self.shared.vote_timer.set(timer);
    }

    /// The log's written and flushed positions, as they change.
    pub fn positions(&self) -> tokio::sync::watch::Receiver<LogPositions> {
        self.shared.positions.sent.subscribe()
    }

    /// Waiters on [`LogPositions::written`], keyed by `(term, index)`, woken
    /// only once the position reaches their key.
    pub fn written_waiters(&self) -> Waiters<(u64, Index)> {
        self.shared.positions.written.waiters()
    }

    /// Waiters on [`LogPositions::flushed`], as [`Self::written_waiters`].
    pub fn flushed_waiters(&self) -> Waiters<(u64, Index)> {
        self.shared.positions.flushed.waiters()
    }

    /// The first index the log holds or will hold, read live: one past a
    /// purge that is hidden or on disk, else where the oldest segment starts.
    pub fn first_index_reader(&self) -> Arc<dyn Fn() -> Index + Send + Sync>
    where
        K: Send + Sync + 'static,
    {
        let shared = Arc::clone(&self.shared);
        Arc::new(move || shared.first_index())
    }

    /// Stop holding writes the disk refused: one waiting for the disk now
    /// fails with the disk's error, and so does any later one. Call before
    /// stopping the member, whose stop otherwise waits out the retry.
    pub fn stop_retrying(&self) {
        self.shared.stopping.send_replace(true);
    }

    /// Wait until every append's callback has fired, syncing the log first
    /// when it commits on a written majority, and until every purge's
    /// segment removal has finished. Call once the member has stopped and
    /// before closing the log: a flush still queued at the close would
    /// otherwise end with [`crate::StorageError::Closed`] instead of its real
    /// result, and a removal would be left for the next purge.
    pub async fn drain_flushes(&self) -> io::Result<()> {
        self.shared.drain_flushes().await?;
        self.shared.removals.settled().await;
        Ok(())
    }

    /// Warn, at most every ten seconds, and count in
    /// `felix_storage_raft_log_slow_calls_total`, each call openraft makes
    /// into this log that takes longer than `threshold`. The first call sets
    /// it; a later one is ignored.
    pub fn warn_slow_calls(&self, threshold: std::time::Duration) {
        self.shared.slow.set(threshold);
    }

    /// The calls openraft made that took 20 ms or more, once
    /// [`Self::warn_slow_calls`] was called. Not an API.
    #[cfg(any(test, feature = "fault-injection"))]
    #[doc(hidden)]
    pub fn slow_calls(&self) -> Vec<SlowCall> {
        self.shared.slow.kept()
    }

    /// A reader of this log. It sees entries appended after it was made.
    pub fn reader(&self) -> LogReader<C, K, S> {
        LogReader::new(Arc::clone(&self.shared))
    }

    /// Refuse any purge past the snapshot `snapshots` holds.
    ///
    /// For a group whose state machine cannot rebuild what the log has
    /// dropped: one kept in memory, or a shard, whose state machine is the
    /// log. openraft purges only up to a snapshot it built or installed, so
    /// this refuses nothing it asks for; it is there for the case where the
    /// snapshot did not reach disk. Fails if the log is already purged past
    /// the snapshot, or a snapshot was already named.
    pub fn purge_within(&self, snapshots: &SnapshotStore) -> io::Result<()> {
        self.bound_purges(snapshots, PastSnapshot::Refuse)
    }

    fn bound_purges(&self, snapshots: &SnapshotStore, past: PastSnapshot) -> io::Result<()> {
        let purged = self.shared.bounds.lock().on_disk;
        let covered = snapshots.covers().map(|last| last.index);
        if let Some(purged) = purged
            && covered.is_none_or(|covered| covered < purged.index)
        {
            return Err(invalid(format!(
                "{}: purged through index {}, past its snapshot, which covers {covered:?}",
                self.shared.label(),
                purged.index
            )));
        }
        let covering = Covering {
            snapshots: snapshots.clone(),
            past,
        };
        self.shared.covering.set(covering).map_err(|_| {
            io::Error::new(
                io::ErrorKind::AlreadyExists,
                format!(
                    "{}: a snapshot already bounds its purges",
                    self.shared.label()
                ),
            )
        })
    }

    /// The purged id and the last entry's id, as openraft's `get_log_state`
    /// wants them. The applied state is not consulted. A log with no entry
    /// above the purged id ends at the purged id.
    pub async fn log_state(&self) -> io::Result<LogState<C>> {
        let log = &self.shared.log;
        let purged = self.shared.purged_id::<C>()?;
        let first = self.shared.first_index();
        let last_log_id = match log.last_writer().await.map_err(io::Error::other)? {
            Some((last, writer)) if last >= first => {
                Some(log_id::<C>(term_at(writer, last)?, last))
            }
            _ => purged.clone(),
        };
        Ok(LogState {
            last_purged_log_id: purged,
            last_log_id,
        })
    }
}

/// Write `dir`'s purged id: the log starts after `index`, whose entry is
/// of generation `generation` and ends at offset `end`; `switched` when the
/// entry after it comes after the offset-rule marker. For a directory no
/// log has open.
pub(crate) fn store_purged(
    dir: &std::path::Path,
    index: Index,
    generation: u64,
    end: Offset,
    switched: bool,
) -> io::Result<()> {
    purged::store(
        dir,
        &purged::Purged::ending_at(index, generation, end, switched),
    )
}

/// The index the log in `dir` restarts at after its purged id, if one is
/// saved.
pub(crate) fn first_after_purged(dir: &std::path::Path) -> io::Result<Option<Index>> {
    Ok(purged::load(dir)?.map(|purged| purged.index.next()))
}

/// The purged index saved in `dir` and the offset after its entry. For a
/// directory no log has open.
pub(crate) fn purged_end(dir: &std::path::Path) -> io::Result<Option<(Index, Offset)>> {
    Ok(purged::load(dir)?.map(|purged| (purged.index, purged.end())))
}

/// The purged id saved in `dir`, as a log id. For a directory no log has
/// open.
pub(crate) fn purged_point(dir: &std::path::Path) -> io::Result<Option<LogPoint>> {
    purged::load(dir)?
        .map(|purged| {
            Ok(LogPoint {
                term: term_of(purged.generation, purged.index)?,
                index: purged.index,
            })
        })
        .transpose()
}

/// The entries a member opening `dir` would look for and not find, as the
/// first of them and the first held after it. `held` is where the segments
/// start and end, `purged` and `snapshot` the indexes the saved purged id and
/// the stored snapshot name, and `gaps` the re-form epochs' starts. The frame log opens over such a hole, since
/// nothing in it says where it once began; openraft does not.
///
/// A purge follows the snapshot that covers it, so in a sound copy the
/// snapshot reaches the purged id and the segments start at or below the
/// entry after it. A copy whose files were read before and after a purge
/// holds an older id.
pub(crate) fn missing_entries(
    dir: &std::path::Path,
    held: (Index, Index),
    purged: Option<Index>,
    snapshot: Option<Index>,
    gaps: &[EpochGap],
) -> io::Result<Option<(Index, Index)>> {
    let after = |index: Option<Index>| index.map_or(Index::ZERO, Index::next);
    if after(purged) > after(snapshot) {
        return Ok(Some((after(snapshot), after(purged))));
    }
    let (first, tail) = held;
    // The member purges such a log through its snapshot at open. An adopted
    // base is hidden until an install purges over it.
    if tail <= after(snapshot) || (purged.is_none() && adopted::held(dir)?) {
        return Ok(None);
    }
    let starts = gaps.iter().map(|gap| gap.first).filter(|&at| at < tail);
    Ok(starts
        .chain([first])
        .filter(|&at| at > after(purged))
        .max()
        .map(|at| (after(purged), at)))
}

/// The last entry `log` holds as a Raft log, or the purged id when it holds
/// none above it. What a member opening the directory would report as its
/// last log id: none for an adopted base no install has purged over.
pub(crate) async fn last_point(
    log: &impl RaftStore,
    dir: &std::path::Path,
) -> io::Result<Option<LogPoint>> {
    let purged = purged::load(dir)?;
    // The base is hidden from openraft, so no mark may claim it: a discard
    // that drops it would read as a log below its mark.
    if purged.is_none() && adopted::held(dir)? {
        return Ok(None);
    }
    let first = match purged {
        Some(purged) => log.base_index().max(purged.index.next()),
        None => log.base_index(),
    };
    match log.last_writer().await.map_err(io::Error::other)? {
        Some((last, writer)) if last >= first => Ok(Some(LogPoint {
            term: term_at(writer, last)?,
            index: last,
        })),
        _ => purged
            .map(|purged| {
                Ok(LogPoint {
                    term: term_of(purged.generation, purged.index)?,
                    index: purged.index,
                })
            })
            .transpose(),
    }
}

impl<K, S: RaftStore> Shared<K, S> {
    /// The name the log reports under.
    fn label(&self) -> &str {
        &self.setup.label
    }

    /// The directory the log lives in.
    fn dir(&self) -> &std::path::Path {
        &self.setup.dir
    }

    /// Wait for every queued flush. On a written-commit log a queued flush
    /// waits for a sync it does not start, and under `None` none comes, so
    /// this syncs first.
    async fn drain_flushes(&self) -> io::Result<()> {
        if self.written_commit {
            self.log.sync().await.map_err(writer::io_error)?;
        }
        self.flushes.drained().await;
        self.forget_synced();
        Ok(())
    }

    /// Raise `flushed` to `last` unless it is already there. Flushes can
    /// answer out of order, so it only rises.
    fn raise_flushed(&self, last: Option<LogPoint>) {
        self.positions.send_modify(|at| {
            if at
                .flushed
                .is_none_or(|f| last.is_some_and(|last| last.index > f.index))
            {
                at.flushed = last;
            }
        });
    }

    /// Raise the reservation, synced, to [`reserved::STEP`] past `index`
    /// and past `end`, the offset after that entry, unless it already
    /// covers both. Never lowered.
    async fn reserve_through(&self, index: Index, end: Offset) -> io::Result<()> {
        let mut reserved = self.reserved.lock().await;
        let held = reserved::Reservation {
            index,
            next_offset: end,
        };
        if reserved.is_some_and(|reserved| reserved.covers(held)) {
            return Ok(());
        }
        let next = raised(*reserved, held);
        let dir = self.dir().to_path_buf();
        felix_common::blocking::spawn(move || reserved::store(&dir, next))
            .await
            .map_err(io::Error::other)??;
        *reserved = Some(next);
        Ok(())
    }

    /// The index of the first entry the log holds or will hold: one past the
    /// purged id, or where the oldest segment starts when nothing was
    /// purged, and never below an adopted base's end. Records below it are
    /// never read as entries.
    fn first_index(&self) -> Index {
        let base = self.log.base_index();
        let bounds = self.bounds.lock();
        let first = match bounds.purged() {
            Some(purged) => base.max(purged.index.next()),
            None => base,
        };
        first.max(bounds.shown_from.unwrap_or(Index::ZERO))
    }

    fn purged_id<C>(&self) -> io::Result<Option<LogIdOf<C>>>
    where
        C: LogTypes,
        CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
    {
        let Some(purged) = self.bounds.lock().purged() else {
            return Ok(None);
        };
        Ok(Some(log_id::<C>(
            term_of(purged.generation, purged.index)?,
            purged.index,
        )))
    }
}

fn log_id<C>(term: u64, index: Index) -> LogIdOf<C>
where
    C: LogTypes,
    CommittedLeaderIdOf<C>: From<u64> + Deref<Target = u64>,
{
    LogIdOf::<C>::new(CommittedLeaderIdOf::<C>::from(term), index.get())
}

/// The generation that stands for `term`, in a record header and in the
/// ballot: the term plus one, so that no term is stored as
/// [`UNKNOWN_WRITER`]. The inverse of [`term_of_generation`]; anything that
/// moves between Raft terms and generations goes through this pair.
pub fn generation_of(term: u64) -> io::Result<u64> {
    term.checked_add(1)
        .ok_or_else(|| invalid(format!("term {term} has no generation")))
}

/// The term `generation` stands for, or `None` for [`UNKNOWN_WRITER`], which
/// stands for no term. The inverse of [`generation_of`].
pub fn term_of_generation(generation: u64) -> Option<u64> {
    generation.checked_sub(1)
}

/// The term of the entry at `index`, from the generation in its header.
fn term_of(generation: u64, index: Index) -> io::Result<u64> {
    term_of_generation(generation).ok_or_else(|| {
        invalid(format!(
            "the writer of the entry at index {index} is unknown, so it has no term"
        ))
    })
}

fn term_at(writer: WriterAt, index: Index) -> io::Result<u64> {
    match writer {
        WriterAt::Absent => Err(invalid(format!("the log holds no entry at index {index}"))),
        WriterAt::Generation(generation) => term_of(generation, index),
    }
}

/// The reservation a raise for `needed` writes over `held`: [`reserved::STEP`]
/// entries past its index and `STEP` offsets past its end, so one entry of
/// many records never outruns its own raise. The offset bound also stays at
/// or above the index form, which older reservations used. Neither number
/// is lowered.
fn raised(
    held: Option<reserved::Reservation>,
    needed: reserved::Reservation,
) -> reserved::Reservation {
    let by_index = reserved::Reservation::through_index(needed.index.forward(reserved::STEP));
    let next = reserved::Reservation {
        index: by_index.index,
        next_offset: by_index
            .next_offset
            .max(needed.next_offset.saturating_add(reserved::STEP)),
    };
    held.map_or(next, |held| held.max(next))
}

fn invalid(message: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

pub use frame_store::{CacheLogSpace, MIN_RECLAIM_SEAL_BYTES, MIN_SHARD_STORAGE_BYTES};
