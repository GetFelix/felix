//! The storage a [`RaftLog`](super::RaftLog) keeps its entries in.
//!
//! [`RaftStore`] is every call the adapter makes into its log, at the level
//! of records: one record per entry, at the offset that is the entry's
//! index. [`DiskLog`] implements it by handing each call to its own method
//! of the same name. [`FrameStore`](super::frame_store::FrameStore) keeps the
//! same records as batch frames. What the adapter needs to know of how its
//! log was set up it takes once, as a [`Setup`], when it is built.

use std::future::Future;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use super::frame_store::FrameStore;
use crate::disk_log::Refused;
use crate::disk_log::{PendingAppend, WriteClock, WriterAt};
use crate::log::Index;
use crate::log::position::one_per_entry;
use crate::log::{AppendOnlyLog, AppendRecord, FsyncMode, LogRecord, Offset, ReadRange, WrittenBy};
use crate::{DiskLog, Result};

/// What an append returns: the pending flush and the records back, `None`
/// when the append does not start at the tail, or the refusal.
pub(crate) type Appended<P> = std::result::Result<Option<(P, Vec<AppendRecord>)>, Refused>;

/// How a store was opened, read once when a Raft log is built over it.
pub(crate) struct Setup {
    pub(crate) label: Arc<str>,
    pub(crate) dir: PathBuf,
    pub(crate) fsync_mode: FsyncMode,
    pub(crate) segment_bytes: u64,
}

impl Setup {
    /// Refused unless `log` was opened with
    /// [`LogConfig::raft_log`](crate::log::LogConfig::raft_log).
    pub(crate) fn of_disk_log(log: &DiskLog) -> io::Result<Self> {
        let config = log.config();
        if !config.raft_log {
            return Err(super::invalid(format!(
                "{} was not opened as a Raft log",
                log.label()
            )));
        }
        Ok(Self {
            label: log.label().into(),
            dir: log.dir().to_path_buf(),
            fsync_mode: config.fsync_mode,
            segment_bytes: config.segment_size_bytes,
        })
    }

    /// A frame store only ever holds a Raft log.
    pub(crate) fn of_frames(store: &FrameStore) -> Self {
        let config = store.config();
        Self {
            label: store.label().into(),
            dir: store.dir().to_path_buf(),
            fsync_mode: config.fsync_mode,
            segment_bytes: config.frames.segment_bytes,
        }
    }
}

/// A log of records that a Raft log can live in.
///
/// An entry has an index and a record offset, kept apart in every call:
/// methods named `index` count entries, those named `offset` count records.
/// They are equal while every entry holds one record, and the offset forms
/// assert it where a later change breaks it. An append is readable when it returns and durable once a flush covers it, and a
/// flush always covers a prefix of the log.
pub trait RaftStore: Clone + Send + Sync + 'static {
    /// An append that was written and not yet known to be durable.
    type Pending: Send + Sync + 'static;

    /// The index the oldest segment starts at.
    fn base_index(&self) -> Index;
    /// The index the next entry gets.
    fn tail_index_now(&self) -> Index;
    /// The oldest and the next index, read together from one move.
    fn index_bounds(&self) -> (Index, Index);
    fn tail_index(&self) -> impl Future<Output = Result<Index>> + Send;
    /// The offset after the entry at `index`, which the log holds and has
    /// not cut. Equal to `index + 1` while every entry takes one offset.
    /// An error when the log cannot say, never a guess: a writer derives the
    /// offsets it stores from this.
    fn next_offset_after(&self, index: Index) -> Result<Offset>;
    /// The base offset of the entry after the one at `index` that holds
    /// `record` from `base`: how many offsets the entry takes is the store's
    /// to say.
    fn offset_after_record(
        &self,
        index: Index,
        base: Offset,
        record: &AppendRecord,
        switched: bool,
    ) -> io::Result<Offset>;
    /// Whether the entry at `index` comes after the offset-rule marker, for
    /// an `index` the log holds or its next index. Read from the log, never
    /// guessed: every member derives offsets from it.
    fn switched_at(&self, index: Index) -> Result<bool>;
    /// Counts cuts and restarts: a read that sees it change may have joined
    /// records from before one to records from after it.
    fn cuts(&self) -> u64;
    fn is_closed(&self) -> bool;
    fn is_poisoned(&self) -> bool;
    fn poison(&self, reason: String);
    /// Run `write`, a change to a file in the log's directory, unless the
    /// log is closed.
    fn write_while_open<T>(&self, write: impl FnOnce() -> io::Result<T>) -> Result<T>;

    /// Who wrote the entry at `index`.
    fn writer_at(&self, index: Index) -> impl Future<Output = Result<WriterAt>> + Send;
    /// The last entry's index and who wrote it.
    fn last_writer(&self) -> impl Future<Output = Result<Option<(Index, WriterAt)>>> + Send;
    /// Entries from index `start` on, each as its index and the record it
    /// holds, about `max_bytes` of payload and at least one if the log
    /// holds any. Stepped by index, not offset: after the offset-rule
    /// marker a blank takes no offset, so offsets fall behind indexes. A
    /// re-form's gap is stepped over, so a caller sees it as indexes that
    /// jump.
    fn read_entries(
        &self,
        start: Index,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Vec<(Index, LogRecord)>>> + Send;

    /// Write `records` from `first`. `Ok(None)` when `first` is not the
    /// tail. A refused write hands the records back when nothing of them
    /// stayed on disk.
    fn append_pending_at_timed(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
        clock: Option<&Arc<WriteClock>>,
    ) -> impl Future<Output = Appended<Self::Pending>> + Send;
    /// The durable bound that covers `pending` when the log's own syncs are
    /// all it waits for: not under `OnCommit`, and not for a trim.
    fn sync_target(&self, pending: &Self::Pending) -> Option<Index>;
    /// `pending`'s flush result, if it is known without waiting.
    fn commit_now(&self, pending: &Self::Pending) -> Option<Result<()>>;
    /// Wait until the fsync policy is met for `pending`.
    fn synced(&self, pending: &Self::Pending) -> impl Future<Output = Result<()>> + Send;
    /// Whether a sync has covered everything below `target`, without
    /// waiting: `None` while it has not.
    fn synced_now(&self, target: Index) -> Option<Result<()>>;
    /// Call `progress` after every sync that raises the durable bound.
    /// False when the log does not do that.
    fn on_durable(&self, progress: impl Fn() + Send + Sync + 'static) -> bool;
    /// Share the Raft log's tail cache so stream reads can serve the newest
    /// entries from memory before falling back to segment files.
    fn attach_tail(&self, _tail: Arc<super::tail_cache::Tail>) {}
    /// Whether the segments this log creates are sealed.
    fn seals(&self) -> bool {
        false
    }
    /// Make everything written durable.
    fn sync(&self) -> impl Future<Output = Result<()>> + Send;

    /// Remove every entry at `index` and after, durably.
    fn truncate(&self, index: Index) -> impl Future<Output = Result<()>> + Send;
    /// Drop every record and start again at entry `index`, whose first
    /// record has offset `offset`.
    /// `switched`: whether the entry at `index` comes after the
    /// offset-rule marker.
    fn reset_to(
        &self,
        index: Index,
        offset: Offset,
        switched: bool,
    ) -> impl Future<Output = Result<()>> + Send;
    /// Keep every record and continue at entry `first_index`, whose first
    /// record has offset `first_offset`, past the tail: a re-form epoch's
    /// start.
    fn open_gap(
        &self,
        first_index: Index,
        first_offset: Offset,
    ) -> impl Future<Output = Result<()>> + Send;
    /// Persist the head trim floor in force before recording a purged id or
    /// removing segments, so a purge that drops the trim entry keeps it.
    fn carry_floor_before_purge(&self) -> Result<()> {
        Ok(())
    }
    /// Remove segments wholly below `before`.
    fn trim_before(&self, before: Index) -> impl Future<Output = Result<()>> + Send;

    /// The accepted generation, the leader voted for and whether the vote
    /// is committed.
    fn accepted_vote(&self) -> (u64, Option<Arc<str>>, bool);
    fn save_vote(
        &self,
        generation: u64,
        leader: &str,
        committed: bool,
    ) -> impl Future<Output = Result<()>> + Send;
    /// One past the saved committed index, and its generation.
    fn committed(&self) -> (Index, u64);
    fn save_committed(
        &self,
        index: Index,
        generation: u64,
    ) -> impl Future<Output = Result<()>> + Send;
}

impl RaftStore for DiskLog {
    type Pending = PendingAppend;

    fn seals(&self) -> bool {
        self.config().keys.is_some()
    }

    // A record log is one record per entry at offset = index
    // (`one_per_entry`): only the control plane's metadata log, which never
    // separates the two.
    fn base_index(&self) -> Index {
        one_per_entry::entry_at(DiskLog::base_offset(self))
    }

    fn tail_index_now(&self) -> Index {
        one_per_entry::entry_at(DiskLog::tail_now(self))
    }

    fn index_bounds(&self) -> (Index, Index) {
        let (base, tail) = DiskLog::bounds_now(self);
        (one_per_entry::entry_at(base), one_per_entry::entry_at(tail))
    }

    async fn tail_index(&self) -> Result<Index> {
        AppendOnlyLog::tail_offset(self)
            .await
            .map(one_per_entry::entry_at)
    }

    fn next_offset_after(&self, index: Index) -> Result<Offset> {
        Ok(one_per_entry::offset_after(index))
    }

    fn offset_after_record(
        &self,
        _index: Index,
        base: Offset,
        _record: &AppendRecord,
        _switched: bool,
    ) -> io::Result<Offset> {
        Ok(base + 1)
    }

    /// A record log refuses the marker, so it never switches.
    fn switched_at(&self, _index: Index) -> Result<bool> {
        Ok(false)
    }

    fn cuts(&self) -> u64 {
        DiskLog::cuts(self)
    }

    fn is_closed(&self) -> bool {
        DiskLog::is_closed(self)
    }

    fn is_poisoned(&self) -> bool {
        DiskLog::is_poisoned(self)
    }

    fn poison(&self, reason: String) {
        DiskLog::poison(self, reason);
    }

    fn write_while_open<T>(&self, write: impl FnOnce() -> io::Result<T>) -> Result<T> {
        DiskLog::write_while_open(self, write)
    }

    // A record log's entries take one offset each, so its offsets are the
    // indexes.
    fn writer_at(&self, index: Index) -> impl Future<Output = Result<WriterAt>> + Send {
        DiskLog::writer_at(self, one_per_entry::offset_at(index))
    }

    async fn last_writer(&self) -> Result<Option<(Index, WriterAt)>> {
        let last = DiskLog::last_writer(self).await?;
        Ok(last.map(|(offset, writer)| (one_per_entry::entry_at(offset), writer)))
    }

    async fn read_entries(
        &self,
        start: Index,
        max_bytes: usize,
    ) -> Result<Vec<(Index, LogRecord)>> {
        let start = one_per_entry::offset_at(start);
        let records =
            AppendOnlyLog::read_range_with_trims(self, ReadRange { start, max_bytes }).await?;
        Ok(records
            .into_iter()
            .map(|record| (one_per_entry::entry_at(record.offset), record))
            .collect())
    }

    fn append_pending_at_timed(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
        clock: Option<&Arc<WriteClock>>,
    ) -> impl Future<Output = Appended<Self::Pending>> + Send {
        DiskLog::append_pending_at_timed(
            self,
            one_per_entry::offset_at(first),
            records,
            writers,
            clock,
        )
    }

    fn sync_target(&self, pending: &Self::Pending) -> Option<Index> {
        pending.sync_target(self).map(one_per_entry::entry_at)
    }

    fn commit_now(&self, pending: &Self::Pending) -> Option<Result<()>> {
        DiskLog::commit_now(self, pending)
    }

    fn synced(&self, pending: &Self::Pending) -> impl Future<Output = Result<()>> + Send {
        DiskLog::synced(self, pending)
    }

    fn synced_now(&self, target: Index) -> Option<Result<()>> {
        DiskLog::synced_now(self, one_per_entry::offset_at(target))
    }

    fn on_durable(&self, progress: impl Fn() + Send + Sync + 'static) -> bool {
        DiskLog::on_durable(self, progress)
    }

    fn sync(&self) -> impl Future<Output = Result<()>> + Send {
        DiskLog::sync(self)
    }

    fn truncate(&self, index: Index) -> impl Future<Output = Result<()>> + Send {
        AppendOnlyLog::truncate(self, one_per_entry::offset_at(index))
    }

    fn reset_to(
        &self,
        index: Index,
        offset: Offset,
        switched: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        debug_assert_eq!(
            offset,
            one_per_entry::offset_at(index),
            "a record log's offset is its index"
        );
        debug_assert!(!switched, "a record log never switches its offset rule");
        DiskLog::reset_to(self, one_per_entry::offset_at(index))
    }

    /// Refused: a record log is only the control plane's metadata log,
    /// which never re-forms. Re-formed groups live in frame stores.
    async fn open_gap(&self, _first_index: Index, _first_offset: Offset) -> Result<()> {
        Err(crate::StorageError::Unsupported(
            "a record log takes no re-form gap",
        ))
    }

    async fn trim_before(&self, before: Index) -> Result<()> {
        DiskLog::trim_before(self, one_per_entry::offset_at(before))
            .await
            .map(drop)
    }

    fn accepted_vote(&self) -> (u64, Option<Arc<str>>, bool) {
        DiskLog::accepted_vote(self)
    }

    fn save_vote(
        &self,
        generation: u64,
        leader: &str,
        committed: bool,
    ) -> impl Future<Output = Result<()>> + Send {
        DiskLog::save_vote(self, generation, leader, committed)
    }

    fn committed(&self) -> (Index, u64) {
        let (next, generation) = DiskLog::committed(self);
        (one_per_entry::entry_at(next), generation)
    }

    fn save_committed(
        &self,
        index: Index,
        generation: u64,
    ) -> impl Future<Output = Result<()>> + Send {
        DiskLog::save_committed(self, one_per_entry::offset_at(index), generation)
    }
}
