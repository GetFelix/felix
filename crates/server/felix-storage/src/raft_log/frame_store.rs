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
//! [`RaftStore::sync`] does.
//!
//! The vote is kept in a ballot file, with [`DiskLog::save_vote`]'s rules,
//! and the commit id in `raft-committed`, written at most once per
//! [`COMMIT_PERSIST_INTERVAL`].
//!
//! [`DiskLog::save_vote`]: crate::DiskLog::save_vote

use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::Duration;

use tokio::sync::watch;

use super::entry_frame::{frame_from_record, record_from_frame};
use super::frame_log::{EpochStart, FrameLog, FrameLogConfig, LogStart, offset_after};
use super::purged;
use super::store::{Appended, RaftStore};
use crate::disk_log::{COMMIT_PERSIST_INTERVAL, Refused, VoteFile, WriteClock, WriterAt};
use crate::log::{
    AppendRecord, FsyncMode, LogRecord, Offset, ReadRange, RecordMark, UNKNOWN_WRITER, WrittenBy,
};
use crate::{Result, StorageError};

/// The file the commit id is kept in.
pub(crate) const COMMITTED_FILE: &str = "raft-committed";

/// How a [`FrameStore`] lays out and syncs its log.
#[derive(Debug, Clone, Copy)]
pub struct FrameStoreConfig {
    pub frames: FrameLogConfig,
    pub fsync_mode: FsyncMode,
}

/// A Raft log of batch frames. Cheap to clone; every clone is the same log.
#[derive(Clone)]
pub struct FrameStore {
    inner: Arc<Inner>,
}

/// An append written and not yet known durable.
#[derive(Debug, Clone, Copy)]
pub struct FramePending {
    /// One past the append's last index.
    target: Offset,
    /// A trim is synced before it is acknowledged in every fsync mode, as
    /// on a record log.
    holds_trim: bool,
}

struct Inner {
    label: String,
    dir: PathBuf,
    config: FrameStoreConfig,
    log: parking_lot::RwLock<FrameLog>,
    /// The log's next index and oldest index, readable without the lock.
    tail: AtomicU64,
    base: AtomicU64,
    cuts: AtomicU64,
    durable: watch::Sender<Durable>,
    /// Taken by each sync, so waiters that arrive during one are covered by
    /// the next instead of each starting its own.
    sync_turn: tokio::sync::Mutex<()>,
    failed: parking_lot::Mutex<Option<String>>,
    closed: AtomicBool,
    /// Held shared by every write to the directory and alone by a close,
    /// so a write that found the log open ends before the close returns.
    /// Without it, a purge's removal behind a close could unlink segments
    /// of the log a later open or copy took over.
    writes: parking_lot::RwLock<()>,
    progress: OnceLock<Box<dyn Fn() + Send + Sync>>,
    vote: parking_lot::Mutex<VoteFile>,
    committed: parking_lot::Mutex<Committed>,
    /// Syncs that reached the disk.
    #[cfg(test)]
    syncs: AtomicU64,
    /// Stops fsyncs just before they start, for a test.
    #[cfg(test)]
    fsync_gate: (parking_lot::Mutex<FsyncGate>, parking_lot::Condvar),
    /// Fsyncs that reached the gate.
    #[cfg(test)]
    at_fsync: AtomicU64,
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
    through: Offset,
    stopped: bool,
}

#[derive(Debug, Default)]
struct Committed {
    /// One past the committed index, and its generation.
    offset: Offset,
    generation: u64,
    /// When the id was last written to disk.
    saved_at: Option<tokio::time::Instant>,
    /// What was last written.
    on_disk: (Offset, u64),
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
    pub fn open(dir: &Path, label: &str, config: FrameStoreConfig) -> Result<Self> {
        crate::fs::create_dir_all(dir)?;
        let purged = purged::load(dir)?.map(|purged| purged.index);
        let epochs = epochs(dir)?;
        let start = purged.map_or(0, |purged| purged.saturating_add(1));
        let start = LogStart {
            index: start,
            offset: start,
        };
        // Opened as if nothing were purged, so the open neither removes the
        // segments below the purged id nor restarts past it: the Raft log
        // above decides that on its next purge or append, as it does over
        // a record log (see `removal.rs`).
        let mut log = FrameLog::open(dir, label, config.frames, start, None, &epochs)?;
        if let Some(purged) = purged {
            log.hide_through(purged);
        }
        let vote = VoteFile::open(dir)?;
        let committed = load_committed(dir, &log)?;
        let tail = log.next_index();
        let inner = Arc::new(Inner {
            label: label.to_owned(),
            dir: dir.to_path_buf(),
            config,
            tail: AtomicU64::new(tail),
            base: AtomicU64::new(log.oldest_index()),
            log: parking_lot::RwLock::new(log),
            cuts: AtomicU64::new(0),
            // The open synced what it found.
            durable: watch::Sender::new(Durable {
                through: tail,
                stopped: false,
            }),
            sync_turn: tokio::sync::Mutex::new(()),
            failed: parking_lot::Mutex::new(None),
            closed: AtomicBool::new(false),
            writes: parking_lot::RwLock::new(()),
            progress: OnceLock::new(),
            vote: parking_lot::Mutex::new(vote),
            committed: parking_lot::Mutex::new(Committed {
                offset: committed.0,
                generation: committed.1,
                saved_at: None,
                on_disk: committed,
            }),
            #[cfg(test)]
            syncs: AtomicU64::new(0),
            #[cfg(test)]
            fsync_gate: Default::default(),
            #[cfg(test)]
            at_fsync: AtomicU64::new(0),
        });
        if let FsyncMode::Periodic { interval } = config.fsync_mode {
            let handle = tokio::runtime::Handle::try_current().map_err(|_| {
                StorageError::Unsupported("a periodically synced frame log needs a Tokio runtime")
            })?;
            handle.spawn(sync_every(Arc::downgrade(&inner), interval));
        }
        Ok(Self { inner })
    }

    /// Sync what was written and stop: every later call fails with
    /// [`StorageError::Closed`].
    pub async fn close(&self) -> Result<()> {
        let synced = RaftStore::sync(self).await;
        {
            // Waits out a write already past its check; it is short.
            let _writes = self.inner.writes.write();
            self.inner.closed.store(true, Ordering::Release);
        }
        self.inner.stop();
        synced
    }
}

impl Inner {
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

    /// Checked usable, held until the write ends: see `writes`.
    fn writing(&self) -> Result<parking_lot::RwLockReadGuard<'_, ()>> {
        let writes = self.writes.read();
        self.check_usable()?;
        Ok(writes)
    }

    fn poison(&self, reason: String) {
        self.failed.lock().get_or_insert(reason);
        self.stop();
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

    fn moved(&self, log: &FrameLog) {
        self.tail.store(log.next_index(), Ordering::Release);
        self.base.store(log.oldest_index(), Ordering::Release);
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
        first: Offset,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
    ) -> Appended<FramePending> {
        let _writes = match self.writing() {
            Ok(writes) => writes,
            Err(error) => return Err(refusal(error, Some(records))),
        };
        let mut log = self.log.write();
        if first != log.next_index() {
            return Ok(None);
        }
        let frames = match frames(&records, first, log.next_offset(), &writers) {
            Ok(frames) => frames,
            Err(err) => return Err(refusal(StorageError::Io(err), None)),
        };
        match log.append(&frames) {
            Ok(()) => {}
            // Refused before anything was written: the log is as it was,
            // and the same append would be refused again.
            Err(error) if is_refusal(&error) && log.next_index() == first => {
                return Err(refusal(error, None));
            }
            // A write the disk refused (full, or an I/O error) was cut back
            // off, so the log is as it was and the append can be tried
            // again, as a record log's is.
            Err(error @ (StorageError::Full(_) | StorageError::Io(_)))
                if log.next_index() == first && log.writable() =>
            {
                return Err(refusal(error, Some(records)));
            }
            // Anything else may have left part of the append on disk, so the
            // log stops rather than write over it.
            Err(error) => {
                self.poison(format!("an append at index {first} failed ({error})"));
                return Err(refusal(error, None));
            }
        }
        self.moved(&log);
        let pending = FramePending {
            target: log.next_index(),
            holds_trim: records
                .iter()
                .any(|record| matches!(record.mark, RecordMark::Trim { .. })),
        };
        Ok(Some((pending, records)))
    }

    /// Sync everything written. The fsync runs without the log's lock, so
    /// appends and reads go on meanwhile; the durable bound then rises only
    /// to the end noted before it, and only if no cut came in between (a cut
    /// syncs what it keeps and may have let later appends reuse the ids).
    /// The progress hook is told after.
    fn sync_now(&self) -> Result<()> {
        self.check_usable()?;
        let (point, through, cuts) = {
            let log = self.log.read();
            let point = self.poison_on("a sync", log.sync_point())?;
            (point, log.next_index(), self.cuts.load(Ordering::Acquire))
        };
        #[cfg(test)]
        self.hold_fsync();
        if let Err(err) = point.sync() {
            return self.poison_on("a sync", Err(StorageError::SyncFailed(err.to_string())));
        }
        #[cfg(test)]
        self.syncs.fetch_add(1, Ordering::Relaxed);
        {
            let mut log = self.log.write();
            if self.cuts.load(Ordering::Acquire) != cuts {
                return Ok(());
            }
            log.synced_by(&point);
            self.durable.send_if_modified(|durable| {
                let raised = through > durable.through;
                durable.through = durable.through.max(through);
                raised
            });
        }
        if let Some(progress) = self.progress.get() {
            progress();
        }
        Ok(())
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

    fn synced_now(&self, target: Offset) -> Option<Result<()>> {
        if self.durable.borrow().through >= target {
            return Some(Ok(()));
        }
        self.check_usable().err().map(Err)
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
    async fn sync_through(&self, target: Offset) -> Result<()> {
        if let Some(done) = self.inner.synced_now(target) {
            return done;
        }
        let _turn = self.inner.sync_turn.lock().await;
        loop {
            // A sync that held the turn while this waited may have covered
            // it, and a sync that spanned a cut raised nothing.
            if let Some(done) = self.inner.synced_now(target) {
                return done;
            }
            if self.tail_now() < target {
                return Err(StorageError::Io(io::Error::other(format!(
                    "{}: entries below {target} were cut before a sync covered them",
                    self.inner.label
                ))));
            }
            self.blocking(Inner::sync_now).await?;
        }
    }

    /// Wait for a sync someone else starts.
    async fn wait_durable(&self, target: Offset) -> Result<()> {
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
        self.inner.syncs.load(Ordering::Relaxed)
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

    /// How many fsyncs have reached the point [`Self::hold_fsyncs`] stops at.
    pub(crate) fn fsyncs_started(&self) -> u64 {
        self.inner.at_fsync.load(Ordering::Acquire)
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

    fn base_offset(&self) -> Offset {
        self.inner.base.load(Ordering::Acquire)
    }

    fn tail_now(&self) -> Offset {
        self.inner.tail.load(Ordering::Acquire)
    }

    async fn tail_offset(&self) -> Result<Offset> {
        self.inner.check_usable()?;
        Ok(self.tail_now())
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

    fn poison(&self, reason: String) {
        self.inner.poison(reason);
    }

    fn write_while_open<T>(&self, write: impl FnOnce() -> io::Result<T>) -> Result<T> {
        let _writes = self.inner.writes.read();
        // Under the log's lock too, so no append or cut runs beside it.
        let _log = self.inner.log.read();
        if self.is_closed() {
            return Err(StorageError::Closed(self.inner.label.clone()));
        }
        write().map_err(StorageError::Io)
    }

    fn writer_at(&self, offset: Offset) -> impl Future<Output = Result<WriterAt>> + Send {
        self.blocking(move |inner| {
            inner.check_usable()?;
            let log = inner.log.read();
            if offset < log.oldest_index() || offset >= log.next_index() {
                return Ok(WriterAt::Absent);
            }
            Ok(match log.read_held(offset, offset + 1)?.first() {
                Some(frame) if frame.index == offset => WriterAt::Generation(frame.generation),
                _ => WriterAt::Absent,
            })
        })
    }

    fn last_writer(&self) -> impl Future<Output = Result<Option<(Offset, WriterAt)>>> + Send {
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
            inner.check_usable()?;
            let log = inner.log.read();
            let end = log.next_index();
            let mut records = Vec::new();
            let mut bytes = 0;
            let mut from = range.start;
            // Some at a time, so a read of a long log stops near its budget.
            const STEP: u64 = 64;
            while from < end && (records.is_empty() || bytes < range.max_bytes) {
                let until = from.saturating_add(STEP).min(end);
                let frames = log.read_held(from, until)?;
                if frames.is_empty() {
                    break;
                }
                for frame in frames {
                    from = frame.index + 1;
                    let record = record_from_frame(frame).map_err(StorageError::Io)?;
                    bytes += record.payload.len();
                    records.push(record);
                    if bytes >= range.max_bytes {
                        break;
                    }
                }
            }
            Ok(records)
        })
    }

    async fn append_pending_at_timed(
        &self,
        first: Offset,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
        _clock: Option<&Arc<WriteClock>>,
    ) -> Appended<FramePending> {
        let inner = Arc::clone(&self.inner);
        felix_common::blocking::spawn(move || inner.append(first, records, writers))
            .await
            .unwrap_or_else(|err| Err(refusal(StorageError::Io(io::Error::other(err)), None)))
    }

    fn sync_target(&self, pending: &FramePending) -> Option<Offset> {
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

    fn synced_now(&self, target: Offset) -> Option<Result<()>> {
        self.inner.synced_now(target)
    }

    fn on_durable(&self, progress: impl Fn() + Send + Sync + 'static) -> bool {
        self.inner.progress.set(Box::new(progress)).is_ok()
    }

    async fn sync(&self) -> Result<()> {
        self.sync_through(self.tail_now()).await
    }

    fn truncate(&self, offset: Offset) -> impl Future<Output = Result<()>> + Send {
        self.blocking(move |inner| {
            let _writes = inner.writing()?;
            let mut log = inner.log.write();
            if offset >= log.next_index() {
                return Ok(());
            }
            if offset < log.first_index() {
                return Err(StorageError::Io(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "{}: a truncation at {offset} is below the log's first index {}",
                        inner.label,
                        log.first_index()
                    ),
                )));
            }
            let kept = (offset > log.first_index()).then(|| offset - 1);
            inner.poison_on("a truncation", log.truncate_after(kept))?;
            inner.cut(&log);
            Ok(())
        })
    }

    fn reset_to(&self, base: Offset) -> impl Future<Output = Result<()>> + Send {
        self.blocking(move |inner| {
            let _writes = inner.writing()?;
            let mut log = inner.log.write();
            if base == log.next_index() && log.last_held().is_none() {
                return Ok(());
            }
            if let Some(purged) = base.checked_sub(1) {
                inner.poison_on("a reset", log.purge_through(purged))?;
            }
            let start = LogStart {
                index: base,
                offset: base,
            };
            inner.poison_on("a reset", log.restart_at(start))?;
            inner.cut(&log);
            // Nothing below the new start is held, so nothing is owed.
            inner
                .durable
                .send_modify(|durable| durable.through = durable.through.max(base));
            Ok(())
        })
    }

    fn open_gap(&self, first: Offset) -> impl Future<Output = Result<()>> + Send {
        self.blocking(move |inner| {
            let _writes = inner.writing()?;
            let epoch = epochs(&inner.dir)?
                .into_iter()
                .find(|epoch| epoch.first.index == first)
                .ok_or_else(|| {
                    StorageError::Io(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!(
                            "{}: no re-form epoch in raft-epoch starts at index {first}",
                            inner.label
                        ),
                    ))
                })?;
            let mut log = inner.log.write();
            let purged = first.checked_sub(1).ok_or(StorageError::Unsupported(
                "an epoch cannot start at index 0",
            ))?;
            inner.poison_on("starting an epoch", log.open_epoch(epoch, purged))?;
            inner.moved(&log);
            Ok(())
        })
    }

    fn trim_before(&self, before: Offset) -> impl Future<Output = Result<()>> + Send {
        self.blocking(move |inner| {
            let _writes = inner.writing()?;
            let Some(purged) = before.checked_sub(1) else {
                return Ok(());
            };
            let mut log = inner.log.write();
            inner.poison_on("a purge", log.purge_through(purged))?;
            inner.moved(&log);
            Ok(())
        })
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
            let _writes = inner.writing()?;
            let mut vote = inner.vote.lock();
            vote.save(&inner.dir, &inner.label, generation, &leader, committed)
        })
    }

    fn committed(&self) -> (Offset, u64) {
        let committed = self.inner.committed.lock();
        (committed.offset, committed.generation)
    }

    async fn save_committed(&self, index: Offset, generation: u64) -> Result<()> {
        let offset = index + 1;
        let write = {
            let mut committed = self.inner.committed.lock();
            if offset <= committed.offset {
                return Ok(());
            }
            committed.offset = offset;
            committed.generation = generation;
            let due = committed
                .saved_at
                .is_none_or(|at| at.elapsed() >= COMMIT_PERSIST_INTERVAL);
            if due {
                committed.saved_at = Some(tokio::time::Instant::now());
            }
            due
        };
        if !write {
            return Ok(());
        }
        self.blocking(move |inner| {
            let _writes = inner.writing()?;
            let (offset, generation) = {
                let committed = inner.committed.lock();
                (committed.offset, committed.generation)
            };
            store_committed(&inner.dir, offset, generation)?;
            inner.committed.lock().on_disk = (offset, generation);
            Ok(())
        })
        .await
    }
}

/// The frames that hold `records` from index `first`, each at the base
/// offset the one before it derives.
fn frames(
    records: &[AppendRecord],
    first: Offset,
    mut offset: Offset,
    writers: &WrittenBy,
) -> io::Result<Vec<crate::segment::frame::Frame>> {
    let WrittenBy::Writers(runs) = writers else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "a Raft frame log takes only records with their writers",
        ));
    };
    let mut runs = runs.iter().peekable();
    let mut generation = UNKNOWN_WRITER;
    let mut frames = Vec::with_capacity(records.len());
    for (index, record) in (first..).zip(records) {
        while let Some(run) = runs.next_if(|run| run.start_offset <= index) {
            generation = run.generation;
        }
        let frame = frame_from_record(record.clone(), generation, index, offset)?;
        offset = offset_after(offset, frame.count())
            .ok_or_else(|| io::Error::other("frame offsets run past the largest offset"))?;
        frames.push(frame);
    }
    Ok(frames)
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

/// The re-form epochs in `dir`'s `raft-epoch`, as the frame log names them.
/// Offsets are indexes until offsets leave indexes.
fn epochs(dir: &Path) -> Result<Vec<EpochStart>> {
    let Some(file) = crate::raft_copy::epoch_file::load(dir)? else {
        return Ok(Vec::new());
    };
    Ok(file
        .bases
        .iter()
        .filter(|base| base.first_index > base.base_end())
        .map(|base| EpochStart {
            after: LogStart {
                index: base.base_end(),
                offset: base.base_end(),
            },
            first: LogStart {
                index: base.first_index,
                offset: base.first_index,
            },
        })
        .collect())
}

/// Sync every `interval` while something written is not yet durable. Ends
/// once the log is gone or stopped.
async fn sync_every(inner: Weak<Inner>, interval: Duration) {
    loop {
        tokio::time::sleep(interval).await;
        let Some(inner) = inner.upgrade() else {
            return;
        };
        if inner.durable.borrow().stopped {
            return;
        }
        let store = FrameStore { inner };
        let tail = store.tail_now();
        // A failure poisons the log, which ends this task next time round.
        let _ = store.sync_through(tail).await;
    }
}

fn store_committed(dir: &Path, offset: Offset, generation: u64) -> Result<()> {
    let body = [offset.to_be_bytes(), generation.to_be_bytes()].concat();
    let crc = crate::segment::format::crc32(&[&body]);
    crate::state_file::store(dir, COMMITTED_FILE, &[&body, &crc.to_be_bytes()])
        .map_err(StorageError::Io)
}

/// The saved commit id, checked against `log`: lowered to the log's end when
/// a crash took entries it named, dropped when its entry is of another
/// generation. A file that does not decode fails the open.
fn load_committed(dir: &Path, log: &FrameLog) -> Result<(Offset, u64)> {
    let Some(bytes) = crate::state_file::load(dir, COMMITTED_FILE)? else {
        return Ok((0, 0));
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
    let offset = u64::from_be_bytes(body[..8].try_into().expect("eight bytes"));
    let generation = u64::from_be_bytes(body[8..].try_into().expect("eight bytes"));
    let Some(last) = log.last_held() else {
        return Ok((0, 0));
    };
    let (offset, generation) = if offset > last.index + 1 {
        (last.index + 1, last.generation)
    } else {
        (offset, generation)
    };
    let Some(index) = offset.checked_sub(1) else {
        return Ok((0, 0));
    };
    let held = if index < log.oldest_index() {
        None
    } else {
        log.read_held(index, index + 1)?
            .first()
            .map(|frame| frame.generation)
    };
    Ok(match held {
        Some(held) if held == generation => (offset, generation),
        _ => (0, 0),
    })
}

#[cfg(test)]
pub(crate) mod tests;
