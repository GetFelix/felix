//! Durability policy: when written bytes are pushed to stable storage, and who
//! waits for it.
//!
//! The three `FsyncMode` variants differ only in *when* a flush is triggered:
//!
//! | mode                 | flush trigger                | acknowledged when          |
//! |----------------------|------------------------------|----------------------------|
//! | `None`               | segment seal, shutdown       | bytes reach the page cache |
//! | `Periodic{interval}` | background timer             | bytes reach the page cache |
//! | `OnCommit`           | the append itself            | bytes reach the device     |
//!
//! ## Group commit
//!
//! `OnCommit` is the expensive one, and the reason it is affordable at all is
//! group commit. An `fsync` flushes *the whole file*, not one caller's bytes — so
//! when N appends are in flight, one flush can satisfy all N. Every appender
//! contends for the same flush lock; the winner flushes, and the losers wake to
//! find their target already durable and return without flushing again. Under
//! concurrency the device sees one flush per round trip rather than one per
//! append, which is the difference between a few hundred and a few tens of
//! thousands of durable appends per second on the same hardware. The losers
//! also watch the durable bound while they wait, so one flush wakes all of
//! them together instead of handing the lock down the queue one by one.
//!
//! This is the same mechanism behind PostgreSQL's `commit_delay` group commit and
//! the WAL group-commit path in MySQL and RocksDB. `felix_storage_sync_batch_appends`
//! reports the fan-in actually achieved.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, MutexGuard, watch};

use super::sweeper::Registration;

use crate::Result;
use crate::log::{FsyncMode, Offset};
use crate::{StorageError, metrics_names};

/// A flush that reached a bounded retry limit without advancing. Only reachable
/// if a flush implementation reports less progress than it made, which would
/// otherwise spin.
const MAX_FLUSH_ATTEMPTS: usize = 8;

/// Tracks how much of the log is durable and coordinates who flushes.
#[derive(Debug)]
pub(super) struct Durability {
    mode: FsyncMode,
    /// Exclusive upper bound: every offset below this is on stable storage.
    /// A watch channel so waiters are woken by the flusher rather than polling.
    durable_tx: watch::Sender<Offset>,
    /// Held by whichever task is currently flushing. Everyone else queues here
    /// and finds the work already done when they get in.
    flush_lock: Mutex<()>,
    /// Flushes actually issued. One relaxed increment against a syscall that
    /// costs microseconds at best, so it is always on rather than behind a
    /// feature -- and it is the only machine-independent way to see group
    /// commit working. Wall-clock speedup cannot tell "the flushes coalesced"
    /// from "this machine could not put enough appends in flight to coalesce",
    /// which is how a CI runner with two cores reads as a regression.
    flushes: AtomicU64,
    /// Told, on the thread that moved it, each time the durable bound rises
    /// or a waiter is woken to look again. Set once, by a Raft log.
    #[cfg(feature = "raft")]
    progress: std::sync::OnceLock<Progress>,
}

/// What [`Durability`] tells of its progress.
#[cfg(feature = "raft")]
pub(super) struct Progress(pub(super) Box<dyn Fn() + Send + Sync>);

#[cfg(feature = "raft")]
impl std::fmt::Debug for Progress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Progress")
    }
}

impl Durability {
    /// `durable_upto` is the exclusive offset bound recovered from disk — every
    /// record already on disk at open time is by definition durable.
    pub(super) fn new(mode: FsyncMode, durable_upto: Offset) -> Self {
        Self {
            mode,
            durable_tx: watch::channel(durable_upto).0,
            flush_lock: Mutex::new(()),
            flushes: AtomicU64::new(0),
            #[cfg(feature = "raft")]
            progress: std::sync::OnceLock::new(),
        }
    }

    /// Have `progress` told of every rise and wake from here on. Only the
    /// first call takes; a later one returns false.
    #[cfg(feature = "raft")]
    pub(super) fn tell_progress(&self, progress: Progress) -> bool {
        self.progress.set(progress).is_ok()
    }

    fn told(&self) {
        #[cfg(feature = "raft")]
        if let Some(progress) = self.progress.get() {
            (progress.0)();
        }
    }

    /// Exclusive bound on durable offsets: everything below it survives a crash.
    pub(super) fn durable_upto(&self) -> Offset {
        *self.durable_tx.borrow()
    }

    /// How many flushes have actually been issued.
    ///
    /// The direct measure of group commit: N appends that coalesce produce far
    /// fewer than N flushes, whatever the machine's timing looks like.
    pub(super) fn flushes(&self) -> u64 {
        self.flushes.load(Ordering::Relaxed)
    }

    /// Whether an append must wait for a flush before it may be acknowledged.
    pub(super) fn acknowledges_before_sync(&self) -> bool {
        !matches!(self.mode, FsyncMode::OnCommit)
    }

    /// Block until every offset below `target` is durable.
    ///
    /// `flush` performs one device flush and returns the exclusive offset bound
    /// it made durable. It is called by at most one task at a time; concurrent
    /// callers wait on that single flush.
    pub(super) async fn ensure_durable<F, Fut>(&self, target: Offset, flush: F) -> Result<()>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Offset>>,
    {
        let mut receiver = self.durable_tx.subscribe();
        if *receiver.borrow_and_update() >= target {
            return Ok(());
        }

        self.flush_until(target, flush, &mut receiver).await
    }

    /// Wait, without flushing, until every offset below `target` is durable
    /// or `stopped` says no flush will get there.
    #[cfg(feature = "raft")]
    pub(super) async fn reached(&self, target: Offset, stopped: impl Fn() -> bool) {
        let mut receiver = self.durable_tx.subscribe();
        // The sender lives as long as `self`, so this cannot fail.
        let _ = receiver
            .wait_for(|durable| *durable >= target || stopped())
            .await;
    }

    /// Wake [`Self::reached`] waiters to look again, as after a poison.
    pub(super) fn wake(&self) {
        self.durable_tx.send_modify(|_| {});
        self.told();
    }

    /// Run an unconditional flush under the same lock used by group commit.
    pub(super) async fn force_flush<F, Fut>(&self, flush: F) -> Result<Offset>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Offset>>,
    {
        let _guard = self.flush_lock.lock().await;
        let durable_upto = flush().await?;
        self.note_durable(durable_upto);
        Ok(durable_upto)
    }

    /// Publish flush progress. Monotonic: a late report cannot walk it back.
    pub(super) fn note_durable(&self, durable_upto: Offset) {
        let rose = self.durable_tx.send_if_modified(|current| {
            if durable_upto > *current {
                *current = durable_upto;
                true
            } else {
                false
            }
        });
        if rose {
            self.told();
        }
    }

    /// Prevent flush progress from racing an operation that rewrites the log.
    pub(super) async fn lock_flushes(&self) -> MutexGuard<'_, ()> {
        self.flush_lock.lock().await
    }

    /// Lower the durable bound after truncation.
    ///
    /// The caller must hold [`Self::lock_flushes`] and the segment write lock,
    /// so no flush can publish stale progress and no append can observe the
    /// truncated tail before this reset.
    pub(super) fn reset_after_truncate(&self, durable_upto: Offset) {
        self.durable_tx.send_replace(durable_upto);
        self.told();
    }

    async fn flush_until<F, Fut>(
        &self,
        target: Offset,
        flush: F,
        receiver: &mut watch::Receiver<Offset>,
    ) -> Result<()>
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<Offset>>,
    {
        for _ in 0..MAX_FLUSH_ATTEMPTS {
            // Contend for the flusher role, and stop contending once someone
            // else's flush covers this target. Waiting only on the lock would
            // wake the covered waiters one at a time, each through the lock in
            // turn; the watch wakes them all at once.
            let guard = tokio::select! {
                biased;
                covered = async {
                    receiver.wait_for(|durable| *durable >= target).await.is_ok()
                } => {
                    if covered {
                        return Ok(());
                    }
                    self.flush_lock.lock().await
                }
                guard = self.flush_lock.lock() => guard,
            };
            if *receiver.borrow_and_update() >= target {
                // Someone else's flush already covered us — the group-commit
                // fast path, and by far the common case under load.
                drop(guard);
                return Ok(());
            }

            self.flushes.fetch_add(1, Ordering::Relaxed);
            let outcome = flush().await;
            // Published before the lock goes, so the next holder does not
            // flush again for what this one already made durable.
            if let Ok(durable_upto) = &outcome {
                self.note_durable(*durable_upto);
            }
            drop(guard);

            match outcome {
                Ok(durable_upto) => {
                    if durable_upto >= target {
                        return Ok(());
                    }
                }
                Err(err) => {
                    metrics::counter!(metrics_names::SYNC_FAILURES_TOTAL).increment(1);
                    return Err(err);
                }
            }
        }

        Err(StorageError::SyncFailed(format!(
            "flush did not reach offset {target} after {MAX_FLUSH_ATTEMPTS} attempts"
        )))
    }
}

/// Flushes a log on a timer for `FsyncMode::Periodic`.
///
/// An entry on the runtime's sweeper rather than a task of its own: see
/// `super::sweeper`. Graceful shutdown takes it off and flushes one last time
/// before the process exits.
pub(super) struct PeriodicSyncer {
    registration: Registration,
    flush: Arc<dyn Fn() -> FlushWork + Send + Sync>,
}

impl std::fmt::Debug for PeriodicSyncer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PeriodicSyncer")
            .field("registration", &self.registration)
            .finish_non_exhaustive()
    }
}

type FlushWork = std::pin::Pin<Box<dyn Future<Output = Result<Offset>> + Send>>;

struct FlushJob {
    pending: Box<dyn Fn() -> bool + Send + Sync>,
    flush: Arc<dyn Fn() -> FlushWork + Send + Sync>,
}

impl super::sweeper::Job for FlushJob {
    fn start(&self) -> Option<super::sweeper::Work> {
        if !(self.pending)() {
            return None;
        }
        let flush = (self.flush)();
        Some(Box::pin(async move {
            if let Err(err) = flush.await {
                metrics::counter!(metrics_names::SYNC_FAILURES_TOTAL).increment(1);
                tracing::error!(error = %err, "periodic log flush failed");
            }
        }))
    }
}

impl PeriodicSyncer {
    /// Run `flush` every `interval` until shutdown, on ticks where `pending`
    /// says there is something to flush. The ticks are aligned with every
    /// other periodic flush of the same interval on this runtime (see
    /// `super::sweeper`).
    ///
    /// `pending` runs on the sweeper's driver, so it must not wait on a lock;
    /// when it cannot tell, it should answer true and let `flush` decide.
    ///
    /// Fails rather than panics when there is no Tokio runtime: `Periodic` mode
    /// needs a timer, and a log opened outside a runtime would otherwise die at
    /// an unrelated call site with a message about reactors.
    ///
    /// Flush failures are logged and the next tick runs as usual. A failed
    /// fsync poisons the log (see `LogInner::poison`), so the ticks that follow
    /// skip flushing and appends report the error instead.
    pub(super) fn spawn<P, F, Fut>(interval: Duration, pending: P, flush: F) -> Result<Self>
    where
        P: Fn() -> bool + Send + Sync + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Offset>> + Send + 'static,
    {
        let flush: Arc<dyn Fn() -> FlushWork + Send + Sync> =
            Arc::new(move || Box::pin(flush()) as FlushWork);
        let job = FlushJob {
            pending: Box::new(pending),
            flush: Arc::clone(&flush),
        };
        let registration = Registration::register_aligned(interval, job).ok_or(
            StorageError::InvalidConfig(
                "FsyncMode::Periodic needs a Tokio runtime; open the log from async code or choose FsyncMode::None or OnCommit",
            ),
        )?;
        Ok(Self {
            registration,
            flush,
        })
    }

    /// Stop the timer, waiting out a tick in flight, then flush once more so
    /// a graceful stop loses nothing that a clean shutdown could have kept.
    pub(super) async fn shutdown(self) {
        self.registration.stop().await;
        if let Err(err) = (self.flush)().await {
            metrics::counter!(metrics_names::SYNC_FAILURES_TOTAL).increment(1);
            tracing::error!(error = %err, "final log flush failed");
        }
    }
}

/// Run `sync` every `interval`, aligned with every other periodic flush of
/// that interval on this runtime, until `done` says the log is gone or
/// stopped. For a Raft frame log, which keeps no handle to stop it by.
/// False outside a Tokio runtime.
#[cfg_attr(not(feature = "raft"), allow(dead_code))]
pub(crate) fn sync_aligned<D, F, Fut>(interval: Duration, done: D, sync: F) -> bool
where
    D: Fn() -> bool + Send + Sync + 'static,
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    struct SyncJob<D, F> {
        done: D,
        sync: F,
    }
    impl<D, F, Fut> super::sweeper::Job for SyncJob<D, F>
    where
        D: Fn() -> bool + Send + Sync + 'static,
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        fn start(&self) -> Option<super::sweeper::Work> {
            Some(Box::pin((self.sync)()))
        }
        fn finished(&self) -> bool {
            (self.done)()
        }
    }
    super::sweeper::detach_aligned(interval, SyncJob { done, sync })
}

#[cfg(test)]
mod tests;
