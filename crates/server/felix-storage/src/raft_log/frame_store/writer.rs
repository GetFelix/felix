//! The append path of a [`FrameStore`]: building frames from records,
//! writing them, past a pending seal's ceiling if need be, and holding back
//! or pacing a leader whose log runs ahead of its disk.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use super::{FramePending, FrameStore, Inner};
use crate::disk_log::{FrameProducers, Refused, WriteClock};
use crate::log::{AppendRecord, FsyncMode, Index, Offset, RecordMark, UNKNOWN_WRITER, WrittenBy};
use crate::raft_log::entry_frame::{frame_from_record, frame_ref};
use crate::raft_log::frame_log::{FrameLog, Wrote, offset_after};
use crate::raft_log::store::{Appended, RaftStore};
use crate::segment::frame::{FrameRef, WriteFrame};
use crate::{StorageError, metrics_names};

/// The longest a write is held, from when it was queued, for a seal the
/// leader's appends have written past the ceiling for. Writes that go on
/// while the disk is that far behind only make the seal's flush longer: on
/// a slow disk it never finished, the kernel throttled every write instead,
/// and those stalls landed on the Raft core. Held off the core, the disk
/// catches up and heartbeats carry on. It is half a publish's default 5 s
/// quorum timeout, which runs from the same moment, so a held write still
/// has time to commit.
pub(super) const SEAL_HOLD: Duration = Duration::from_millis(2500);

/// The most an active segment may grow while a seal is pending before a
/// leader holds new writes until that seal settles, in multiples of
/// `segment_bytes`. Keeps a slow disk from turning an overdue seal into
/// gigabytes to flush (#3748).
pub(super) const HARD_CEILING_SEGMENTS: u64 = 4;

/// The least [`Pacing::limit`], so that with small segments a write under
/// `Periodic` does not wait for a sync each time.
const LIMIT_LEAST: u64 = 16 << 20;

/// The longest one sleep of a paced write. The wait is rechecked after
/// each, so a rate sample far too low cannot hold a write once a sync has
/// caught the log up.
pub(super) const ADMIT_STEP: Duration = Duration::from_millis(50);

/// How far behind its disk a leader's log must be, in time to sync the
/// backlog at the measured rate, before its writes are paced. A disk that
/// keeps up but is synced only every interval (`Periodic`) builds a backlog
/// in bytes that it clears in a moment; that is no reason to pace.
pub(super) const ADMIT_LAG: Duration = Duration::from_millis(500);

/// A paced write owing less than this goes at once and carries the debt to
/// the next: a timer cannot sleep that briefly, and the proposer drains
/// writes one at a time, so rounding each share up to a timer tick would
/// cap the drains and add latency on a disk that is barely behind.
pub(super) const ADMIT_LEAST: Duration = Duration::from_millis(2);

/// The least a sync must cover for the rate it shows to count: a small
/// sync's time is mostly the flush's fixed cost.
pub(super) const RATE_SAMPLE_BYTES: u64 = 1 << 20;

/// The clock of an append that leaves its caller's thread, and when it was
/// handed over.
pub(super) struct Submitted {
    clock: Arc<WriteClock>,
    at: std::time::Instant,
}

impl Submitted {
    fn at(clock: &Arc<WriteClock>, at: std::time::Instant) -> Self {
        Self {
            clock: Arc::clone(clock),
            at,
        }
    }

    /// The append is done and `wrote` of it was the file writes. The rest
    /// was a wait: for a thread, a lock or a seal.
    fn finish(self, wrote: Duration) {
        self.clock
            .add(self.at.elapsed().saturating_sub(wrote), wrote);
    }
}

/// What one pass of an append wrote.
pub(super) enum AppendStep {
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

/// How fast syncs make the log durable, and whether a leader's writes wait
/// for them: [`FrameStore::admit`]'s state.
pub(super) struct Pacing {
    /// Whether a leader may pace its writes. Not under `None`, which syncs
    /// only when asked.
    enabled: bool,
    /// Frame bytes appended since the open. A sync notes how far it covered
    /// in the durable mark.
    written: AtomicU64,
    /// The rate syncs make data durable, in bytes a second (`f64` bits),
    /// averaged; 0 until measured. Each sample is the bytes one sync covered
    /// over the time that sync took.
    rate: AtomicU64,
    /// The last sync that covered anything ended with at least as many
    /// bytes newly written as it covered: the disk is falling behind the
    /// log, not just an interval behind it.
    behind: AtomicBool,
    /// When the next admitted write may go, while pacing.
    admit_at: parking_lot::Mutex<Option<tokio::time::Instant>>,
    /// The backlog at which pacing starts, fixed by a test (0 when not).
    fixed_backlog: AtomicU64,
    /// [`FrameLog::overshoot_bytes`] as of the last append, so admission
    /// takes no lock on the log.
    overshoot: AtomicU64,
    /// The most a leader leaves unsynced before it holds writes: one
    /// segment. Waiting for a seal instead let two build up, the sealed one
    /// and the active one, and the hold then lasted the sync of both.
    limit: AtomicU64,
    /// A flush was asked for at half the limit and has neither begun nor
    /// turned out to have nothing to do.
    flush_asked: AtomicBool,
}

impl Pacing {
    pub(super) fn new(fsync_mode: FsyncMode, overshoot: u64, segment_bytes: u64) -> Self {
        Self {
            enabled: fsync_mode != FsyncMode::None,
            written: AtomicU64::new(0),
            rate: AtomicU64::new(0),
            behind: AtomicBool::new(false),
            admit_at: parking_lot::Mutex::new(None),
            fixed_backlog: AtomicU64::new(0),
            overshoot: AtomicU64::new(overshoot),
            limit: AtomicU64::new(segment_bytes.max(LIMIT_LEAST)),
            flush_asked: AtomicBool::new(false),
        }
    }

    /// Whether enough is unsynced to flush now rather than at the next
    /// tick, with `durable` bytes written as of the last sync. Half the
    /// limit, so a disk that keeps up never reaches the limit between ticks.
    pub(super) fn flush_due(&self, durable: u64) -> bool {
        self.enabled && self.unsynced(durable) >= self.limit.load(Ordering::Relaxed) / 2
    }

    /// Whether a leader holds its writes until what is written now is synced.
    fn over_limit(&self, durable: u64) -> bool {
        self.enabled && self.unsynced(durable) >= self.limit.load(Ordering::Relaxed)
    }

    fn unsynced(&self, durable: u64) -> u64 {
        self.written.load(Ordering::Relaxed).saturating_sub(durable)
    }

    /// True for the first caller since [`Self::flush_answered`].
    pub(super) fn ask_flush(&self) -> bool {
        !self.flush_asked.swap(true, Ordering::AcqRel)
    }

    /// A sync is about to take its point, or the flush asked for found its
    /// writes synced already: what is written later needs another.
    pub(super) fn flush_answered(&self) {
        self.flush_asked.store(false, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn set_limit(&self, bytes: u64) {
        self.limit.store(bytes, Ordering::Relaxed);
    }

    /// Count frame bytes just written.
    pub(super) fn note_written(&self, bytes: u64) {
        if bytes > 0 {
            self.written.fetch_add(bytes, Ordering::Release);
        }
    }

    /// Frame bytes appended since the open.
    pub(super) fn written(&self) -> u64 {
        self.written.load(Ordering::Acquire)
    }

    pub(super) fn set_overshoot(&self, overshoot: u64) {
        if self.overshoot.load(Ordering::Relaxed) != overshoot {
            self.overshoot.store(overshoot, Ordering::Relaxed);
        }
    }

    pub(super) fn rate(&self) -> f64 {
        f64::from_bits(self.rate.load(Ordering::Relaxed))
    }

    /// A sync that began with `began_at` bytes written made `covered` more
    /// durable in `took`. Folds it into the rate, timed over the sync alone
    /// so a disk that keeps up shows what it can take rather than what it
    /// was given, and notes whether writes outran it.
    pub(super) fn synced(&self, began_at: u64, covered: u64, took: Duration) {
        let secs = took.as_secs_f64();
        if covered >= RATE_SAMPLE_BYTES && secs > 0.0 {
            self.fold_rate(covered as f64 / secs);
        }
        if covered > 0 {
            let during = self.written().saturating_sub(began_at);
            self.behind.store(during >= covered, Ordering::Relaxed);
        }
    }

    fn fold_rate(&self, sample: f64) {
        let old = self.rate();
        let rate = if old == 0.0 {
            sample
        } else {
            (old * 3.0 + sample) / 4.0
        };
        self.rate.store(rate.to_bits(), Ordering::Relaxed);
    }

    /// Fix the rate and the backlog at which writes are paced.
    pub(super) fn fix(&self, rate_bytes_per_sec: f64, backlog: u64) {
        self.rate
            .store(rate_bytes_per_sec.to_bits(), Ordering::Relaxed);
        self.fixed_backlog.store(backlog, Ordering::Relaxed);
    }

    /// Whether a leader's writes are paced, with `durable` bytes written
    /// as of the last sync: the last sync fell behind the log, more than
    /// half the ceiling's overshoot is unsynced, and syncing it at the
    /// measured rate would take longer than [`ADMIT_LAG`]. A disk that
    /// keeps up is never paced, however much one interval leaves unsynced:
    /// pacing would cap writes at a rate that undercounts it. A seal then
    /// has about that much to flush, and the active segment grows about as
    /// much meanwhile, so it stays short of the ceiling. A test's fixed
    /// bound replaces both.
    pub(super) fn paced(&self, durable: u64) -> bool {
        if !self.enabled {
            return false;
        }
        let backlog = self.unsynced(durable);
        match self.fixed_backlog.load(Ordering::Relaxed) {
            0 => {
                self.behind.load(Ordering::Relaxed)
                    && backlog >= self.overshoot.load(Ordering::Relaxed) / 2
                    && backlog as f64 >= self.rate() * ADMIT_LAG.as_secs_f64()
            }
            fixed => backlog >= fixed,
        }
    }

    /// [`Self::paced`], at a rate syncs have measured.
    fn paces(&self, durable: u64) -> bool {
        self.paced(durable) && self.rate() > 0.0
    }

    /// How long a write of `bytes` should wait before it goes to the log.
    /// Zero while the backlog is under its bound. Each write reserves its
    /// share after the last one's, so concurrent writes are spread evenly.
    pub(super) fn admission(&self, bytes: u64, durable: u64) -> Duration {
        let rate = self.rate();
        let now = tokio::time::Instant::now();
        let mut at = self.admit_at.lock();
        if rate <= 0.0 || !self.paced(durable) {
            *at = None;
            return Duration::ZERO;
        }
        let next = at.map_or(now, |at| at.max(now)) + Duration::from_secs_f64(bytes as f64 / rate);
        *at = Some(next);
        next.saturating_duration_since(now)
    }

    /// Forget the reserved shares: the log caught up.
    pub(super) fn caught_up(&self) {
        *self.admit_at.lock() = None;
    }
}

/// The seal appends have gone past the ceiling for, and the proposer's hold
/// for it.
pub(super) struct Ceiling {
    /// [`SEAL_HOLD`], which a test may change (nanoseconds).
    hold: AtomicU64,
    /// The log's settled seal, as [`FrameLog::settled`] last said.
    settled: AtomicU64,
    /// The log's pending seal, as [`FrameLog::sealing`] last said, or
    /// `u64::MAX` when no seal is pending.
    sealing: AtomicU64,
    /// The active segment's size in bytes, as [`FrameLog::active_size_bytes`]
    /// last said. Updated before `sealing` so a reader observing a new seal
    /// after `sealing` (Acquire) sees the rolled active segment's size.
    active_bytes: AtomicU64,
    /// Hard cap on the active segment while a seal is pending.
    hard_limit: AtomicU64,
    /// The pending seal an append has written past the ceiling for, or
    /// `u64::MAX`. Later appends go past it inline until that seal settles:
    /// stopping each at the ceiling cost every one a flush request and a
    /// second trip to a blocking worker.
    passed: AtomicU64,
    /// Appends that stopped at the ceiling.
    #[cfg(test)]
    stops: AtomicU64,
    /// How long an append waits at the ceiling for the seal (nanoseconds),
    /// so a test that counts segments does not depend on how fast a sync is.
    #[cfg(test)]
    wait: AtomicU64,
}

impl Ceiling {
    pub(super) fn new(segment_bytes: u64) -> Self {
        Self {
            hold: AtomicU64::new(SEAL_HOLD.as_nanos() as u64),
            settled: AtomicU64::new(0),
            sealing: AtomicU64::new(u64::MAX),
            active_bytes: AtomicU64::new(0),
            hard_limit: AtomicU64::new(segment_bytes.saturating_mul(HARD_CEILING_SEGMENTS).max(1)),
            passed: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            stops: AtomicU64::new(0),
            #[cfg(test)]
            wait: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    pub(super) fn set_hold(&self, hold: Duration) {
        self.hold.store(hold.as_nanos() as u64, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn set_hard_limit(&self, bytes: u64) {
        self.hard_limit.store(bytes.max(1), Ordering::Relaxed);
    }

    /// A seal appends have written past the ceiling for that has not
    /// settled. Two atomic loads.
    pub(super) fn overdue(&self) -> Option<u64> {
        let passed = self.passed.load(Ordering::Acquire);
        (passed != u64::MAX && passed > self.settled.load(Ordering::Acquire)).then_some(passed)
    }

    /// A pending seal whose active segment has reached the hard ceiling.
    /// A leader waits for this seal to settle without the `SEAL_HOLD` cap.
    pub(super) fn over_hard_limit(&self) -> Option<u64> {
        let sealing = self.sealing.load(Ordering::Acquire);
        if sealing == u64::MAX || sealing <= self.settled.load(Ordering::Acquire) {
            return None;
        }
        (self.active_bytes.load(Ordering::Acquire) >= self.hard_limit.load(Ordering::Relaxed))
            .then_some(sealing)
    }

    /// How long after it was queued a write may be held for an overdue seal.
    pub(super) fn hold(&self) -> Duration {
        Duration::from_nanos(self.hold.load(Ordering::Relaxed))
    }

    /// Record the log's settled seal, pending seal, and active segment size.
    pub(super) fn note_log(&self, settled: u64, sealing: Option<u64>, active_bytes: u64) {
        self.active_bytes.store(active_bytes, Ordering::Release);
        self.sealing
            .store(sealing.unwrap_or(u64::MAX), Ordering::Release);
        self.settled.fetch_max(settled, Ordering::AcqRel);
    }

    /// Whether appends go past the ceiling for `sealing`, the log's pending
    /// seal.
    pub(super) fn is_passed(&self, sealing: Option<u64>) -> bool {
        sealing.is_some_and(|seal| seal == self.passed.load(Ordering::Acquire))
    }

    /// Let later appends past the ceiling for `seal` too.
    pub(super) fn pass(&self, seal: u64) {
        self.passed.store(seal, Ordering::Release);
    }

    #[cfg(test)]
    pub(super) fn note_stop(&self) {
        self.stops.fetch_add(1, Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn stops(&self) -> u64 {
        self.stops.load(Ordering::Relaxed)
    }
}

impl FrameStore {
    /// Wait, before a leader proposes `bytes` more, while its log is ahead of
    /// the disk: far enough ahead that syncing would take a while. Each write then
    /// waits its share, `bytes` over the rate syncs measured, so writes go
    /// at the disk's pace and each pays a little instead of a few paying a
    /// seal. Not on the Raft core, where a wait would hold up heartbeats.
    ///
    /// First, if the active segment has reached the hard ceiling
    /// (`HARD_CEILING_SEGMENTS` times `segment_bytes`) while a seal is still
    /// pending, the leader asks for a flush and waits past [`SEAL_HOLD`] until
    /// that seal settles (or the store stops), keeping a slow disk from
    /// turning one overdue seal into gigabytes to flush.
    ///
    /// Next the leader holds the write while a segment's worth is unsynced,
    /// until all that was written by then is synced, or while its appends
    /// are past a pending seal's ceiling, until that seal lands. Either hold
    /// ends [`SEAL_HOLD`] after the write was `queued`. Waiting for all of
    /// it, not just until the backlog is under the limit, makes few holds of
    /// a steady length rather than many that start again at once.
    ///
    /// Then, with `pace`, it paces. A group that is its own only voter has
    /// no heartbeats or quorum to protect and passes false: the hold alone
    /// keeps its log near its disk, and pacing spread a wait over most of
    /// its writes.
    pub async fn admit(&self, bytes: u64, queued: tokio::time::Instant, pace: bool) {
        let inner = &self.inner;
        let mut durable = inner.durable.bytes();
        if inner.pacing.flush_due(durable) && inner.pacing.ask_flush() {
            self.request_flush();
        }
        if let Some(seal) = inner.ceiling.over_hard_limit() {
            let began = tokio::time::Instant::now();
            self.request_flush();
            self.wait_settled(seal).await;
            metrics::histogram!(metrics_names::RAFT_LOG_ADMIT_WAIT_SECONDS)
                .record(began.elapsed().as_secs_f64());
            if inner.ceiling.over_hard_limit() == Some(seal) {
                return;
            }
            durable = inner.durable.bytes();
        }
        let overdue = inner.ceiling.overdue();
        // After a cut, bytes it dropped count as unsynced until the next
        // sync, but no sync is owed for them.
        let over_limit =
            inner.pacing.over_limit(durable) && !inner.durable.covers(self.tail_index_now());
        if overdue.is_some() || over_limit {
            let began = tokio::time::Instant::now();
            let written = inner.pacing.written();
            let until = queued + inner.ceiling.hold();
            let _ = tokio::time::timeout_at(until, async {
                if let Some(seal) = overdue {
                    self.wait_settled(seal).await;
                }
                if over_limit {
                    inner.durable.wait_for_bytes(written).await;
                }
            })
            .await;
            metrics::histogram!(metrics_names::RAFT_LOG_ADMIT_WAIT_SECONDS)
                .record(began.elapsed().as_secs_f64());
        }
        if !pace || !inner.pacing.paces(inner.durable.bytes()) {
            return;
        }
        let wait = inner.pacing.admission(bytes, inner.durable.bytes());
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
            if !inner.pacing.paced(inner.durable.bytes()) {
                inner.pacing.caught_up();
                break;
            }
        }
        metrics::histogram!(metrics_names::RAFT_LOG_ADMIT_WAIT_SECONDS)
            .record(began.elapsed().as_secs_f64());
    }

    /// Whether [`Self::admit`] has anything to do for a write now: flush
    /// early, hold it or pace it. A few atomic loads and no lock, for a
    /// caller to skip [`Self::admit`] on the common path.
    pub fn admission_due(&self) -> bool {
        let inner = &self.inner;
        let durable = inner.durable.bytes();
        inner.ceiling.over_hard_limit().is_some()
            || inner.ceiling.overdue().is_some()
            || inner.pacing.flush_due(durable)
            || inner.pacing.paces(durable)
    }

    /// The rate syncs have measured, in bytes a second; 0 until measured.
    pub fn sync_rate(&self) -> f64 {
        self.inner.pacing.rate()
    }

    /// Make appends wait at the ceiling for a pending seal, up to `wait`.
    #[cfg(test)]
    pub(crate) fn set_ceiling_wait_for_tests(&self, wait: Duration) {
        self.inner
            .ceiling
            .wait
            .store(wait.as_nanos() as u64, Ordering::Relaxed);
    }

    /// Set how long after it was queued a write is held for an overdue seal.
    #[cfg(test)]
    pub(crate) fn set_seal_hold_for_tests(&self, hold: Duration) {
        self.inner.ceiling.set_hold(hold);
    }

    /// Set the active segment size at which a pending seal blocks writes past
    /// `SEAL_HOLD`.
    #[cfg(test)]
    pub(crate) fn set_hard_ceiling_for_tests(&self, bytes: u64) {
        self.inner.ceiling.set_hard_limit(bytes);
    }

    /// Set how many unsynced bytes make [`Self::admit`] hold a write.
    #[cfg(test)]
    pub(crate) fn set_unsynced_limit_for_tests(&self, bytes: u64) {
        self.inner.pacing.set_limit(bytes);
    }

    /// Fix the sync rate and the backlog at which [`Self::admit`] paces.
    /// For tests, in this crate and outside.
    #[doc(hidden)]
    pub fn set_admission_for_tests(&self, rate_bytes_per_sec: f64, backlog: u64) {
        self.inner.pacing.fix(rate_bytes_per_sec, backlog);
    }
}

impl FrameStore {
    /// Append `records` at index `first`: on the caller's thread when the
    /// write is small and the locks are free, else on the blocking pool. It
    /// never waits for a pending seal: at the ceiling it writes on.
    pub(super) async fn append_at(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
        clock: Option<&Arc<WriteClock>>,
    ) -> Appended<FramePending> {
        let at = std::time::Instant::now();
        let inline_times = clock.map(|clock| (&**clock, at));
        let mut step = match self
            .inner
            .append_inline(first, records, writers, inline_times)
        {
            Ok(step) => step,
            Err((records, writers)) => {
                let inner = Arc::clone(&self.inner);
                let times = clock.map(|clock| Submitted::at(clock, at));
                felix_common::blocking::spawn(move || inner.append(first, records, writers, times))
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
                    self.inner.ceiling.note_stop();
                    // From here, so a wait for the seal counts as one.
                    let at = std::time::Instant::now();
                    let times = clock.map(|clock| Submitted::at(clock, at));
                    // The Raft core awaits this append, so it writes on past
                    // the ceiling rather than wait for the seal's flush. The
                    // leader's proposer holds new writes instead
                    // ([`FrameStore::admit`]).
                    self.request_flush();
                    #[cfg(test)]
                    let wait =
                        Duration::from_nanos(self.inner.ceiling.wait.load(Ordering::Relaxed));
                    #[cfg(not(test))]
                    let wait = Duration::ZERO;
                    // Polled at least once, so a seal that has landed counts.
                    let settled = tokio::time::timeout(wait, self.wait_settled(seal))
                        .await
                        .is_ok();
                    if !settled {
                        metrics::counter!(metrics_names::RAFT_LOG_CEILING_PASSED_TOTAL)
                            .increment(1);
                    }
                    let inner = Arc::clone(&self.inner);
                    step = felix_common::blocking::spawn(move || {
                        inner.append_rest(rest, records, holds_trim, !settled, times)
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
}

impl Inner {
    /// Sleep out [`FrameStore::delay_next_write`], once.
    #[cfg(any(test, feature = "fault-injection"))]
    fn stall_write(&self) {
        let delay = self.write_delay.swap(0, Ordering::AcqRel);
        if delay > 0 {
            std::thread::sleep(Duration::from_millis(delay));
        }
    }

    /// Count the records in frames just written, for the group-commit
    /// fan-in. Blanks, membership changes, trims and group writes hold none;
    /// a batch entry holds several.
    pub(super) fn note_records(&self, counts: impl Iterator<Item = u32>) {
        let records = counts.map(u64::from).sum::<u64>();
        self.records_written.fetch_add(records, Ordering::Release);
    }

    /// Count frame bytes just written. Called under `log`, so a sync that
    /// reads the count under it covers exactly that many.
    pub(super) fn note_bytes(&self, log: &mut FrameLog) {
        self.pacing.note_written(log.take_written());
    }

    /// Keep the reservation steps the last write left, for
    /// [`apply_extensions`] to run once the append is done.
    pub(super) fn note_extensions(&self, log: &mut FrameLog) {
        let due = log.take_extensions();
        if !due.is_empty() {
            self.extensions.lock().extend(due);
            self.extension_due.store(true, Ordering::Release);
        }
    }

    pub(super) fn append(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
        times: Option<Submitted>,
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
        let mut wrote = Duration::ZERO;
        let written = self.write_frames(&mut log, None, &frames, &records, &digests, &mut wrote);
        // Before the reply, so the caller reads its own write.
        if let Some(times) = times {
            times.finish(wrote);
        }
        match written {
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
    pub(super) fn append_inline(
        &self,
        first: Index,
        records: Vec<AppendRecord>,
        writers: WrittenBy,
        times: Option<(&WriteClock, std::time::Instant)>,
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
        let mut wrote = Duration::ZERO;
        let written = self.write_frames(
            &mut log,
            Some(producers),
            &frames,
            &records,
            &digests,
            &mut wrote,
        );
        self.inline.note_write(began.elapsed());
        if let Some((clock, submitted)) = times {
            clock.add(submitted.elapsed().saturating_sub(wrote), wrote);
        }
        #[cfg(test)]
        self.inline_appends.fetch_add(1, Ordering::Relaxed);
        Ok(match written {
            Ok(written) => Ok(written.step(&log, records)),
            Err((error, kept)) => Err(refusal(error, kept.then_some(records))),
        })
    }

    /// Write `frames`, made from `records`, at the log's next index. An
    /// error comes with whether the log is unchanged, in which case the
    /// caller gets the records back to retry. `wrote` gets the time the file
    /// writes took, without the locks after them.
    pub(super) fn write_frames(
        &self,
        log: &mut FrameLog,
        producers: Option<parking_lot::MutexGuard<'_, FrameProducers>>,
        frames: &[FrameRef<'_>],
        records: &[AppendRecord],
        digests: &[u64],
        wrote: &mut Duration,
    ) -> std::result::Result<Written, (StorageError, bool)> {
        let first = log.next_index();
        let sealing = log.sealing();
        let passed = self.ceiling.is_passed(sealing);
        let began = std::time::Instant::now();
        #[cfg(any(test, feature = "fault-injection"))]
        self.stall_write();
        let appended = if passed {
            log.append_past_ceiling(frames)
        } else {
            log.append_until_sealed(frames)
        };
        *wrote = began.elapsed();
        let wrote = match appended {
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
        self.note_records(frames[..done].iter().map(WriteFrame::count));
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
        // the rest of it poisons the log. Each record at its own entry's
        // base offset: past the marker an entry that holds none takes none.
        producers.unwrap_or_else(|| self.producers.lock()).observe(
            frames.iter().map(|frame| frame.base_offset),
            records,
            digests,
        );
        let holds_trim = records
            .iter()
            .any(|record| matches!(record.mark, RecordMark::Trim { .. }));
        if holds_trim {
            let mut head = self.head.lock();
            head.observe(first, records);
            self.apply_head(&mut head);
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
    /// With `past_ceiling`, the seal is still pending and every frame
    /// goes into the active segment, past the ceiling if need be.
    pub(super) fn append_rest(
        &self,
        mut rest: Vec<crate::segment::frame::Frame>,
        records: Vec<AppendRecord>,
        holds_trim: bool,
        past_ceiling: bool,
        times: Option<Submitted>,
    ) -> std::result::Result<AppendStep, Refused> {
        let mut took = Duration::ZERO;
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
                self.ceiling.pass(seal);
            }
            let began = std::time::Instant::now();
            let wrote = match past_ceiling {
                true => log.append_past_ceiling(&rest),
                false => log.append_until_sealed(&rest),
            };
            took = began.elapsed();
            let wrote = wrote?;
            let done = match wrote {
                Wrote::All => rest.len(),
                Wrote::Until { frames: done, .. } => done,
            };
            self.note_records(rest[..done].iter().map(crate::segment::frame::Frame::count));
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
        if let Some(times) = times {
            times.finish(took);
        }
        step.map_err(|error| {
            self.poison(format!("the rest of an append failed ({error})"));
            refusal(error, None)
        })
    }
}

/// The frames that hold `records` from index `first`, each at the base
/// offset and under the offset rule the one before it derives, borrowing
/// the records. `start` is the log's next offset and rule.
pub(super) fn frames<'a>(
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
pub(super) struct Written {
    /// The seal a ceiling made the rest wait for, and the rest.
    rest: Option<(u64, Vec<crate::segment::frame::Frame>)>,
    holds_trim: bool,
    rolled: bool,
}

impl Written {
    pub(super) fn step(self, log: &FrameLog, records: Vec<AppendRecord>) -> AppendStep {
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

/// Reserve the blocks appends left due, on the blocking pool, so an append
/// writes into reserved blocks without ever waiting on an fallocate. One
/// that has not run yet only means a write allocates as it goes. A close
/// waits for one in flight through `spare_build`, and none runs after.
pub(super) fn apply_extensions(inner: &Arc<Inner>) {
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
pub(super) fn is_refusal(error: &StorageError) -> bool {
    match error {
        StorageError::Unsupported(_) => true,
        StorageError::Io(err) => err.kind() == io::ErrorKind::InvalidData,
        _ => false,
    }
}

pub(super) fn refusal(error: StorageError, records: Option<Vec<AppendRecord>>) -> Refused {
    Refused { error, records }
}

#[cfg(test)]
mod tests;
