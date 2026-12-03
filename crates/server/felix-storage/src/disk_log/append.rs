//! The append path: assign offsets and write a batch, rolling the active
//! segment first when the batch will not fit.
//!
//! A roll can also start early, in the background, while the segment still has
//! room (`LogConfig::rollover_threshold_percent`). A background roll that fails
//! is terminal for the log: see [`RollState`]. The active segment's block
//! reservation grows in the background too, but a failed extension is not
//! terminal.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use super::segments::{RollOutcome, SegmentSet};
use super::{DiskLog, LogInner, PendingAppend, producers};
use crate::log::{AppendRecord, AppendResult, Offset, RecordMark, WrittenBy};
use crate::segment::SegmentWriter;
use crate::segment::reservation::Extension;
use crate::segment::writer::Stamps;
use crate::{CommitSequencer, CommitTurn, Result, StorageError, metrics_names};

/// The most record bytes an append writes on its caller's thread when the
/// append thread has nothing queued. Past this the write goes to the thread,
/// so a runtime worker never blocks for long on a `write` into the page cache.
const INLINE_APPEND_BYTES: usize = 128 * 1024;

/// An append write slower than this means the kernel is throttling the log's
/// writes, and the next ones would hold a runtime worker as long. A throttled
/// write stalls for tens of milliseconds or more; an unthrottled one takes
/// microseconds. Tests on a loaded machine see slow writes for other reasons,
/// so there it is out of reach and the test that needs it says so directly.
#[cfg(not(test))]
const SLOW_APPEND_WRITE: std::time::Duration = std::time::Duration::from_millis(10);
#[cfg(test)]
const SLOW_APPEND_WRITE: std::time::Duration = std::time::Duration::from_secs(60);

/// How long appends stay on the append thread after a slow write.
const INLINE_PAUSE: std::time::Duration = std::time::Duration::from_secs(1);

impl DiskLog {
    /// Roll if needed, then assign offsets and write the batch, if `condition`
    /// holds; `Err` with the log's tail, and nothing written, when it does
    /// not. With `order`, the batch's range is claimed there as soon as its
    /// offsets are assigned. `writers` names the generations a v9 segment
    /// stamps the records with.
    ///
    /// The work runs on the log's append thread, or for a small batch on a
    /// Raft log with nothing queued there, on the caller's thread within its
    /// first poll. A batch whose caller gives up before the thread starts on
    /// it is skipped. Once started it is
    /// written and kept whatever the caller does; a caller gone by then never
    /// hears its offsets, and its claim is released with the reply. So a
    /// caller with work to finish after the append must not be cancelled
    /// while it waits (see `cache::log_cache` and `counter_log`).
    pub(super) async fn write_batch(
        inner: Arc<LogInner>,
        records: Vec<AppendRecord>,
        condition: WriteIf,
        order: Option<&Arc<CommitSequencer>>,
        writers: WrittenBy,
    ) -> Result<std::result::Result<Written, Offset>> {
        Self::write_batch_keeping(inner, records, condition, order, writers, None)
            .await
            .map(|(written, _records)| written)
            .map_err(|refused| refused.error)
    }

    /// [`Self::write_batch`], handing the records back once they are
    /// written, when `condition` does not hold, and with an error whenever
    /// the batch is still in hand.
    pub(super) async fn write_batch_keeping(
        inner: Arc<LogInner>,
        records: Vec<AppendRecord>,
        condition: WriteIf,
        order: Option<&Arc<CommitSequencer>>,
        writers: WrittenBy,
        clock: Option<&Arc<WriteClock>>,
    ) -> std::result::Result<(std::result::Result<Written, Offset>, Vec<AppendRecord>), Refused>
    {
        let mut records = records;
        if records.is_empty() {
            return Err(Refused::with(StorageError::InvalidRange, records));
        }
        #[cfg(test)]
        if inner.fail_next_append.swap(false, Ordering::AcqRel) {
            return Err(Refused::with(
                StorageError::Io(std::io::Error::other("an injected append failure")),
                records,
            ));
        }
        if let Err(error) = inner.check_healthy() {
            return Err(Refused::with(error, records));
        }
        // Digested here rather than where they are observed, which is under
        // the `segments` write lock every other append waits on.
        let digests: Vec<u64> = if records.iter().any(|r| r.mark != RecordMark::None) {
            // Refused before the roll, which would otherwise move the log
            // onto v9 ahead of the fleet gate, and refused past the gate too:
            // replication cannot carry these kinds yet. A Raft log is v9
            // throughout: its membership entries are these records, its
            // producer batches are written as pieces, a conditional batch's
            // records are conditional pieces, and a consumer group's writes
            // are entries of its own.
            let raft_log = inner.config.raft_log;
            if records.iter().any(|r| {
                r.mark.needs_generation()
                    && !(raft_log
                        && matches!(
                            r.mark,
                            RecordMark::Membership
                                | RecordMark::Piece(_)
                                | RecordMark::CondPiece(_)
                                | RecordMark::Group
                        ))
            }) {
                return Err(Refused::with(
                    StorageError::Unsupported(
                        "membership, counter, batch piece, conditional piece and group records are not written yet",
                    ),
                    records,
                ));
            }
            records
                .iter()
                .map(|r| producers::marked_digest(r.mark, &r.payload))
                .collect()
        } else {
            Vec::new()
        };

        let appended = match Self::append_inline(
            &inner, &records, &digests, condition, order, &writers, clock,
        ) {
            Some(appended) => appended,
            None => {
                let (appended, kept) = Self::append_on_thread(
                    &inner, records, digests, condition, order, writers, clock,
                )
                .await?;
                records = kept;
                appended
            }
        };
        let appended = match appended {
            Ok(appended) => appended,
            Err(error) => return Err(Refused::with(error, records)),
        };
        let (written, prepare_roll, extension) = match appended {
            Ok(appended) => appended,
            Err(tail) => return Ok((Err(tail), records)),
        };
        if let Some(extension) = extension {
            Arc::clone(&inner).extend_reservation(extension);
        }
        // Retention's timer is what deletes the segments below a floor.
        // The batch is written by now, so a failure here is not the append's.
        if written.pending.holds_trim
            && !inner.config.retention_check_interval.is_zero()
            && let Err(err) = inner.start_retention()
        {
            tracing::warn!(shard = %inner.label, error = %err, "could not start deleting below the head floor");
        }

        // Start the replacement while the current segment still has room,
        // so the flushes it costs never land on an append. `Idle ->
        // Preparing` is a compare-exchange, which is what keeps exactly one
        // rollover in flight and leaves `Failed` terminal.
        if prepare_roll
            && inner
                .roll_state
                .compare_exchange(
                    RollState::Idle as u8,
                    RollState::Preparing as u8,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
        {
            let roller = Arc::clone(&inner);
            metrics::counter!(metrics_names::SEGMENT_ROLL_BACKGROUND_TOTAL).increment(1);
            let handle = tokio::spawn(async move {
                match Arc::clone(&roller).roll_in_background().await {
                    Ok(()) => roller
                        .roll_state
                        .store(RollState::Idle as u8, Ordering::Release),
                    Err(err) => {
                        // Terminal. A rollover fails on a failed fsync or a
                        // failed file creation, and both mean the log can no
                        // longer honour what it has already acknowledged.
                        // Retrying would just fail again, quietly, forever.
                        tracing::error!(
                            shard = %roller.label,
                            error = %err,
                            "background segment rollover failed; the log will reject further appends",
                        );
                        metrics::counter!(metrics_names::SEGMENT_ROLL_FAILED_TOTAL).increment(1);
                        // Usually already recorded, by the seal that failed.
                        // This covers a failure earlier in the rollover --
                        // building the replacement, or installing it.
                        roller.record_roll_failure(&err);
                    }
                }
            });
            // Replaces a handle only when the previous roll has finished,
            // because the compare-exchange above admits one at a time.
            *inner.roll_task.lock() = Some(handle);
        }

        Ok((Ok(written), records))
    }
}

impl DiskLog {
    /// The append on the calling thread, when the log's append thread has
    /// nothing queued or running and the batch is small: the hand-off and
    /// the reply would cost more than the write. `None` when it cannot run
    /// here without waiting, having changed nothing; the append thread then
    /// takes it.
    ///
    /// It holds the append thread's turn throughout, so it cannot pass a
    /// job, and a job submitted meanwhile waits for it. It runs to the end
    /// within one poll, so its caller cannot give up partway: like a job
    /// the thread had started, it is written and kept.
    fn append_inline(
        inner: &Arc<LogInner>,
        records: &[AppendRecord],
        digests: &[u64],
        condition: WriteIf,
        order: Option<&Arc<CommitSequencer>>,
        writers: &WrittenBy,
        clock: Option<&Arc<WriteClock>>,
    ) -> Option<Result<std::result::Result<Appended, Offset>>> {
        if !inner.may_append_inline(records) {
            return None;
        }
        let submitted = std::time::Instant::now();
        let _turn = inner.appender.try_inline()?;
        let began = std::time::Instant::now();
        let kept = inner.append_now(
            records,
            digests,
            condition,
            order,
            writers,
            &|| false,
            false,
        )?;
        if let Some(clock) = clock {
            clock.add(began.saturating_duration_since(submitted), began.elapsed());
        }
        #[cfg(test)]
        inner.inline_appends.fetch_add(1, Ordering::Relaxed);
        Some(kept.map(|kept| {
            kept.map(|kept| {
                if !kept.index.is_empty() {
                    let _appends = inner.append_lock.lock();
                    kept.index.write(kept.segment);
                }
                (kept.written, kept.prepare_roll, kept.extension)
            })
        }))
    }

    /// The append on the log's append thread, behind every job before it.
    async fn append_on_thread(
        inner: &Arc<LogInner>,
        records: Vec<AppendRecord>,
        digests: Vec<u64>,
        condition: WriteIf,
        order: Option<&Arc<CommitSequencer>>,
        writers: WrittenBy,
        clock: Option<&Arc<WriteClock>>,
    ) -> std::result::Result<
        (
            Result<std::result::Result<Appended, Offset>>,
            Vec<AppendRecord>,
        ),
        Refused,
    > {
        let appender = Arc::clone(inner);
        let order = order.cloned();
        let clock = clock.cloned();
        let submitted = std::time::Instant::now();
        let appended = inner
            .appender
            .run_then(
                // `gone` turns true once this future is dropped: a batch the
                // thread has not started on is then skipped.
                move |gone| {
                    let began = std::time::Instant::now();
                    let kept = appender
                        .append_now(
                            &records,
                            &digests,
                            condition,
                            order.as_ref(),
                            &writers,
                            gone,
                            true,
                        )
                        .expect("an append that may wait always runs");
                    // Before the reply, so the caller reads its own job.
                    if let Some(clock) = &clock {
                        clock.add(began.saturating_duration_since(submitted), began.elapsed());
                    }
                    let (reply, index) = match kept {
                        Ok(Ok(kept)) => (
                            Ok(Ok((kept.written, kept.prepare_roll, kept.extension))),
                            (!kept.index.is_empty())
                                .then(|| (kept.index, kept.segment, Arc::clone(&appender))),
                        ),
                        Ok(Err(tail)) => (Ok(Err(tail)), None),
                        Err(err) => (Err(err), None),
                    };
                    (Ok((reply, records, appender)), index)
                },
                // After the reply: a lone caller does not wait for the index
                // write.
                |index| {
                    if let Some((index, segment, inner)) = index {
                        let _appends = inner.append_lock.lock();
                        index.write(segment);
                    }
                },
            )
            .await
            .map_err(|err| Refused {
                error: StorageError::Io(err),
                records: None,
            })?;
        // Back here rather than dropped on the append thread, so neither the
        // batch's memory nor the log's reference count changes hands per
        // append.
        let (appended, records, appender) = appended;
        drop(appender);
        Ok((appended, records))
    }
}

/// A written batch, whether the segment has crossed the early-roll
/// threshold, and the reservation step it has earned.
type Appended = (Written, bool, Option<Extension>);

#[cfg(any(debug_assertions, test, feature = "fault-injection"))]
impl DiskLog {
    /// Append `records` at `generation` into a new v9 segment, the way a
    /// build past the v9 fleet gate will. Normal appends are refused from
    /// then on, since nothing else writes v9 yet. Not an API: tests use it to
    /// put membership and counter records in a log.
    #[doc(hidden)]
    pub async fn append_v9_for_tests(
        &self,
        records: &[AppendRecord],
        generation: u64,
    ) -> Result<AppendResult> {
        let inner = &self.inner;
        let (result, target) = {
            let _appends = inner.append_lock.lock();
            let mut segments = inner.segments.write();
            inner.sync_pending_seal()?;
            // Taken right after the roll, as an inline roll does, so it
            // covers only records already on the device.
            let mut snapshot = None;
            if segments.active().version() < crate::segment::format::GENERATION_VERSION {
                segments.roll_to(crate::segment::format::GENERATION_VERSION)?;
                inner.note_sealed_before(segments.active().id());
                snapshot = Some(inner.snapshot(&segments));
            }
            let (first_offset, last_offset) =
                segments.active_mut().append_at(records, Some(generation))?;
            let digests: Vec<u64> = records
                .iter()
                .map(|r| producers::marked_digest(r.mark, &r.payload))
                .collect();
            inner.observe_marks(first_offset, records, &digests);
            let target = segments.tail_offset();
            drop(segments);
            if let Some(snapshot) = snapshot {
                inner.store_snapshot(snapshot);
            }
            (
                AppendResult {
                    first_offset,
                    last_offset,
                },
                target,
            )
        };
        inner.ensure_durable(target).await?;
        Ok(result)
    }
}

/// Holds the roll slot for [`LogInner::fence_rolls`] and gives it back on drop.
pub(super) struct RollFence(Arc<LogInner>);

impl Drop for RollFence {
    fn drop(&mut self) {
        // Not a plain store: a failure recorded meanwhile stays terminal.
        let _ = self.0.roll_state.compare_exchange(
            RollState::Preparing as u8,
            RollState::Idle as u8,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }
}

/// A batch [`DiskLog::write_batch`] wrote, and its claim if it was asked for
/// one.
pub(super) struct Written {
    pub(super) pending: PendingAppend,
    pub(super) turn: Option<CommitTurn<'static>>,
}

impl Written {
    /// The batch and its claim, for a write that was given an order.
    pub(super) fn claimed(self) -> (PendingAppend, CommitTurn<'static>) {
        (self.pending, self.turn.expect("written with an order"))
    }
}

/// What [`LogInner::append_now`] kept: the batch, whether the segment has
/// crossed the early-roll threshold, the reservation step it has earned, and
/// index entries still to write.
struct Kept {
    written: Written,
    prepare_roll: bool,
    extension: Option<Extension>,
    index: crate::segment::index::UnwrittenEntries,
    segment: u64,
}

/// Where a test holds an append.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HoldAt {
    /// Just before the write.
    Write,
    /// After the batch is kept, before the caller hears of it.
    Reply,
    /// After an `OnCommit` append's durability wait, before its answer.
    Answer,
}

/// An append that failed, with its records when the caller can have them
/// back.
/// Nanoseconds since the first call, a clock an atomic can hold.
pub(super) fn since_start() -> u64 {
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let start = *START.get_or_init(std::time::Instant::now);
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

/// Where one caller's appends spent their time, summed over its batches:
/// waiting for the append thread to start each (behind earlier jobs, or
/// for a blocking-pool thread; next to nothing for one written inline), and
/// writing. Set inside the job, before
/// its reply, so it is the caller's own and never another job's.
#[derive(Debug, Default)]
pub(crate) struct WriteClock {
    started_after_us: std::sync::atomic::AtomicU64,
    wrote_us: std::sync::atomic::AtomicU64,
}

impl WriteClock {
    fn add(&self, started_after: std::time::Duration, wrote: std::time::Duration) {
        let micros =
            |took: std::time::Duration| u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
        self.started_after_us
            .fetch_add(micros(started_after), Ordering::Relaxed);
        self.wrote_us.fetch_add(micros(wrote), Ordering::Relaxed);
    }

    /// The summed wait to start, and the summed write.
    #[cfg_attr(not(feature = "raft"), allow(dead_code))]
    pub(crate) fn read(&self) -> (std::time::Duration, std::time::Duration) {
        let read = |us: &std::sync::atomic::AtomicU64| {
            std::time::Duration::from_micros(us.load(Ordering::Relaxed))
        };
        (read(&self.started_after_us), read(&self.wrote_us))
    }
}

pub(crate) struct Refused {
    pub(crate) error: StorageError,
    /// `None` once the records were lost with the append thread's reply.
    #[cfg_attr(not(feature = "raft"), allow(dead_code))]
    pub(crate) records: Option<Vec<AppendRecord>>,
}

impl Refused {
    fn with(error: StorageError, records: Vec<AppendRecord>) -> Self {
        Self {
            error,
            records: Some(records),
        }
    }
}

/// When [`DiskLog::write_batch`] may write.
#[derive(Debug, Clone, Copy)]
pub(super) enum WriteIf {
    Always,
    /// The batch is the rest of this producer batch, which must still be open
    /// at the tail.
    Continuing {
        producer_id: u64,
        sequence: u64,
    },
    /// The batch must start at exactly this offset.
    At(Offset),
    /// The batch is a switch seal's record: it must start at exactly
    /// `offset`, and the promise to the seal at `generation` must still hold.
    #[cfg(feature = "raft")]
    Sealing {
        offset: Offset,
        generation: u64,
    },
}

impl LogInner {
    /// The append itself, on the log's append thread: roll if the batch will
    /// not fit, then encode the batch and give it its place under `segments`,
    /// write it without that lock, and take it in under the lock again.
    /// `Err` with the tail when `condition` does not hold or the caller gave
    /// up before the thread got to it; otherwise the batch, and whether the
    /// segment has crossed the early-roll threshold.
    ///
    /// The tail is read under the same lock the condition was checked under,
    /// so a refusal reports the tail it was refused against.
    ///
    /// With `may_wait` false it runs only if every lock is free and the
    /// batch needs no roll, whose seal is an fsync: `None` otherwise, having
    /// changed nothing.
    #[expect(clippy::too_many_arguments)]
    fn append_now(
        &self,
        records: &[AppendRecord],
        digests: &[u64],
        condition: WriteIf,
        order: Option<&Arc<CommitSequencer>>,
        writers: &WrittenBy,
        gone: &dyn Fn() -> bool,
        may_wait: bool,
    ) -> Option<Result<std::result::Result<Kept, Offset>>> {
        let _appends = if may_wait {
            self.append_lock.lock()
        } else {
            self.append_lock.try_lock()?
        };
        if gone() {
            return Some(Ok(Err(self.segments.read().tail_offset())));
        }
        // A later generation is accepted under this lock, so none lands
        // between the promise check below and the record. Taken before
        // `segments`, which its other holders read.
        #[cfg(feature = "raft")]
        let _accepting = match condition {
            WriteIf::Sealing { .. } if may_wait => Some(self.replica_persisted.lock()),
            WriteIf::Sealing { .. } => Some(self.replica_persisted.try_lock()?),
            _ => None,
        };
        let segments = if may_wait {
            self.segments.write()
        } else {
            self.segments.try_write()?
        };
        if !may_wait && segments.would_roll_within(records, self.roll_pending()) {
            return None;
        }
        Some(self.append_locked(segments, records, digests, condition, order, writers))
    }

    /// [`Self::append_now`] once it holds its locks.
    fn append_locked<'a>(
        &'a self,
        mut segments: parking_lot::RwLockWriteGuard<'a, SegmentSet>,
        records: &[AppendRecord],
        digests: &[u64],
        condition: WriteIf,
        order: Option<&Arc<CommitSequencer>>,
        writers: &WrittenBy,
    ) -> Result<std::result::Result<Kept, Offset>> {
        if segments.would_roll_within(records, self.roll_pending()) {
            // A refused record must not leave the log on a newer version.
            // Without a roll, staging the batch refuses it.
            crate::segment::writer::check_sizes(records)?;
            let diag_began = std::time::Instant::now();
            self.before_inline_roll();
            self.sync_pending_seal()?;
            let diag_seal = diag_began.elapsed();
            let diag_roll = segments.roll_for(records);
            tracing::warn!(target: "diag", log = %self.label, pending_seal_ms = diag_seal.as_millis() as u64, total_ms = diag_began.elapsed().as_millis() as u64, "diag inline roll under the append lock");
            if let Err(err) = diag_roll {
                self.poison_after_writer_failure(&segments);
                // The index or the directory, which the writer does not own.
                return self.poison_on_sync_failure("a segment rollover", Err(err));
            }
            // `roll` sealed the retired segment, so the snapshot describes
            // only records already on the device.
            self.note_sealed_before(segments.active().id());
            let snapshot = self.snapshot(&segments);
            drop(segments);
            self.store_snapshot(snapshot);
            segments = self.segments.write();
        }
        let holds = match condition {
            WriteIf::Always => true,
            WriteIf::Continuing {
                producer_id,
                sequence,
            } => self.batch_open_at_tail(&segments, producer_id, sequence),
            WriteIf::At(offset) => segments.tail_offset() == offset,
            #[cfg(feature = "raft")]
            WriteIf::Sealing { offset, generation } => {
                segments.tail_offset() == offset && self.promises_seal(generation)
            }
        };
        if !holds {
            return Ok(Err(segments.tail_offset()));
        }
        segments.check_open()?;
        let stamps = self.stamps_for(segments.active(), writers, segments.tail_offset())?;
        let staged = segments.active_mut().stage_at(records, stamps)?;
        drop(segments);

        self.hold_append_at(HoldAt::Write);
        let writing = std::time::Instant::now();
        let wrote = staged.write();
        self.note_write(writing.elapsed());

        // Kept even if the caller has gone by now, as when the write ran in
        // its poll: cutting the batch back would free the preallocated blocks
        // past it, and a flush may already have covered it.
        let mut segments = self.segments.write();
        let segment = segments.active().id();
        let ((first_offset, last_offset), index) = match segments.active_mut().finish(staged, wrote)
        {
            Ok(finished) => finished,
            Err(err) => {
                // A failed rewind poisons the writer; the log must say so, or
                // a caller retrying a refused write would build on it.
                self.poison_after_writer_failure(&segments);
                return Err(err);
            }
        };
        self.observe_marks(first_offset, records, digests);
        self.records_written
            .fetch_add(records.len() as u64, Ordering::Relaxed);
        let durable_target = segments.tail_offset();
        let prepare_roll = segments.should_prepare_roll();
        let extension = segments.active_mut().reservation_due();
        self.start_writeback(segments.active());
        drop(segments);

        let pending = PendingAppend {
            result: AppendResult {
                first_offset,
                last_offset,
            },
            durable_target,
            // Only a marked batch can hold one, and `digests` is empty for
            // any other.
            holds_trim: !digests.is_empty() && records.iter().any(|r| r.mark.is_trim()),
        };
        let turn = order.map(|order| order.reserve_owned(first_offset, last_offset + 1));
        self.hold_append_at(HoldAt::Reply);
        Ok(Ok(Kept {
            written: Written { pending, turn },
            prepare_roll,
            extension,
            index,
            segment,
        }))
    }

    /// The generations a batch appended to `active` at `first` is stamped
    /// with: none before v9, and otherwise the ones that wrote it. A leader's
    /// is the generation it leads at ([`DiskLog::lead_at`]), and only while
    /// that is the one this log accepted and the newest in its history, with
    /// the batch at or past where the history says it starts. A newer
    /// accepted generation belongs to another leader; a history that does
    /// not yet hold the led one, or starts it past the batch, means the
    /// append was admitted before this leadership's start was recorded.
    /// Either way the stamp would disagree with the history, so the batch is
    /// refused. Never raised to the floor; the writer refuses a stamp below
    /// it. Read under the append lock.
    #[inline]
    fn stamps_for<'a>(
        &self,
        active: &SegmentWriter,
        writers: &'a WrittenBy,
        first: Offset,
    ) -> Result<Option<Stamps<'a>>> {
        if !active.holds_generations() {
            return Ok(None);
        }
        match writers {
            WrittenBy::Leader => {
                let led = self.led_generation.load(Ordering::Acquire).checked_sub(1);
                let accepted = self.accepted_generation.load(Ordering::Acquire);
                let Some(led) = led.filter(|led| *led == accepted) else {
                    return Err(StorageError::WriterUnknown(
                        "this log does not lead at the generation it accepted",
                    ));
                };
                let started =
                    self.epochs.lock().newest().is_some_and(|newest| {
                        newest.generation == led && newest.start_offset <= first
                    });
                if !started {
                    return Err(StorageError::WriterUnknown(
                        "this log has not recorded where the generation it leads at starts",
                    ));
                }
                Ok(Some(Stamps::All(led)))
            }
            WrittenBy::Writers(runs) => Ok(Some(Stamps::Runs(runs))),
            WrittenBy::Unknown => Err(StorageError::WriterUnknown(
                "the sender did not say which generations wrote the batch",
            )),
        }
    }

    /// Build the next segment and swap it in, with every fsync off the lock.
    ///
    /// Runs on a blocking thread. The segment lock is taken twice and held only
    /// for pointer work: once to install the replacement, once to record the
    /// retired segment as sealed. The two expensive halves — creating the new
    /// file and flushing the old one — happen with no lock held, so an append
    /// never queues behind a rollover's flushes.
    async fn roll_in_background(self: Arc<Self>) -> Result<()> {
        let inner = Arc::clone(&self);
        felix_common::blocking::spawn(move || {
            // The plan is copied out under a read lock; the segment is built
            // with no lock at all. Creating it fsyncs its header and its parent
            // directory, so by the time anything can be appended here it is
            // durable -- and holding a lock across those two flushes would stall
            // every append waiting on the write lock, which is the entire cost
            // this design exists to remove.
            let plan = { inner.segments.read().roll_plan() };
            let prepared = plan.build()?;

            let (retired, snapshot, active) = {
                let _appends = inner.append_lock.lock();
                let mut segments = inner.segments.write();
                match segments.commit_roll(prepared)? {
                    RollOutcome::Installed(retired) => {
                        // Published before the lock is released, so no flush can
                        // observe the new active segment without also seeing the
                        // retired one it has to cover.
                        *inner.pending_seal.lock() = Some(retired.sync_handle());
                        // As of the new segment's base: everything it covers
                        // is in segments that are sealed once this roll is.
                        let active = segments.active().id();
                        (retired, inner.snapshot(&segments), active)
                    }
                    // The tail moved past the offset this segment was built
                    // for. Delete it here — leaving it for recovery to clean up
                    // works, but only because recovery knows the rule.
                    RollOutcome::Stale(prepared) => {
                        drop(segments);
                        metrics::counter!(metrics_names::SEGMENT_ROLL_DISCARDED_TOTAL).increment(1);
                        return prepared.discard();
                    }
                }
            };

            inner
                .roll_state
                .store(RollState::Sealing as u8, Ordering::Release);

            // Flushed with no lock held. The segment is already listed as
            // sealed and readable — this only makes it durable.
            let mut retired = retired;
            match inner.seal_retired(&mut retired) {
                Ok(()) => {
                    // Only now: these records are on the device, so a flush no
                    // longer has to cover them.
                    *inner.pending_seal.lock() = None;
                    inner.note_sealed_before(active);
                    // Saved only once they are, so the snapshot never vouches
                    // for a batch a crash could still take away.
                    inner.store_snapshot(snapshot);
                    Ok::<(), StorageError>(())
                }
                Err(err) => {
                    // Order matters. `pending_seal` stays set and the failure is
                    // recorded before this task returns, so an `OnCommit` append
                    // already in flight cannot find a cleared `pending_seal`
                    // alongside a roll state that has not been marked failed
                    // yet, sync only the new segment, and acknowledge records
                    // that are still sitting in an unflushed retired one.
                    inner.record_roll_failure(&err);
                    Err(err)
                }
            }
        })
        .await
        .map_err(|err| StorageError::Io(std::io::Error::other(err)))?
    }

    /// Grow the active segment's block reservation on a blocking thread, so
    /// the append that earned it does not wait on the call. Best effort: a
    /// failure only means later writes allocate their own blocks, which the
    /// write path already handles down to a full disk.
    ///
    /// Not awaited by anyone, so it holds the log only weakly, and a close
    /// waits for it through `extending`: it must neither keep the directory
    /// locked after the last handle goes nor reserve after a close returns.
    /// Start writeback of the active segment once [`WRITEBACK_STEP_BYTES`]
    /// more of it are dirty.
    ///
    /// Without this a segment's dirty bytes wait for the next flush, and on
    /// a busy disk a flush falls seconds behind. The fsync that seals a full
    /// segment then writes most of it, and an inline roll runs that fsync
    /// under the append lock: on a Raft log, inside openraft's append, so the
    /// group stops for as long, on every member at once.
    ///
    /// One job per log at a time, on the log's own thread: never the blocking
    /// pool, where these would queue ahead of the flushes. The range stops at
    /// the last whole page, because an append into a page under writeback
    /// waits for it on a device that needs stable pages.
    fn start_writeback(&self, active: &SegmentWriter) {
        let page = crate::io::page_bytes();
        let through = active.size_bytes() / page * page;
        let mut at = self.written_back.lock();
        if at.0 != active.id() {
            *at = (active.id(), 0);
        }
        static STEP: std::sync::OnceLock<u64> = std::sync::OnceLock::new();
        let step = *STEP.get_or_init(|| {
            std::env::var("FELIX_DIAG_WRITEBACK_BYTES")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(WRITEBACK_STEP_BYTES)
        });
        if step == 0 {
            return;
        }
        if through < at.1 + step || self.writeback_running.swap(true, Ordering::AcqRel) {
            return;
        }
        let (from, file, running) = (
            at.1,
            active.sync_handle(),
            Arc::clone(&self.writeback_running),
        );
        let submitted = self.writeback.try_detached(move || {
            let t = std::time::Instant::now();
            crate::io::start_writeback(&file, from, through - from);
            if t.elapsed() >= std::time::Duration::from_millis(20) {
                tracing::warn!(target: "diag", took_ms = t.elapsed().as_millis() as u64, len = through - from, "diag slow writeback call");
            }
            running.store(false, Ordering::Release);
        });
        if submitted {
            at.1 = through;
        } else {
            self.writeback_running.store(false, Ordering::Release);
        }
    }

    /// How far writeback of the active segment has been started, once the
    /// job in flight, if any, has finished. For tests.
    #[cfg(test)]
    pub(super) fn written_back(&self) -> (crate::log::SegmentId, u64) {
        while self.writeback_running.load(Ordering::Acquire) {
            std::thread::yield_now();
        }
        *self.written_back.lock()
    }

    fn extend_reservation(self: Arc<Self>, extension: Extension) {
        let weak = Arc::downgrade(&self);
        drop(self);
        felix_common::blocking::spawn(move || {
            #[cfg(test)]
            {
                let hold = weak
                    .upgrade()
                    .and_then(|inner| inner.hold_next_extension.lock().take());
                if let Some(release) = hold {
                    let _ = release.recv();
                }
            }
            let Some(inner) = weak.upgrade() else {
                return;
            };
            let extending = inner.extending.read();
            if inner.segments.read().check_open().is_err() {
                #[cfg(test)]
                inner.extensions_done.fetch_add(1, Ordering::AcqRel);
                return;
            }
            #[cfg(test)]
            {
                let hold = inner.hold_extension_apply.lock().take();
                if let Some((parked, release)) = hold {
                    let _ = parked.send(());
                    let _ = release.recv();
                }
            }
            #[cfg(test)]
            let applied = if inner.fail_extensions.load(Ordering::Acquire) {
                Err(std::io::ErrorKind::StorageFull.into())
            } else {
                extension.apply()
            };
            #[cfg(not(test))]
            let applied = extension.apply();
            drop(extending);
            if let Err(err) = applied {
                tracing::warn!(
                    shard = %inner.label,
                    error = %err,
                    reserve_to = extension.to(),
                    "could not extend the active segment's block reservation; appends will allocate as they write",
                );
                metrics::counter!(metrics_names::SEGMENT_RESERVE_FAILED_TOTAL).increment(1);
            }
            #[cfg(test)]
            inner.extensions_done.fetch_add(1, Ordering::AcqRel);
        });
    }

    /// Seal the active segment now, off the append path, and return the
    /// active segment's base afterwards: every offset below it is in a sealed
    /// segment. Waits out a rollover already in flight rather than racing it.
    pub(super) async fn roll_now(self: Arc<Self>) -> Result<crate::log::Offset> {
        loop {
            self.check_healthy()?;
            match self.roll_state.compare_exchange(
                RollState::Idle as u8,
                RollState::Preparing as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(1)).await,
            }
        }
        // In its own task: a caller that stops waiting must not leave the roll
        // slot taken, or a failure before the seal unrecorded.
        let roller = Arc::clone(&self);
        tokio::spawn(async move {
            match Arc::clone(&roller).roll_in_background().await {
                Ok(()) => {
                    roller
                        .roll_state
                        .store(RollState::Idle as u8, Ordering::Release);
                    Ok(())
                }
                Err(err) => {
                    roller.record_roll_failure(&err);
                    Err(err)
                }
            }
        })
        .await
        .map_err(|err| StorageError::Io(std::io::Error::other(err)))??;
        Ok(self.segments.read().active().base_offset())
    }

    /// Wait out a background roll in flight and keep another from starting
    /// until the fence is dropped. Refused once the log has failed.
    ///
    /// For a truncation or reset: a roll's seal ends with `set_len` on the
    /// segment it retired, which would undo a cut into that segment or cut off
    /// what was appended after it. A failed roll's seal can still be running
    /// (a flush that fails to sync the retired segment marks the roll failed
    /// without stopping it), so a failed log is not cut at all.
    pub(super) async fn fence_rolls(self: &Arc<Self>) -> Result<RollFence> {
        loop {
            self.check_healthy()?;
            match self.roll_state.compare_exchange(
                RollState::Idle as u8,
                RollState::Preparing as u8,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(RollFence(Arc::clone(self))),
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(1)).await,
            }
        }
    }

    /// Whether a background rollover is between its start and its completion.
    fn roll_pending(&self) -> bool {
        matches!(
            RollState::from_u8(self.roll_state.load(Ordering::Acquire)),
            RollState::Preparing | RollState::Sealing
        )
    }

    /// Stretches an inline rollover to the length a real one's flushes take,
    /// which a temp-dir test does not otherwise reproduce, and marks the window
    /// so a test can see what the runtime managed to do during it.
    #[cfg(test)]
    fn before_inline_roll(&self) {
        let millis = self.slow_inline_roll_millis.load(Ordering::Acquire);
        if millis == 0 {
            return;
        }
        self.inline_roll_active.store(true, Ordering::Release);
        std::thread::sleep(std::time::Duration::from_millis(millis));
        self.inline_roll_active.store(false, Ordering::Release);
    }

    #[cfg(not(test))]
    #[inline]
    fn before_inline_roll(&self) {}

    /// Holds the next append at `at` while a test asks, and marks the window.
    /// Bounded, so a test whose runtime the hold stalls fails instead of
    /// hanging.
    #[cfg(test)]
    pub(super) fn hold_append_at(&self, at: HoldAt) {
        let release = {
            let mut hold = self.hold_next_append.lock();
            match hold.take() {
                Some((point, release)) if point == at => release,
                other => {
                    *hold = other;
                    return;
                }
            }
        };
        self.append_held.store(true, Ordering::Release);
        let _ = release.recv_timeout(std::time::Duration::from_secs(2));
        self.append_held.store(false, Ordering::Release);
    }

    #[cfg(not(test))]
    #[inline]
    pub(super) fn hold_append_at(&self, _at: HoldAt) {}

    /// Whether an append of `records` may be tried on its caller's thread.
    /// Hybrid logs keep the hand-off, as their flush capture does: running
    /// inline moves the simulator's schedule, and hybrid is frozen until it
    /// is removed. A test's held append must hold the append thread, never
    /// a runtime worker.
    fn may_append_inline(&self, records: &[AppendRecord]) -> bool {
        #[cfg(test)]
        if self.hold_next_append.lock().is_some() {
            return false;
        }
        self.config.raft_log
            && since_start() >= self.inline_paused_until.load(Ordering::Relaxed)
            && records
                .iter()
                .map(|r| r.payload.len() + r.headers.as_ref().map_or(0, |h| h.len()))
                .sum::<usize>()
                <= INLINE_APPEND_BYTES
    }

    /// Keep appends off the caller's thread for a while after a slow write:
    /// the size bound keeps an inline write short only while the kernel is
    /// not throttling the log.
    pub(super) fn note_write(&self, took: std::time::Duration) {
        if took > SLOW_APPEND_WRITE {
            let until = since_start()
                .saturating_add(u64::try_from(INLINE_PAUSE.as_nanos()).unwrap_or(u64::MAX));
            self.inline_paused_until.fetch_max(until, Ordering::Relaxed);
        }
    }

    /// Sync the segment a background roll retired but has not sealed yet.
    ///
    /// For an inline roll, which seals the active segment: without this the
    /// newer segment could reach the device whole while the older one's tail
    /// does not, and recovery cannot tell that from lost records.
    pub(super) fn sync_pending_seal(&self) -> Result<()> {
        let Some(retired) = self.pending_seal.lock().clone() else {
            return Ok(());
        };
        crate::io::sync_data(&retired).map_err(|err| {
            let err = StorageError::SyncFailed(err.to_string());
            self.record_roll_failure(&err);
            err
        })
    }

    /// Seal the retired segment, with a hook tests use to force a failure.
    fn seal_retired(&self, retired: &mut SegmentWriter) -> Result<()> {
        #[cfg(test)]
        {
            let hold = self.hold_next_seal.lock().take();
            if let Some(release) = hold {
                let _ = release.recv();
            }
        }
        #[cfg(test)]
        if self.fail_seal.load(Ordering::Acquire) {
            return Err(StorageError::SyncFailed(
                "injected seal failure".to_string(),
            ));
        }
        retired.seal().map(|_| ())
    }

    /// Record a failed rollover as terminal, and say why.
    pub(super) fn record_roll_failure(&self, err: &StorageError) {
        self.poison(format!("a background segment rollover failed ({err})"));
        self.roll_state
            .store(RollState::Failed as u8, Ordering::Release);
        // `Failed` alone stops the log, so it wakes waiters too.
        self.durability.wake();
    }

    /// Poison after a failed flush. Idempotent like [`Self::poison`].
    pub(super) fn record_flush_failure(&self, had_pending_seal: bool, err: &StorageError) {
        if had_pending_seal {
            self.record_roll_failure(err);
        } else {
            self.poison(format!("a flush failed ({err})"));
        }
    }

    /// Stop the log for good.
    ///
    /// Idempotent and first-writer-wins: the first failure is the interesting
    /// one, and a later flush failing for the same underlying reason should not
    /// overwrite it.
    pub(super) fn poison(&self, reason: String) {
        // First: a reopen that finds the log stopped must also find the
        // directory counted, whatever fails below.
        super::durable_mark::note_poisoned_dir(self.mark.dir());
        {
            let mut failure = self.failure.lock();
            if failure.is_some() {
                return;
            }
            tracing::error!(shard = %self.label, %reason, "log stopped; it will reject further appends");
            super::note_poisoned(&self.label, &reason, self.config.raft_log);
            *failure = Some(reason);
            super::ANY_POISONED.store(true, Ordering::Release);
        }
        // A flush will never move the bound now. Outside the failure lock,
        // which a woken waiter takes to check it.
        self.durability.wake();
        // A process crash from here on may have lost what this log
        // acknowledged, so the next start must not keep the storage id. On
        // every log's poison, not only the first: this one must not return
        // before the record says so. Forgetting twice writes nothing.
        crate::run_state::forget_watched(self.mark.dir());
        if let Err(err) = self.mark.record_poison(&self.config.fsync_mode) {
            tracing::warn!(
                shard = %self.label,
                error = %err,
                "could not record the poison; a restart in this boot may keep bytes the failed \
                 flush wrote"
            );
        }
    }

    /// Poison the log if a truncation or reset failed partway. Its segment,
    /// mark and epoch files may no longer agree with memory, and a failed
    /// fsync may have dropped pages a later one would then claim.
    pub(super) fn poison_after_rewind(&self, rewound: Result<()>) -> Result<()> {
        if let Err(err) = &rewound {
            self.poison(format!("a truncation or reset failed: {err}"));
        }
        rewound
    }

    /// Poison the log if the active writer has poisoned itself, which it does
    /// when one of its own syncs, or the rewind after a failed write, fails.
    pub(super) fn poison_after_writer_failure(&self, segments: &SegmentSet) {
        if segments.active().is_poisoned() {
            self.poison("a sync or rewind of the active segment failed".to_string());
        }
    }

    /// Whether a failure has stopped the log for good. Unlike
    /// [`Self::check_healthy`], a clean close does not count.
    pub(super) fn is_poisoned(&self) -> bool {
        self.failure.lock().is_some()
            || RollState::from_u8(self.roll_state.load(Ordering::Acquire)) == RollState::Failed
    }

    /// The terminal error, if one has been recorded.
    ///
    /// Checked on every path that either accepts new work or reports
    /// durability — not just at the entry to an append. A flush or rollover can
    /// fail while an append is already in flight, and that append must not be
    /// acknowledged on the strength of a flush that did not cover it.
    pub(super) fn check_healthy(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(StorageError::Closed(self.label.clone()));
        }
        self.check_not_poisoned()
    }

    /// Fails once [`DiskLog::close`] has finished. Only meaningful under
    /// `replica_persisted`, the lock `close` sets it under.
    pub(super) fn check_open(&self) -> Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(StorageError::Closed(self.label.clone()));
        }
        Ok(())
    }

    /// The answer for a write whose wait for `target` to be durable has
    /// ended. A close since then does not fail a write it left on disk: a
    /// reopen serves the record, and a client told otherwise would retry it
    /// into a duplicate. Only a write still short of `target` hears Closed.
    #[cfg(feature = "raft")]
    pub(super) fn check_synced(&self, target: Offset) -> Result<()> {
        if self.durability.durable_upto() >= target {
            self.check_not_poisoned()
        } else {
            self.check_healthy()
        }
    }

    /// Whether [`Self::check_synced`] has an answer for `target` yet.
    #[cfg(feature = "raft")]
    pub(super) fn synced_or_stopped(&self, target: Offset) -> bool {
        self.durability.durable_upto() >= target
            || self.is_poisoned()
            || self.closed.load(Ordering::Acquire)
    }

    /// [`Self::check_healthy`] without the closed check, for the state
    /// writes a closing log still makes, and for a write already durable.
    pub(super) fn check_not_poisoned(&self) -> Result<()> {
        if let Some(reason) = self.failure.lock().as_deref() {
            return Err(StorageError::Poisoned {
                shard: self.label.clone(),
                reason: reason.to_string(),
            });
        }
        // A fallback: `record_roll_failure` records the reason before it
        // sets `Failed`. A roll that panicked leaves `Preparing` or
        // `Sealing`, not `Failed`.
        if RollState::from_u8(self.roll_state.load(Ordering::Acquire)) == RollState::Failed {
            return Err(StorageError::Poisoned {
                shard: self.label.clone(),
                reason: "a background segment rollover failed".to_string(),
            });
        }
        Ok(())
    }

    /// Poison the log if `result` is a flush that failed. For the small
    /// state files (the vote, the replica set and state, the generation
    /// history, the snapshots): the file on disk may be the new one, the old
    /// one or neither, memory keeps the old value, and a retry could report
    /// success for pages the kernel dropped.
    pub(super) fn poison_on_sync_failure<T>(&self, what: &str, result: Result<T>) -> Result<T> {
        if let Err(err) = &result
            && err.is_sync_failure()
        {
            self.poison(format!("a flush of {what} failed ({err})"));
        }
        result
    }
}

/// Lifecycle of the background rollover.
///
/// Explicit rather than a boolean because the states are not symmetric: the
/// first two are recoverable and self-clearing, the last is terminal.
///
/// ```text
///   Idle ──► Preparing ──► Sealing ──► Idle
///              │              │
///              └──────────────┴──────► Failed  (terminal)
/// ```
///
/// * `Preparing` — building the replacement segment. Nothing is installed yet;
///   a crash here leaves an uninstalled segment that recovery discards.
/// * `Sealing` — the replacement is live and the retired segment is being
///   flushed. Reads already route across it, so a crash here loses nothing that
///   the fsync policy had promised.
/// * `Failed` — the retired segment could not be flushed. The log stops
///   accepting appends: a failed fsync means bytes that were reported durable
///   may not be, and continuing to append over that is worse than stopping.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(u8)]
pub(super) enum RollState {
    Idle = 0,
    Preparing = 1,
    Sealing = 2,
    Failed = 3,
}

impl RollState {
    pub(super) fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Preparing,
            2 => Self::Sealing,
            3 => Self::Failed,
            _ => Self::Idle,
        }
    }
}

/// Bytes written to the active segment between two starts of its writeback.
pub(super) const WRITEBACK_STEP_BYTES: u64 = 8 * 1024 * 1024;
