//! The second half of a publish: wait for durability and the batch's turn,
//! append it to the replay ring, fan it out.
//!
//! Once a batch has its offsets its records are on disk, and they will be
//! replicated and read back whether or not the caller is still waiting. So
//! this half runs to completion even when the caller's future is dropped: a
//! cancelled caller that skipped the ring and the fanout left a hole live
//! subscribers never heard about, and a resumed one found only on disk. A
//! [`Finisher`] dropped early hands what is left to a detached task, which
//! keeps the commit turn until it is done, so later batches still wait
//! behind this one.
//!
//! A batch past the committed mark of a `Quorum` stream stops after the
//! commit: it joins the stream's `CommitHold` in commit order, and
//! [`release`] appends and fans it out once the mark passes it. See
//! `stream/committed.rs`.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use felix_storage::log::LogRecord;
use felix_wire::SkipReason;

use super::{ClaimedDurable, ClaimedPublish, PublishOutcome};
use crate::broker::shards::StreamHandle;
use crate::commit::{CommitRecord, StateOp};
use crate::durable::StreamLog;
use crate::error::{BrokerError, Result};
use crate::stream::{
    DeliveryEnvelope, HeldBatch, HeldBytes, Pass, QueuedDelivery, StreamState, SubQueuePolicy,
    SubscriberEntry, TrimRecord,
};
use crate::telemetry::{t_histogram, t_now_if};
use crate::timings;

/// How often a release with batches still held looks at the bound without
/// being kicked.
const RELEASE_RECHECK: Duration = Duration::from_millis(250);

/// Everything left to do for one claimed batch, and how far it has got.
pub(super) struct Completion {
    handle: StreamHandle,
    payloads: Vec<Bytes>,
    publisher: Option<Bytes>,
    record_headers: Option<Arc<[Option<Bytes>]>>,
    timestamp_micros: Option<u64>,
    commit: Option<Arc<[StateOp]>>,
    /// A trim record. Its one record is applied to the ring in its turn
    /// instead of appended and fanned out.
    trim: Option<TrimRecord>,
    ring_applied: Option<tokio::sync::oneshot::Sender<()>>,
    /// Holds the commit turn until the batch is fanned out.
    durable: Option<ClaimedDurable>,
    sample: bool,
    log_capacity: usize,
    /// Set once the batch is in the ring: from then on only the fanout is
    /// left, and appending again would duplicate it.
    delivery: Option<Delivery>,
    /// Where a released batch's offsets start. A claimed batch reads them
    /// from its claim instead.
    released_at: Option<u64>,
    /// Offsets just below a released batch that hold no record, as its
    /// engine counted them.
    skipped_before: u64,
    /// Why those offsets hold no record.
    skip_reason: SkipReason,
}

/// A batch in the ring, part way through its fanout.
struct Delivery {
    senders: Arc<Vec<SubscriberEntry>>,
    envelope: DeliveryEnvelope,
    first_offset: Option<u64>,
    /// The next subscriber to hand it to.
    next: usize,
    /// Under `Block`, subscribers passed over because their queue was full,
    /// by index into `senders`. They are waited on once everyone with room
    /// has the batch.
    full: Vec<usize>,
    /// A full `DropNew` or `DropOld` subscriber catches up from the log
    /// instead of losing the batch. Only a pass over an engine's log sets it.
    catch_up: bool,
    sent: usize,
    closed: Vec<u64>,
}

impl Delivery {
    /// First and last offset, inclusive, and contiguous by construction: a
    /// batch consumes one run of offsets.
    fn offsets(&self) -> Option<(u64, u64)> {
        let item_count = self.envelope.len() as u64;
        self.first_offset
            .map(|first| (first, first + item_count - 1))
    }
}

impl Completion {
    pub(super) fn new(
        claimed: ClaimedPublish,
        ring_applied: Option<tokio::sync::oneshot::Sender<()>>,
        log_capacity: usize,
    ) -> Self {
        let ClaimedPublish {
            handle,
            payloads,
            publisher,
            record_headers,
            timestamp_micros,
            commit,
            trim,
            durable,
            sample,
        } = claimed;
        Self {
            handle,
            payloads,
            publisher,
            record_headers,
            timestamp_micros,
            commit,
            trim,
            ring_applied,
            durable,
            sample,
            log_capacity,
            delivery: None,
            released_at: None,
            skipped_before: 0,
            skip_reason: SkipReason::Removed,
        }
    }

    /// A committed batch the mark has passed, with only the ring append and
    /// the fanout left.
    fn released(handle: StreamHandle, batch: HeldBatch, log_capacity: usize) -> Self {
        Self {
            handle,
            payloads: batch.payloads,
            publisher: batch.publisher,
            record_headers: batch.record_headers,
            timestamp_micros: batch.timestamp_micros,
            commit: batch.commit,
            trim: batch.trim,
            ring_applied: batch.ring_applied,
            durable: None,
            sample: false,
            log_capacity,
            delivery: None,
            released_at: Some(batch.first_offset),
            skipped_before: batch.skipped_before,
            skip_reason: batch.skip_reason,
        }
    }

    /// Drive the batch to the end, from wherever it stopped. Safe to call
    /// again after a cancelled call: a stage already done is not redone.
    async fn run(&mut self) -> Result<PublishOutcome> {
        match self.settle().await? {
            Some(done) => Ok(done),
            None => self.deliver().await,
        }
    }

    /// Everything before the fanout. `Some` is the batch's whole outcome (it
    /// is empty, held or a trim); `None` means it is durable and in the ring,
    /// and only the fanout is left.
    async fn settle(&mut self) -> Result<Option<PublishOutcome>> {
        if self.payloads.is_empty() {
            return Ok(Some(PublishOutcome {
                subscribers: 0,
                offsets: None,
            }));
        }
        if self.delivery.is_none() {
            self.commit().await?;
            if let Some(held) = self.hold()? {
                return Ok(Some(held));
            }
            if let Some(trim) = self.trim {
                return self.apply_trim(trim).map(Some);
            }
            self.append()?;
        }
        Ok(None)
    }

    /// The outcome of a batch in the ring that no subscriber has yet.
    fn appended_outcome(&self) -> PublishOutcome {
        let delivery = self.delivery.as_ref().expect("appended");
        PublishOutcome {
            subscribers: 0,
            offsets: delivery.offsets(),
        }
    }

    /// Hold the batch back from readers if the stream's committed mark has
    /// not passed it. Runs under the commit turn, so batches join the hold in
    /// the order they take their offsets.
    ///
    /// The answer reports no subscribers: none has the batch yet.
    fn hold(&mut self) -> Result<Option<PublishOutcome>> {
        let Some(claimed) = self.durable.as_ref() else {
            return Ok(None);
        };
        let state = &self.handle.state;
        let first_offset = claimed.pending.first_offset();
        let end = first_offset + self.payloads.len() as u64;
        // A `Leader` stream with nothing held never asks for a bound unless
        // its shard is bounded at every level, so it costs an atomic load here.
        if !state.held.is_busy() && state.read_bound().covers(end) {
            return Ok(None);
        }
        // A reset discards the hold under the ring lock, so joining it is
        // checked against the turn under that lock too.
        let ring = state.log_state.lock();
        if !claimed.turn.is_current() {
            return Err(BrokerError::PublishSuperseded { first_offset });
        }
        let batch = HeldBatch {
            payloads: std::mem::take(&mut self.payloads),
            publisher: self.publisher.take(),
            record_headers: self.record_headers.take(),
            timestamp_micros: self.timestamp_micros,
            first_offset,
            commit: self.commit.take(),
            trim: self.trim,
            ring_applied: self.ring_applied.take(),
            skipped_before: 0,
            skip_reason: SkipReason::Removed,
            gap: false,
            gap_end: None,
            blanks: 0,
            refused: false,
        };
        let start = state.held.push(batch);
        drop(ring);
        if start {
            spawn_release(&self.handle);
        }
        Ok(Some(PublishOutcome {
            subscribers: 0,
            offsets: Some((first_offset, end - 1)),
        }))
    }

    /// Apply a trim record's floor to the ring in the record's turn. Nothing
    /// is fanned out: no reader is given a trim record.
    fn apply_trim(&mut self, trim: TrimRecord) -> Result<PublishOutcome> {
        let first_offset = self
            .durable
            .as_ref()
            .map(|claimed| claimed.pending.first_offset())
            .or(self.released_at)
            .expect("a trim is written to a log");
        let turn = self.durable.as_ref().map(|claimed| &claimed.turn);
        if !self.handle.state.apply_trim(first_offset, trim, turn) {
            return Err(BrokerError::PublishSuperseded { first_offset });
        }
        if let Some(applied) = self.ring_applied.take() {
            let _ = applied.send(());
        }
        Ok(PublishOutcome {
            subscribers: 0,
            offsets: Some((first_offset, first_offset)),
        })
    }

    /// [`Self::deliver`] for a batch read from an engine's log. Once a
    /// caller waits to lead the shard here, or a deposal waits to end the
    /// deposed term's subscribers, a `Block` subscriber still full is ended,
    /// with the batch counted as its drop, instead of waited on.
    ///
    /// A full `DropNew` or `DropOld` subscriber is not dropped from nor
    /// waited on: it reads what it missed from the log on a task of its
    /// own (see `catch_up`). A follower that lagged hands a whole backlog
    /// over at once, and a reader that keeps up with the stream should not
    /// lose records to that.
    async fn deliver_unless_led(&mut self) {
        if let Some(delivery) = self.delivery.as_mut() {
            delivery.catch_up = self.handle.state.subscriber_queue_policy != SubQueuePolicy::Block;
        }
        // Outside the race below: cut short at a budget check, the offer
        // would leave subscribers neither sent the batch nor counted full.
        self.offer().await;
        let state = Arc::clone(&self.handle.state);
        let wanted = state.lead_wanted.notified();
        tokio::pin!(wanted);
        wanted.as_mut().enable();
        let waiting = state.leads_wanted.load(Ordering::SeqCst) > 0;
        tokio::select! {
            biased;
            _ = self.deliver() => return,
            _ = async {
                if !waiting {
                    wanted.await;
                }
                // A queue that drains at once is not worth ending a reader for.
                tokio::time::sleep(FULL_GRACE).await;
            } => {}
        }
        let Some(delivery) = self.delivery.as_mut() else {
            return;
        };
        let mut ended = std::mem::take(&mut delivery.closed);
        for index in std::mem::take(&mut delivery.full) {
            let subscriber = &delivery.senders[index];
            record_drop(&state, subscriber, &delivery.envelope);
            ended.push(subscriber.id);
        }
        state.remove_subscribers(&ended);
    }

    /// Fan the batch out and settle what the fanout found.
    async fn deliver(&mut self) -> Result<PublishOutcome> {
        self.fan_out().await;
        let delivery = self.delivery.as_mut().expect("appended above");
        if !delivery.closed.is_empty() {
            delivery.closed.sort_unstable();
            delivery.closed.dedup();
            self.handle.state.remove_subscribers(&delivery.closed);
            delivery.closed.clear();
        }
        Ok(PublishOutcome {
            subscribers: delivery.sent,
            offsets: delivery.offsets(),
        })
    }

    /// Wait until the batch is durable and every earlier batch has gone
    /// through its fanout.
    async fn commit(&mut self) -> Result<()> {
        let (Some(claimed), Some(log)) = (&self.durable, &self.handle.state.durable) else {
            return Ok(());
        };
        log.commit(&claimed.pending).await?;
        // A reset while this batch waited (the shard went to a follower, or
        // its log was rebuilt) cleared the ring and the hold. Applying the
        // batch now would put records from the old log in front of readers.
        claimed
            .turn
            .wait()
            .await
            .map_err(|_| BrokerError::PublishSuperseded {
                first_offset: claimed.pending.first_offset(),
            })?;
        // `notify_waiters` here, unlike above: an offset reader registers
        // before it reads the tail, so it cannot miss this, and one that is not
        // waiting has nothing to be told.
        self.handle.state.appended.notify_waiters();
        if let Some(start) = claimed.durable_start {
            let durable_ns = start.elapsed().as_nanos() as u64;
            t_histogram!("broker_publish_durable_append_ns").record(durable_ns as f64);
        }
        Ok(())
    }

    /// Append to the in-memory ring so cursors can replay without touching
    /// disk. A durable stream pins the sequence numbers to the offsets the log
    /// assigned, so a cursor and a disk offset are the same value.
    fn append(&mut self) -> Result<()> {
        let append_start = t_now_if(self.sample);
        let first_offset = self
            .durable
            .as_ref()
            .map(|claimed| claimed.pending.first_offset())
            .or(self.released_at);
        let turn = self.durable.as_ref().map(|claimed| &claimed.turn);
        // `wait` passed, but a reset can still land before the ring lock.
        let (senders, skipped_before) = self
            .handle
            .state
            .append_batch_at(
                &self.payloads,
                first_offset,
                self.released_at
                    .map(|at| at.saturating_sub(self.skipped_before)),
                turn,
                self.log_capacity,
                self.commit.as_deref(),
                self.publisher.as_ref(),
                self.timestamp_micros,
                self.record_headers.as_deref(),
            )
            .ok_or(BrokerError::PublishSuperseded {
                first_offset: first_offset.unwrap_or_default(),
            })?;
        if let Some(stamped) = self.timestamp_micros {
            record_age("ring", stamped);
        }
        // The ring counts only records that are never delivered, a removal,
        // so a count from the engine keeps its own reason.
        let skipped_before = skipped_before.max(self.skipped_before);
        // A commit's state updates are in the view now.
        if let Some(applied) = self.ring_applied.take() {
            let _ = applied.send(());
        }
        if let Some(start) = append_start {
            let append_ns = start.elapsed().as_nanos() as u64;
            timings::record_append_ns(append_ns);
            t_histogram!("broker_publish_append_ns").record(append_ns as f64);
        }
        self.delivery = Some(Delivery {
            senders,
            // The offsets travel with the batch, so live delivery reports them
            // exactly as replay does.
            envelope: DeliveryEnvelope::published(
                &self.payloads,
                first_offset,
                (skipped_before, self.skip_reason),
                self.publisher.clone(),
                self.timestamp_micros,
                self.record_headers.clone(),
            ),
            first_offset,
            next: 0,
            full: Vec::new(),
            catch_up: false,
            sent: 0,
            closed: Vec::new(),
        });
        Ok(())
    }

    /// Hand the batch to every subscriber the ring append saw, starting from
    /// the first one not yet served. One envelope is shared by all of them.
    ///
    /// Under `Block` a full queue is skipped on the first pass and waited on
    /// after it, so a subscriber with room never waits behind a full one.
    async fn fan_out(&mut self) {
        let fanout_start = t_now_if(self.sample);
        self.offer().await;
        let stream_state = &self.handle.state;
        let delivery = self.delivery.as_mut().expect("appended before fanout");
        if !delivery.full.is_empty() {
            wait_for_full(stream_state, delivery).await;
        }
        if let Some(start) = fanout_start {
            let fanout_ns = start.elapsed().as_nanos() as u64;
            timings::record_enqueue_ns(fanout_ns);
            timings::record_fanout_ns(fanout_ns);
            t_histogram!("broker_publish_fanout_total_ns").record(fanout_ns as f64);
        }
    }

    /// Offer the batch once to every subscriber not yet offered it, in runs
    /// of [`OFFER_RUN`] with a coop budget check between them, so a stream
    /// with many subscribers does not hold its runtime thread for the whole
    /// pass. Cancelled at a check, it resumes where it stopped.
    async fn offer(&mut self) {
        loop {
            let delivery = self.delivery.as_mut().expect("appended before fanout");
            if delivery.next >= delivery.senders.len() {
                return;
            }
            offer_run(&self.handle.state, delivery);
            tokio::task::coop::consume_budget().await;
        }
    }
}

/// Subscribers offered a batch between two coop budget checks.
const OFFER_RUN: usize = 64;

/// Offer the batch to the next [`OFFER_RUN`] subscribers.
fn offer_run(stream_state: &Arc<StreamState>, delivery: &mut Delivery) {
    let item_count = delivery.envelope.len();
    let bytes = delivery.envelope.record_bytes();
    let end = delivery.senders.len().min(delivery.next + OFFER_RUN);
    // A run's depth is reserved in one step, and what was not sent is
    // given back after it: per-subscriber updates of these shared
    // counters put a contended atomic per subscriber on the fanout.
    // Settled before each budget check, so a cancel there leaks none.
    let reserved = (end - delivery.next) * item_count;
    stream_state.reserve_queue_depth(reserved);
    let sent_before = delivery.sent;
    while delivery.next < end {
        let subscriber = &delivery.senders[delivery.next];
        // Catching up, it reads this batch from the log itself.
        if !subscriber.catch_up.takes(delivery.first_offset) {
            delivery.next += 1;
            continue;
        }
        match stream_state.subscriber_queue_policy {
            SubQueuePolicy::Block => match subscriber.sender.try_reserve() {
                Ok(permit) => match subscriber.bytes.try_hold(bytes) {
                    Ok(held) => {
                        send(stream_state, permit, &delivery.envelope, held);
                        delivery.sent += item_count;
                    }
                    Err(_) => delivery.full.push(delivery.next),
                },
                Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                    delivery.full.push(delivery.next);
                }
                Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                    delivery.closed.push(subscriber.id);
                }
            },
            SubQueuePolicy::DropNew | SubQueuePolicy::DropOld => {
                match subscriber.sender.try_reserve() {
                    Ok(permit) => match subscriber.bytes.try_hold(bytes) {
                        Ok(held) => {
                            send(stream_state, permit, &delivery.envelope, held);
                            delivery.sent += item_count;
                        }
                        // Dropping the permit gives the entry back.
                        Err(_)
                            if delivery.catch_up
                                && catch_up::start(
                                    stream_state,
                                    subscriber,
                                    &delivery.envelope,
                                ) => {}
                        Err(bound) => {
                            metrics::counter!(
                                "felix_sub_queue_byte_dropped_total",
                                "bound" => bound.label()
                            )
                            .increment(item_count as u64);
                            record_drop(stream_state, subscriber, &delivery.envelope);
                        }
                    },
                    Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
                        if !(delivery.catch_up
                            && catch_up::start(stream_state, subscriber, &delivery.envelope))
                        {
                            record_drop(stream_state, subscriber, &delivery.envelope);
                        }
                    }
                    Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
                        delivery.closed.push(subscriber.id);
                    }
                }
            }
        }
        delivery.next += 1;
    }
    let sent = delivery.sent - sent_before;
    stream_state.settle_queue_depth(reserved - sent, sent, sent / item_count);
}

/// Wait on every subscriber `fan_out` found full at once, and queue the
/// batch for each as it gets room.
///
/// A subscriber leaves `full` only once it is served, so a resumed finisher
/// waits on just the ones still left.
async fn wait_for_full(stream_state: &StreamState, delivery: &mut Delivery) {
    let senders = Arc::clone(&delivery.senders);
    let item_count = delivery.envelope.len();
    let bytes = delivery.envelope.record_bytes();
    let mut waits: Vec<_> = delivery
        .full
        .iter()
        .map(|&index| {
            let subscriber = &senders[index];
            Box::pin(async move {
                let room = match subscriber.sender.reserve().await {
                    Ok(permit) => Some((permit, subscriber.bytes.hold(bytes).await)),
                    Err(_) => None,
                };
                (index, room)
            })
        })
        .collect();
    std::future::poll_fn(|cx| {
        waits.retain_mut(|wait| {
            let Poll::Ready((index, room)) = wait.as_mut().poll(cx) else {
                return true;
            };
            match room {
                Some((permit, held)) => {
                    enqueue(stream_state, permit, &delivery.envelope, held);
                    delivery.sent += item_count;
                }
                None => delivery.closed.push(senders[index].id),
            }
            delivery.full.retain(|&full| full != index);
            false
        });
        if waits.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;
}

fn enqueue(
    stream_state: &StreamState,
    permit: tokio::sync::mpsc::Permit<'_, QueuedDelivery>,
    envelope: &DeliveryEnvelope,
    held: HeldBytes,
) {
    stream_state.increment_queue_depth(envelope.len());
    send(stream_state, permit, envelope, held);
}

/// Queue the batch for one subscriber whose depth is already counted.
fn send(
    stream_state: &StreamState,
    permit: tokio::sync::mpsc::Permit<'_, QueuedDelivery>,
    envelope: &DeliveryEnvelope,
    held: HeldBytes,
) {
    permit.send(QueuedDelivery::new(
        envelope.clone(),
        Arc::clone(&stream_state.queued_items),
        held,
    ));
}

/// Count a batch the subscriber's queue had no room for, by entries or by
/// bytes. The lag note is what turns it into an offset gap the subscriber
/// can see.
fn record_drop(
    stream_state: &StreamState,
    subscriber: &SubscriberEntry,
    envelope: &DeliveryEnvelope,
) {
    let item_count = envelope.len() as u64;
    if let Some(base) = envelope.base_offset() {
        subscriber.lag.dropped(base);
    }
    subscriber.stats.dropped(item_count);
    metrics::counter!("felix_subscribe_dropped_total").increment(item_count);
    metrics::counter!("felix_sub_queue_dropped_total").increment(item_count);
    if matches!(
        stream_state.subscriber_queue_policy,
        SubQueuePolicy::DropOld
    ) {
        metrics::counter!("felix_sub_queue_drop_old_emulated_total").increment(item_count);
    }
}

/// Release `handle`'s held batches on the caller's task, as their one
/// release, once a batch handed to an engine joined the hold and
/// `CommitHold::push` said to start one.
/// Saves a task wake per publish when nothing else is held.
///
/// The caller must never drop this unfinished: the hold would stay marked
/// as releasing, and nothing after it would ever go out. A publish's
/// finishing future qualifies, since a dropped `ProposedPublish` hands it to
/// a task. After [`INLINE_PASSES`] passes, or when the bound does not cover
/// the front batch, the rest goes to a task, so a publisher's task does not
/// stay the release for every batch behind it. Under `Block` the release
/// always goes to a task, since a full subscriber could hold it for good.
pub(super) async fn release_inline(handle: &StreamHandle) {
    if handle.state.subscriber_queue_policy == SubQueuePolicy::Block {
        return spawn_release(handle);
    }
    #[cfg(test)]
    let passes = match handle.state.inline_passes.load(Ordering::Relaxed) {
        0 => INLINE_PASSES,
        passes => passes,
    };
    #[cfg(not(test))]
    let passes = INLINE_PASSES;
    release_passes(handle, Some(passes)).await;
}

/// Passes a release on a publisher's task makes before it hands the rest to
/// a task of its own.
const INLINE_PASSES: usize = 4;

/// Start releasing `handle`'s held batches on a task of their own.
///
/// Outside a runtime the process is going down and the batches are on disk
/// for whoever opens the log next.
pub(crate) fn spawn_release(handle: &StreamHandle) {
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let handle = handle.clone();
    runtime.spawn(async move { release_passes(&handle, None).await });
}

/// Append and fan out, in order, every held batch the bound covers, until
/// nothing is held. A kick wakes it; so does a recheck, since the bound can
/// move without one. With `inline` set, at most that many passes run here
/// and a wait is not waited out: a task takes over the release instead.
///
/// One per stream at a time (`CommitHold` sees to it), which is what keeps
/// released batches in offset order across subscribers and the ring. That
/// holds across a hand-over too: the hold stays marked as releasing, and the
/// task picks up from the queue.
async fn release_passes(handle: &StreamHandle, inline: Option<usize>) {
    let state = &handle.state;
    let log_capacity = state.held.log_capacity().unwrap_or(1);
    let mut passes = 0;
    loop {
        // Nothing queued: the pass below ends the release without a task.
        if inline.is_some_and(|most| passes >= most) && state.held.holds_any() {
            #[cfg(test)]
            state.release_handoffs.fetch_add(1, Ordering::Relaxed);
            return spawn_release(handle);
        }
        state.held.begin_pass();
        // With nothing queued no bound is needed. A batch pushed after the
        // look is not covered by `Refused`, and its push wakes the release.
        let bound = match state.held.holds_any() {
            true => state.read_bound(),
            false => crate::ReadBound::Refused,
        };
        let ready = match state.held.take_ready(bound) {
            Pass::Ready(ready) => ready,
            Pass::Done => return,
            Pass::Wait if inline.is_some() => return spawn_release(handle),
            Pass::Wait => {
                // A closed shard's held batches go nowhere; dropping them
                // ends this release on the next pass.
                if !state.active.load(Ordering::Acquire) {
                    state.held.discard();
                    continue;
                }
                let _ = tokio::time::timeout(RELEASE_RECHECK, state.held.woken()).await;
                continue;
            }
        };
        passes += 1;
        for batch in ready {
            let bytes = batch.bytes();
            release_one(handle, batch, log_capacity).await;
            state.held.released(bytes);
        }
    }
}

/// Append and fan out one batch a release took from the hold.
async fn release_one(handle: &StreamHandle, batch: HeldBatch, log_capacity: usize) {
    let state = &handle.state;
    if batch.refused {
        return;
    }
    if batch.gap {
        state.restart_ring(gap_end(state, batch.gap_end));
        return;
    }
    if batch.blanks > 0 {
        state.pass_blank(batch.first_offset, batch.blanks);
        return;
    }
    let mut completion = Completion::released(handle.clone(), batch, log_capacity);
    if let Some(trim) = completion.trim {
        let _ = completion.apply_trim(trim);
        return;
    }
    #[cfg(test)]
    state.stall_release.wait().await;
    let in_view = completion.ring_applied.is_some();
    // A released batch holds no turn. The append is refused only on an
    // engine's log, for a batch left to the pass over that log.
    if completion.append().is_ok() {
        // A commit's publisher waits for the append, maybe on this very
        // task: it is answered before the fanout, not after.
        if in_view {
            tokio::task::yield_now().await;
        }
        let _ = completion.deliver().await;
    }
}

/// How far a batch the engine gave up on moves the stream's sequence.
///
/// On an engine's log its offsets may be cut, and the next leader may commit
/// other records there. So the sequence moves only over what is committed,
/// and not at all on a broker that no longer leads, whose pass then
/// delivers whatever commits at those offsets.
fn gap_end(state: &StreamState, written_end: Option<u64>) -> Option<u64> {
    if !state.engine_log {
        return written_end;
    }
    if !state.leads_engine_log.load(Ordering::Acquire) {
        return None;
    }
    match state.read_bound() {
        crate::ReadBound::Committed(bound) => written_end.map(|end| end.min(bound)),
        crate::ReadBound::Unbounded => written_end,
        crate::ReadBound::Settling | crate::ReadBound::Refused => None,
    }
}

/// What a pass over an engine's log found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogDelivery {
    /// Every committed record has been delivered, or this broker leads the
    /// shard and its publishers' batches deliver them.
    CaughtUp,
    /// Nothing could be read yet: the engine cannot say what is committed,
    /// or batches from a term this broker led are still settling. Ask again.
    Waiting,
}

/// How long a pass waits on a full `Block` subscriber once a term wants
/// to open, before ending it.
const FULL_GRACE: Duration = Duration::from_millis(50);

/// How much of the log one read of a pass takes.
const LOG_PAGE_BYTES: usize = 1 << 20;

/// Append and fan out, in offset order, the records of an engine's log
/// between the stream's sequence and what the engine says is committed.
/// This is how a broker that does not lead the shard serves its subscribers.
///
/// Never past the read bound: entries above it may be cut by a later leader,
/// and a record delivered cannot be taken back. Records a publish wrote
/// together (contiguous, one append time) go out as one batch, with the
/// offsets below it that hold no record reported as skipped, as the leader
/// reports them.
///
/// The caller holds the stream's `log_pass`.
/// Test for #3907 only: how old a batch is at each stage, from the leader's
/// stamp. The brokers share one clock in the benchmark.
fn record_age(stage: &'static str, stamped: u64) {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_micros() as u64);
    metrics::histogram!("felix_test_age_us", "stage" => stage)
        .record(now.saturating_sub(stamped) as f64);
}

fn now_micros() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| since.as_micros() as u64)
}

pub(crate) async fn deliver_from_log(handle: &StreamHandle) -> Result<LogDelivery> {
    let state = &handle.state;
    let Some(log) = state.durable.as_ref().filter(|_| state.engine_log) else {
        return Ok(LogDelivery::CaughtUp);
    };
    if !state.active.load(Ordering::Acquire) || state.leads_engine_log.load(Ordering::Acquire) {
        return Ok(LogDelivery::CaughtUp);
    }
    // Batches handed over while this broker led are released in their own
    // order first. Reading under them would deliver their records twice.
    // A settling batch joins the hold before it leaves the order, so the
    // order is checked first: idle, then not busy, means nothing is between.
    if !state.proposals.is_idle() || state.held.is_busy() {
        return Ok(LogDelivery::Waiting);
    }
    let crate::ReadBound::Committed(bound) = state.read_bound() else {
        return Ok(LogDelivery::Waiting);
    };
    let pass_start = now_micros();
    let tail = log.tail_offset().await?;
    let tail_read = now_micros();
    metrics::histogram!("felix_test_uncommitted_records").record(tail.saturating_sub(bound) as f64);
    let bound = bound.min(tail);
    let log_capacity = state.held.log_capacity().unwrap_or(1);
    let mut next = state.tail_seq();
    // The member was sent a snapshot: the records below the log's base are
    // not here to deliver. Readers are ended and resume where they stood,
    // on a broker that holds them.
    let base = log.readable_base();
    // The hold is idle (checked above), so `advance_to` discards nothing.
    if next < base && base <= bound {
        state.advance_to(base, || crate::broker::shard_logs::accepted_leader(state));
        next = state.tail_seq();
    }
    // With nobody subscribed the ring is a cache of the tail that nothing
    // reads, so the sequence moves to the bound and the log is not read. A
    // subscriber registers under the ring lock this takes, so it either joins
    // above the jump and reads below it from the log, or stops the jump.
    let far = bound.saturating_sub(next) > log_capacity as u64;
    if state.jump_unwatched(bound, far) {
        return Ok(LogDelivery::CaughtUp);
    }
    // A jump left out of `generation_start_run` the records just below `next`
    // that hold no event, so the first batch counts them from the log. The
    // mark stays until a batch carries the count: a pass whose bound covers
    // only entries holding no record (a new term's blank, a membership
    // change) delivers nothing, and the next pass must count from the log
    // again.
    let mut skip_from = next;
    let mut jumped = next < bound && state.jumped();
    if jumped {
        skip_from = log.event_end(0, next).await?;
    }
    while next < bound {
        #[cfg(test)]
        state.pass_reads.fetch_add(1, Ordering::Relaxed);
        let page: Vec<LogRecord> = log
            .read_data_from(next, LOG_PAGE_BYTES)
            .await?
            .into_iter()
            .take_while(|record| record.offset < bound)
            .collect();
        if page.is_empty() {
            break;
        }
        let page_read = now_micros();
        metrics::histogram!("felix_test_page_records").record(page.len() as f64);
        if let Some(first) = page.first() {
            let stamped = first.timestamp_micros;
            for (stage, at) in [
                ("pass_start", pass_start),
                ("tail", tail_read),
                ("read", page_read),
            ] {
                metrics::histogram!("felix_test_age_us", "stage" => stage)
                    .record(at.saturating_sub(stamped) as f64);
            }
        }
        for LogBatch { batch, is_commit } in group_records(log, page, &mut skip_from) {
            let stamped = batch.timestamp_micros;
            // Committed, so it cannot be cut: a trim may rely on it.
            if is_commit {
                state.commits.seen.store(true, Ordering::Release);
            }
            next = batch.first_offset + batch.payloads.len() as u64;
            let mut completion = Completion::released(handle.clone(), batch, log_capacity);
            if completion.append().is_ok() {
                if std::mem::take(&mut jumped) {
                    state.clear_jumped();
                }
                #[cfg(test)]
                state.stall_pass_offer.wait().await;
                completion.deliver_unless_led().await;
                if let Some(stamped) = stamped {
                    record_age("delivered", stamped);
                }
            }
        }
    }
    Ok(LogDelivery::CaughtUp)
}

/// A run of records one publish wrote, as a pass or a catch-up hands it to
/// readers.
struct LogBatch {
    batch: HeldBatch,
    is_commit: bool,
}

/// Group a page of an engine's log into the batches their publishes wrote:
/// contiguous records with one append time and one publisher. A commit is a
/// batch of its own, its event going to readers (one that does not decode
/// goes out as it is, as `client_record` returns it). Each batch reports the
/// offsets from `skip_from` up to it as holding no record, with the reason
/// `log` gives for them, and `skip_from` ends past the last.
fn group_records(log: &StreamLog, page: Vec<LogRecord>, skip_from: &mut u64) -> Vec<LogBatch> {
    let mut batches = Vec::new();
    let mut records = page.into_iter().peekable();
    while let Some(first) = records.next() {
        let timestamp_micros = first.timestamp_micros;
        let mut headers = vec![first.headers.map(|headers| *headers)];
        let is_commit = first.mark.is_commit();
        let decoded = is_commit
            .then(|| CommitRecord::decode(&first.payload).ok())
            .flatten();
        let (payload, commit) = match decoded {
            Some(record) => (record.event, Some(Arc::from(record.ops))),
            None => (first.payload, None),
        };
        let mut batch = HeldBatch {
            payloads: vec![payload],
            publisher: first.publisher,
            record_headers: None,
            timestamp_micros: Some(timestamp_micros),
            first_offset: first.offset,
            commit,
            trim: None,
            ring_applied: None,
            skipped_before: first.offset.saturating_sub(*skip_from),
            skip_reason: log.skip_reason(*skip_from..first.offset),
            gap: false,
            gap_end: None,
            blanks: 0,
            refused: false,
        };
        let mut next = first.offset + 1;
        // A batch names one publisher, so a record of another starts the
        // next. A commit's state updates apply at its batch's first offset.
        while let Some(more) = records.next_if(|more| {
            !is_commit
                && !more.mark.is_commit()
                && more.offset == next
                && more.timestamp_micros == timestamp_micros
                && more.publisher == batch.publisher
        }) {
            batch.payloads.push(more.payload);
            headers.push(more.headers.map(|headers| *headers));
            next += 1;
        }
        if headers.iter().any(Option::is_some) {
            batch.record_headers = Some(headers.into());
        }
        *skip_from = next;
        batches.push(LogBatch { batch, is_commit });
    }
    batches
}

/// Holds a [`Completion`] while its caller drives it, and finishes it on a
/// detached task if the caller is dropped first.
pub(super) struct Finisher(Option<Completion>);

impl Finisher {
    pub(super) fn new(completion: Completion) -> Self {
        Self(Some(completion))
    }

    pub(super) async fn run(mut self) -> Result<PublishOutcome> {
        let completion = self.0.as_mut().expect("armed until run");
        let outcome = completion.run().await;
        // Finished, or failed before anything reached the ring: a failed
        // commit leaves nothing to apply, and what reached the disk is found
        // by the next reader of the log.
        self.0 = None;
        outcome
    }

    /// [`Self::run`], telling `answer` the outcome once the batch is durable
    /// and in the ring, before the fanout rather than after it. The outcome
    /// counts no subscribers.
    ///
    /// Under `Block` the answer still follows the fanout: that policy is the
    /// promise that a publisher waits for every subscriber's queue.
    pub(super) async fn run_answering(mut self, answer: impl FnOnce(Result<PublishOutcome>)) {
        let completion = self.0.as_mut().expect("armed until run");
        if completion.handle.state.subscriber_queue_policy == SubQueuePolicy::Block {
            let outcome = completion.run().await;
            self.0 = None;
            return answer(outcome);
        }
        match completion.settle().await {
            Ok(None) => answer(Ok(completion.appended_outcome())),
            Ok(Some(outcome)) => {
                self.0 = None;
                return answer(Ok(outcome));
            }
            Err(err) => {
                self.0 = None;
                return answer(Err(err));
            }
        }
        // Dropped from here on, the fanout finishes on a task of its own.
        let _ = completion.deliver().await;
        self.0 = None;
    }
}

impl Drop for Finisher {
    fn drop(&mut self) {
        let Some(mut completion) = self.0.take() else {
            return;
        };
        // No runtime means the process is going down; the records are on disk
        // for whoever opens the log next.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        runtime.spawn(async move {
            let _ = completion.run().await;
        });
    }
}

mod catch_up;
#[cfg(test)]
mod tests;
