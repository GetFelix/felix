//! Subscriber-facing handles: the receiver half plus the guard that
//! unregisters the subscriber from its stream on drop.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use bytes::Bytes;
use tokio::sync::mpsc;

use super::budget::HeldBytes;
use super::delivery::{DeliveryEnvelope, QueuedDelivery};
use super::state::StreamState;
use super::stats::{SubscriberOwner, SubscriberStats};
use crate::handoff::{FeedEnd, ShardMoved};

/// Receiver wrapper that keeps the unsubscribe guard alive for the receiver lifetime.
#[derive(Debug)]
pub struct Subscription {
    pub(crate) receiver: SubscriptionReceiver,
    pub(crate) guard: SubscriptionGuard,
    pub(crate) pending: VecDeque<Bytes>,
    /// Live records below this offset are dropped.
    ///
    /// A publish claims its disk offsets before the record reaches the replay
    /// ring, so a cursor taken from the durable tail can name an offset the ring
    /// has not seen. Registering there yields an empty backlog and then delivers
    /// that in-flight record *live*, below the position the caller was told to
    /// resume from -- one record seen twice by anyone resuming from a
    /// checkpoint.
    ///
    /// The backlog cannot be widened to include it (it is not in the ring yet)
    /// and the cursor cannot be narrowed to exclude it (the ring can also lag
    /// permanently, when a cancelled publish consumes offsets it never
    /// delivers, and a cursor behind the ring's oldest entry is rejected as too
    /// old). Dropping it on arrival is what closes the window without breaking
    /// either.
    ///
    /// `None` for streams whose deliveries carry no offsets: an in-memory
    /// stream's cursor comes from the ring itself and so cannot overshoot.
    pub(crate) skip_below: Option<u64>,
}

impl Subscription {
    /// The next record, or `None` once the subscription has ended.
    ///
    /// **`None` means the channel closed, and nothing else.** Every caller
    /// treats it as the end of the stream, so a batch that happens to yield no
    /// records must not produce one: a batch landing entirely below
    /// the resume point is ordinary during a resume, and reporting it as an
    /// end of stream loses every record after the cursor.
    pub async fn recv(&mut self) -> Option<Bytes> {
        loop {
            if let Some(payload) = self.pending.pop_front() {
                return Some(payload);
            }
            // Terminates: each turn consumes one envelope from a finite
            // channel, and a closed one ends the loop through `?`.
            let envelope = self.receiver.recv().await?;
            self.extend_pending(&envelope);
        }
    }

    /// The next record if one is already queued.
    ///
    /// `Empty` means nothing is waiting, so — as in [`Self::recv`] — a batch
    /// that yielded no records is skipped rather than reported: the queue may
    /// still hold the record the caller is after.
    pub fn try_recv(&mut self) -> std::result::Result<Bytes, mpsc::error::TryRecvError> {
        loop {
            if let Some(payload) = self.pending.pop_front() {
                return Ok(payload);
            }
            let envelope = self.receiver.try_recv()?;
            self.extend_pending(&envelope);
        }
    }

    /// Take whatever is already queued, without waiting.
    ///
    /// Used by resume to drain what accumulated while history was being read,
    /// so the handler can spot a queue drop -- a jump in offsets -- and fill it
    /// from disk before live delivery starts.
    pub fn drain_ready(&mut self) -> Vec<DeliveryEnvelope> {
        let mut drained = Vec::new();
        while let Ok(envelope) = self.receiver.try_recv() {
            drained.push(envelope);
        }
        drained
    }

    /// Forget queue drops below `offset`: the caller filled them from the
    /// log, so they no longer end the subscription (see
    /// [`SubscriptionReceiver::end_on_lag`]).
    pub fn covered_below(&self, offset: u64) {
        self.receiver.lag.covered_below(offset);
    }

    /// Say who this subscription delivers to, for an operator listing
    /// subscriptions. Only the first call counts.
    pub fn set_owner(&self, owner: SubscriberOwner) {
        self.receiver.stats.set_owner(owner);
    }

    /// Split into the batch receiver and the guard that keeps the
    /// subscriber registered.
    ///
    /// The receiver keeps dropping records below the resume point, so a
    /// caller that delivers from it directly sees nothing below the
    /// `start_offset` it was told.
    pub fn into_parts(self) -> (SubscriptionReceiver, SubscriptionGuard) {
        let mut receiver = self.receiver;
        receiver.skip_below = self.skip_below;
        (receiver, self.guard)
    }

    /// Queue an envelope's payloads, dropping any below the resume point.
    ///
    /// Deliveries arrive in offset order, so once one lands at or above the
    /// cursor the filter has done its job and is retired -- the check costs
    /// nothing for the rest of the subscription's life.
    fn extend_pending(&mut self, envelope: &DeliveryEnvelope) {
        let payloads = envelope.payloads();
        match (self.skip_below, envelope.base_offset()) {
            (Some(skip), Some(base)) if base < skip => {
                // `skip - base` payloads of this batch precede the resume point.
                // A batch can straddle it, so this drops a prefix rather than
                // the whole envelope.
                let drop = (skip - base).min(payloads.len() as u64) as usize;
                self.pending.extend(payloads[drop..].iter().cloned());
                if (base + payloads.len() as u64) > skip {
                    self.skip_below = None;
                }
            }
            _ => {
                self.skip_below = None;
                self.pending.extend(payloads.iter().cloned());
            }
        }
    }
}

/// The receiving end of a subscription, yielding whole batches.
#[derive(Debug)]
pub struct SubscriptionReceiver {
    pub(crate) receiver: mpsc::Receiver<QueuedDelivery>,
    ended: Arc<OnceLock<FeedEnd>>,
    lag: Arc<Lag>,
    stats: Arc<SubscriberStats>,
    /// Set by [`Self::end_on_lag`].
    end_on_lag: bool,
    /// Set by [`Self::end_on_loss`].
    end_on_loss: bool,
    /// [`Subscription::skip_below`], carried over by
    /// [`Subscription::into_parts`]. `None` while the receiver is still inside
    /// a `Subscription`, which filters per record instead.
    skip_below: Option<u64>,
    /// Set by [`Self::end_at`]: the first offset not to deliver.
    end: Option<u64>,
    /// Whether delivery has reached `end`. Nothing is yielded after that.
    reached_end: bool,
}

impl SubscriptionReceiver {
    pub(crate) fn new(
        receiver: mpsc::Receiver<QueuedDelivery>,
        ended: Arc<OnceLock<FeedEnd>>,
        lag: Arc<Lag>,
        stats: Arc<SubscriberStats>,
    ) -> Self {
        Self {
            receiver,
            ended,
            lag,
            stats,
            end_on_lag: false,
            end_on_loss: false,
            skip_below: None,
            end: None,
            reached_end: false,
        }
    }

    /// Stop at `end`: batches are cut so nothing at or above it is yielded,
    /// and once a batch reaches it [`Self::recv`] yields `None` even while
    /// nothing more is published. [`Self::reached_end`] tells that apart from
    /// any other end.
    pub fn end_at(&mut self, end: u64) {
        self.end = Some(end);
    }

    /// Whether the subscription ended at the offset given to
    /// [`Self::end_at`]. Final once [`Self::recv`] has returned `None`.
    pub fn reached_end(&self) -> bool {
        self.reached_end
    }

    /// Where to resume once this subscriber's queue has dropped a batch of a
    /// durable stream: the first dropped offset not covered by
    /// [`Subscription::covered_below`]. Every batch queued before that drop
    /// is below it.
    pub fn lagged(&self) -> Option<u64> {
        self.lag.first_dropped()
    }

    /// End the subscription at its first queue drop: [`Self::recv`] yields
    /// the batches queued before it and then `None`, even while nothing more
    /// is published, and [`Self::lagged`] says where to resume. Nothing at or
    /// above that offset is yielded.
    pub fn end_on_lag(&mut self) {
        self.end_on_lag = true;
        self.lag.ends_subscription.store(true, Ordering::Relaxed);
    }

    /// Where to resume, when [`Self::end_on_lag`] ended the subscription.
    pub fn lag_ended(&self) -> Option<u64> {
        self.end_on_lag.then(|| self.lagged()).flatten()
    }

    /// End the subscription at the first record dropped for it on a stream
    /// without offsets: [`Self::recv`] yields the batches queued before the
    /// drop and then `None`, and [`Self::loss_ended`] says so. There is no
    /// offset to resume from, so a subscriber that read the stream into
    /// state knows that state is incomplete.
    pub fn end_on_loss(&mut self) {
        self.end_on_loss = true;
        self.lag.ends_on_loss.store(true, Ordering::Relaxed);
    }

    /// Whether [`Self::end_on_loss`] ended the subscription. Final once
    /// [`Self::recv`] has returned `None`.
    pub fn loss_ended(&self) -> bool {
        self.end_on_loss && self.lag.first_lost().is_some()
    }

    /// Why the subscription ended, when it ended because its shard moved.
    ///
    /// Set before the queue closes, so once [`Self::recv`] has returned
    /// `None` this is final.
    pub fn moved(&self) -> Option<&ShardMoved> {
        match self.ended.get() {
            Some(FeedEnd::Moved(moved)) => Some(moved),
            _ => None,
        }
    }

    /// Whether the subscription ended because its stream was deleted. Final
    /// once [`Self::recv`] has returned `None`, like [`Self::moved`].
    pub fn deleted(&self) -> bool {
        matches!(self.ended.get(), Some(FeedEnd::Deleted))
    }

    /// The next batch, or `None` once the subscription has ended.
    ///
    /// Like [`Subscription::recv`], a batch wholly below the resume point is
    /// skipped rather than reported as the end.
    pub async fn recv(&mut self) -> Option<DeliveryEnvelope> {
        self.recv_held().await.map(|(envelope, _)| envelope)
    }

    /// Like [`Self::recv`], but the batch keeps holding its bytes against the
    /// subscriber's byte bounds until the returned [`HeldBytes`] is dropped.
    /// A caller that queues the batch again before writing it uses this, so
    /// those bounds cover its queue too.
    pub async fn recv_held(&mut self) -> Option<(DeliveryEnvelope, HeldBytes)> {
        loop {
            if self.reached_end {
                return None;
            }
            let queued = if self.end_on_lag || self.end_on_loss {
                self.recv_before_lag().await?
            } else {
                self.receiver.recv().await?
            };
            let (envelope, held) = queued.into_parts();
            if let Some(envelope) = self.admit(envelope) {
                return Some((envelope, held));
            }
        }
    }

    /// The next batch if one is already queued.
    pub fn try_recv(&mut self) -> std::result::Result<DeliveryEnvelope, mpsc::error::TryRecvError> {
        self.try_recv_held().map(|(envelope, _)| envelope)
    }

    /// [`Self::try_recv`], keeping the batch's bytes held like
    /// [`Self::recv_held`].
    pub fn try_recv_held(
        &mut self,
    ) -> std::result::Result<(DeliveryEnvelope, HeldBytes), mpsc::error::TryRecvError> {
        loop {
            if self.reached_end {
                return Err(mpsc::error::TryRecvError::Disconnected);
            }
            let (envelope, held) = self.receiver.try_recv()?.into_parts();
            if self.past_lag(&envelope) {
                return Err(mpsc::error::TryRecvError::Disconnected);
            }
            if let Some(envelope) = self.admit(envelope) {
                return Ok((envelope, held));
            }
        }
    }

    /// Like `recv`, but `None` once the queue has dropped a batch and what
    /// was queued before the drop is gone. Waking on the drop is what lets a
    /// subscription end when nothing is published after it.
    async fn recv_before_lag(&mut self) -> Option<QueuedDelivery> {
        loop {
            let lag = Arc::clone(&self.lag);
            let dropped = lag.notify.notified();
            tokio::pin!(dropped);
            // Registered before the check, so a drop in between still wakes.
            dropped.as_mut().enable();
            let envelope = if self.stopping() {
                self.receiver.try_recv().ok()?
            } else {
                tokio::select! {
                    biased;
                    queued = self.receiver.recv() => queued?,
                    () = &mut dropped => continue,
                }
            };
            return (!self.past_lag(envelope.envelope())).then_some(envelope);
        }
    }

    /// Whether a drop that ends the subscription has happened, so that only
    /// what was queued before it is still delivered.
    fn stopping(&self) -> bool {
        (self.end_on_lag && self.lag.first_dropped().is_some())
            || (self.end_on_loss && self.lag.first_lost().is_some())
    }

    /// Whether `envelope` is at or past the first drop, when the
    /// subscription ends there. The queue may have had room again for later
    /// batches; delivering them would leave a hole below them.
    fn past_lag(&mut self, envelope: &DeliveryEnvelope) -> bool {
        let lagged = self.end_on_lag
            && self
                .lag
                .first_dropped()
                .is_some_and(|first| envelope.base_offset().is_none_or(|base| base >= first));
        let lost = self.end_on_loss
            && self
                .lag
                .first_lost()
                .is_some_and(|first| envelope.ring_seq().is_none_or(|seq| seq >= first));
        let past = lagged || lost;
        if past {
            self.receiver.close();
        }
        past
    }

    /// Note how far delivery has got, for an operator. One relaxed store
    /// per batch, and only for a batch with offsets.
    fn taken(&self, envelope: &DeliveryEnvelope) {
        if let Some(base) = envelope.base_offset() {
            self.stats.taken_below(base + envelope.len() as u64);
        }
    }

    /// Drop what lies below the resume point: the whole batch, or the prefix
    /// of one that straddles it. Same rule as `Subscription::extend_pending`.
    fn admit(&mut self, envelope: DeliveryEnvelope) -> Option<DeliveryEnvelope> {
        let envelope = self.admit_from(envelope)?;
        self.cut_at_end(envelope)
    }

    /// Cut `envelope` at `end`, and note when delivery has reached it.
    fn cut_at_end(&mut self, envelope: DeliveryEnvelope) -> Option<DeliveryEnvelope> {
        let (Some(end), Some(base)) = (self.end, envelope.base_offset()) else {
            return Some(envelope);
        };
        let past = base + envelope.len() as u64;
        if past < end {
            return Some(envelope);
        }
        self.reached_end = true;
        // Later publishes are of no interest; stop the queue taking them.
        self.receiver.close();
        if base >= end {
            return None;
        }
        Some(match past > end {
            true => envelope.take_records((end - base) as usize),
            false => envelope,
        })
    }

    fn admit_from(&mut self, envelope: DeliveryEnvelope) -> Option<DeliveryEnvelope> {
        self.taken(&envelope);
        let (Some(skip), Some(base)) = (self.skip_below, envelope.base_offset()) else {
            self.skip_below = None;
            return Some(envelope);
        };
        if base >= skip {
            self.skip_below = None;
            return Some(envelope);
        }
        let end = base + envelope.len() as u64;
        if end <= skip {
            return None;
        }
        self.skip_below = None;
        Some(envelope.skip_records((skip - base) as usize))
    }
}

impl Drop for SubscriptionReceiver {
    fn drop(&mut self) {
        self.receiver.close();
    }
}

/// RAII handle that unregisters a stream subscriber on drop.
#[derive(Debug)]
pub struct SubscriptionGuard {
    pub(crate) stream_state: Weak<StreamState>,
    pub(crate) subscriber_id: u64,
}

impl SubscriptionGuard {
    /// A handle for counting records dropped after the subscriber's queue,
    /// for a writer that sheds frames the queue already accepted. `None`
    /// once the subscriber is gone.
    pub fn drop_account(&self) -> Option<SubscriberDrops> {
        let stream_state = self.stream_state.upgrade()?;
        let state = stream_state.subscribers.lock();
        let entry = state.senders.get(&self.subscriber_id)?;
        Some(SubscriberDrops {
            lag: Arc::clone(&entry.lag),
            stats: Arc::clone(&entry.stats),
        })
    }
}

/// Where a subscriber's drops are recorded, as its queue does for its own.
#[derive(Debug, Clone)]
pub struct SubscriberDrops {
    lag: Arc<Lag>,
    stats: Arc<SubscriberStats>,
}

impl SubscriberDrops {
    /// Count `records` dropped from a frame whose first record is
    /// `base_offset`, or that has no offsets. The lag note is what turns it
    /// into an offset gap the subscriber can see, and on a stream without
    /// offsets what ends the subscription: every batch still queued for it
    /// comes after the frame.
    pub fn dropped(&self, base_offset: Option<u64>, records: u64) {
        match base_offset {
            Some(base) => self.lag.dropped_live(base),
            None => self.lag.lost_at(0),
        }
        self.stats.dropped(records);
        metrics::counter!("felix_subscribe_dropped_total").increment(records);
    }

    /// Where the subscriber can resume after its drops so far, queue and
    /// writer alike.
    pub fn resume_from(&self) -> Option<u64> {
        self.lag.first_dropped()
    }

    /// Whether a drop ends the subscription, so that nothing after it should
    /// be delivered either.
    pub fn ends_subscription(&self) -> bool {
        self.lag.ends_subscription.load(Ordering::Relaxed)
    }

    /// Whether a drop of a frame without offsets ends the subscription (see
    /// [`SubscriptionReceiver::end_on_loss`]).
    pub fn ends_on_loss(&self) -> bool {
        self.lag.ends_on_loss.load(Ordering::Relaxed)
    }

    /// Whether a record without an offset was dropped for the subscription.
    pub fn lost(&self) -> bool {
        self.lag.first_lost().is_some()
    }
}

impl Drop for SubscriptionGuard {
    fn drop(&mut self) {
        if let Some(stream_state) = self.stream_state.upgrade() {
            stream_state.remove_subscriber(self.subscriber_id);
        }
    }
}

#[cfg(test)]
mod tests;

/// Sentinel for "nothing lost" in [`Lag::lost`].
const NOT_LOST: u64 = u64::MAX;

/// Where a subscriber's queue dropped batches, as far as resuming needs.
#[derive(Debug)]
pub(crate) struct Lag {
    drops: std::sync::Mutex<Drops>,
    notify: tokio::sync::Notify,
    /// Set by [`SubscriptionReceiver::end_on_lag`].
    ends_subscription: AtomicBool,
    /// The lowest ring position dropped on a stream without offsets, or
    /// [`NOT_LOST`]. Nothing at or past it is delivered once the
    /// subscription ends on loss.
    lost: AtomicU64,
    /// Set by [`SubscriptionReceiver::end_on_loss`].
    ends_on_loss: AtomicBool,
}

impl Default for Lag {
    fn default() -> Self {
        Self {
            drops: Default::default(),
            notify: Default::default(),
            ends_subscription: AtomicBool::new(false),
            lost: AtomicU64::new(NOT_LOST),
            ends_on_loss: AtomicBool::new(false),
        }
    }
}

#[derive(Debug, Default)]
struct Drops {
    /// Drops below this were filled in some other way.
    floor: u64,
    lowest: Option<u64>,
    highest: Option<u64>,
}

impl Drops {
    /// Drops can arrive out of offset order (the connection writer sheds
    /// frames the queue accepted before it dropped a later one), so resume
    /// from the lowest drop. When that is below the floor but another drop
    /// is not, the floor itself is a safe place to resume.
    fn resume_from(&self) -> Option<u64> {
        match (self.lowest, self.highest) {
            (Some(lowest), _) if lowest >= self.floor => Some(lowest),
            (_, Some(highest)) if highest >= self.floor => Some(self.floor),
            _ => None,
        }
    }
}

impl Lag {
    /// Record a dropped batch starting at `offset`.
    pub(crate) fn dropped(&self, offset: u64) {
        self.record_drop(|_| offset);
    }

    /// Record a dropped live frame starting at `offset`, after the catch-up
    /// set the floor. A frame straddling the floor lost the records from
    /// the floor up, so a drop below it counts from the floor. Ignoring it
    /// would leave a writer that sheds after it with no lag to report.
    pub(crate) fn dropped_live(&self, offset: u64) {
        self.record_drop(|floor| offset.max(floor));
    }

    fn record_drop(&self, offset: impl FnOnce(u64) -> u64) {
        let mut drops = self.drops.lock().unwrap_or_else(|e| e.into_inner());
        let offset = offset(drops.floor);
        let before = drops.resume_from();
        drops.lowest = Some(drops.lowest.map_or(offset, |low| low.min(offset)));
        drops.highest = Some(drops.highest.map_or(offset, |high| high.max(offset)));
        if before.is_none() && drops.resume_from().is_some() {
            self.notify.notify_waiters();
        }
    }

    /// Record a dropped batch without offsets whose first record sat at
    /// `seq` in the ring. `0` stands for a drop after the queue, which every
    /// batch still queued comes after.
    pub(crate) fn lost_at(&self, seq: u64) {
        if self.lost.fetch_min(seq, Ordering::AcqRel) == NOT_LOST {
            self.notify.notify_waiters();
        }
    }

    pub(crate) fn first_lost(&self) -> Option<u64> {
        match self.lost.load(Ordering::Acquire) {
            NOT_LOST => None,
            seq => Some(seq),
        }
    }

    /// Forget drops below `offset`, which were made up for elsewhere.
    pub(crate) fn covered_below(&self, offset: u64) {
        let mut drops = self.drops.lock().unwrap_or_else(|e| e.into_inner());
        drops.floor = drops.floor.max(offset);
    }

    pub(crate) fn first_dropped(&self) -> Option<u64> {
        self.drops
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .resume_from()
    }
}
