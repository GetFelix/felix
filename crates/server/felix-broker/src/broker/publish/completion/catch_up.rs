//! A subscriber reading its own way back to the live tail.
//!
//! The pass over an engine's log, and a leader's release of held batches, hand
//! every subscriber a backlog without waiting on any of them. A `DropNew` or
//! `DropOld` subscriber with no room leaves the shared fanout instead of
//! losing the batch: from the offset it missed, a task of its own reads the
//! log and queues what it reads, waiting only on that subscriber's queue. Once
//! it has queued everything below the ring's sequence it rejoins the fanout,
//! under the ring lock, so each offset reaches it from exactly one of the
//! two. See "Delivering committed records" in `docs/per-shard-raft.md`.
//!
//! It never reads past the ring's sequence, which only moves past batches
//! covered by the read bound (and already durable in the log). So a catch-up
//! delivers only committed records, and holds nothing the fanout or a history
//! reader waits on.

use std::sync::Arc;
use std::time::Duration;

use felix_storage::log::LogRecord;

use super::{enqueue, group_records};
use crate::stream::{
    CatchUp, DeliveryEnvelope, Lag, QueuedDelivery, Rejoin, StreamState, SubscriberBytes,
    SubscriberEntry, SubscriberStats,
};

/// How long a catch-up waits for room for one batch before the subscriber
/// is lagged. Measured on that subscriber alone: the records are in the
/// log, so a reader that keeps taking them costs one page however far
/// behind it is, and only a reader that takes nothing is ended.
pub(super) const CATCH_UP_STALL: Duration = Duration::from_secs(5);

/// How much of the log one read of a catch-up takes. Smaller than a pass's
/// page: a stuck subscriber holds one until it is lagged.
const CATCH_UP_PAGE_BYTES: usize = 256 << 10;

/// How often a catch-up with a queue entry but no byte room looks again.
const BYTES_RETRY: Duration = Duration::from_millis(10);

/// What a catch-up holds of its subscriber. The sender is weak so that
/// removing the subscriber still closes its queue.
struct Reader {
    state: Arc<StreamState>,
    sender: tokio::sync::mpsc::WeakSender<QueuedDelivery>,
    bytes: SubscriberBytes,
    lag: Arc<Lag>,
    stats: Arc<SubscriberStats>,
    catch_up: Arc<CatchUp>,
}

/// Take `subscriber` off the pass from `envelope`, which its queue had no
/// room for, and start reading the log for it. `false`, and nothing
/// changed, when there is no runtime to read on.
pub(super) fn start(
    state: &Arc<StreamState>,
    subscriber: &SubscriberEntry,
    envelope: &DeliveryEnvelope,
) -> bool {
    let (Some(base), Ok(runtime)) = (
        envelope.base_offset(),
        tokio::runtime::Handle::try_current(),
    ) else {
        return false;
    };
    // From the start of the offsets below the batch that hold no record, so
    // the catch-up reports them skipped as the batch would have.
    let cursor = base - envelope.skipped_before();
    subscriber.catch_up.leave_pass(cursor);
    let reader = Reader {
        state: Arc::clone(state),
        sender: subscriber.sender.downgrade(),
        bytes: subscriber.bytes.clone(),
        lag: Arc::clone(&subscriber.lag),
        stats: Arc::clone(&subscriber.stats),
        catch_up: Arc::clone(&subscriber.catch_up),
    };
    runtime.spawn(reader.run(cursor));
    true
}

/// Where queueing a batch got.
enum Placed {
    Queued,
    /// The subscriber left the registry.
    Gone,
    /// No room for [`CATCH_UP_STALL`].
    Stalled,
}

impl Reader {
    async fn run(self, mut cursor: u64) {
        let state = &self.state;
        let Some(log) = state.durable.as_ref() else {
            return;
        };
        let resets = state.resets();
        loop {
            #[cfg(test)]
            state.stall_catch_up.wait().await;
            if self.catch_up.is_gone() {
                return;
            }
            let target = match state.rejoin(&self.catch_up, cursor, resets) {
                Rejoin::Joined => return,
                Rejoin::Behind(target) => target,
                Rejoin::Reset => return self.give_up(cursor),
            };
            // Below the base (a trim or a snapshot) it cannot be read: the
            // subscriber resumes from `cursor` and is told what is gone.
            let Ok(records) = log.read_data_from(cursor, CATCH_UP_PAGE_BYTES).await else {
                return self.give_up(cursor);
            };
            let page: Vec<LogRecord> = records
                .into_iter()
                .take_while(|record| record.offset < target)
                .collect();
            if page.is_empty() {
                // Nothing below the sequence holds a record a reader gets.
                cursor = target;
                continue;
            }
            let mut skip_from = cursor;
            for batch in group_records(log, page, &mut skip_from) {
                let batch = batch.batch;
                let end = batch.first_offset + batch.payloads.len() as u64;
                let envelope = DeliveryEnvelope::published(
                    &batch.payloads,
                    Some(batch.first_offset),
                    (batch.skipped_before, batch.skip_reason),
                    batch.publisher,
                    batch.timestamp_micros,
                    batch.record_headers,
                );
                match self.place(&envelope, end).await {
                    Placed::Queued => cursor = end,
                    Placed::Gone => return,
                    Placed::Stalled => return self.give_up(cursor),
                }
            }
        }
    }

    /// Queue `envelope` once the subscriber has room, for at most
    /// [`CATCH_UP_STALL`].
    async fn place(&self, envelope: &DeliveryEnvelope, end: u64) -> Placed {
        let left = self.catch_up.left();
        tokio::pin!(left);
        left.as_mut().enable();
        if self.catch_up.is_gone() {
            return Placed::Gone;
        }
        let Some(sender) = self.sender.upgrade() else {
            return Placed::Gone;
        };
        let bytes = envelope.record_bytes();
        let room = async {
            let permit = sender.reserve().await.ok()?;
            // Polled, not awaited: a waiter on the broker's shared byte
            // budget would be served first, and turn other subscribers'
            // batches away until it is.
            loop {
                if let Ok(held) = self.bytes.try_hold(bytes) {
                    return Some((permit, held));
                }
                tokio::time::sleep(BYTES_RETRY).await;
            }
        };
        tokio::select! {
            biased;
            () = &mut left => Placed::Gone,
            room = tokio::time::timeout(CATCH_UP_STALL, room) => match room {
                Err(_) => Placed::Stalled,
                Ok(None) => Placed::Gone,
                Ok(Some((permit, held))) => {
                    // Before the send: a move that ends the subscriber now
                    // has it resume at `end` and keep this batch, and one
                    // that read the old cursor has it resume here and cuts
                    // this batch. Either way no offset is seen twice.
                    self.catch_up.advance(end);
                    enqueue(&self.state, permit, envelope, held);
                    Placed::Queued
                }
            },
        }
    }

    /// The subscriber took nothing for [`CATCH_UP_STALL`], or the log under
    /// it went: its queue dropped everything from `cursor` on.
    fn give_up(&self, cursor: u64) {
        if self.catch_up.is_gone() {
            return;
        }
        let passed = self
            .state
            .give_up_catch_up(&self.catch_up, &self.lag, cursor);
        self.stats.dropped(passed);
        metrics::counter!("felix_subscribe_dropped_total").increment(passed);
        metrics::counter!("felix_sub_queue_dropped_total").increment(passed);
    }
}
