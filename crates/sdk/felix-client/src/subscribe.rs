//! Subscriptions: [`Subscription`] and [`Event`], and the pipeline that
//! feeds them.
//!
//! A subscribe request goes out on a short-lived bi-directional stream. The
//! broker then opens a uni stream for the events, which the connection's
//! event router hands to the waiting subscription (see
//! `crate::connection`). Each subscription reads its uni stream with one I/O
//! task and decodes with one dispatch task, joined by bounded queues whose
//! overflow behaviour is the configured [`crate::ClientSubQueuePolicy`].

mod pipeline;
mod queue;

pub(crate) use pipeline::SubscriptionPipelineConfig;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
#[cfg(feature = "telemetry")]
use std::time::Instant;

use anyhow::Result;
use bytes::Bytes;
use felix_wire::RecordHeaders;
use tokio::sync::mpsc;

use crate::connection::StreamLease;
use crate::telemetry::record_e2e_latency;
#[cfg(feature = "telemetry")]
use crate::timings;

/// Events from one shard of one stream.
///
/// Built by [`crate::Connection::subscribe`] and its variants; read with
/// [`Subscription::next_event`].
pub struct Subscription {
    event_rx: mpsc::Receiver<QueuedEvent>,
    #[cfg(feature = "telemetry")]
    pub(crate) last_poll: Option<Instant>,
    pub(crate) tenant_id: Arc<str>,
    pub(crate) namespace: Arc<str>,
    pub(crate) stream: Arc<str>,
    pub(crate) event_conn_index: usize,
    _lease: StreamLease,
    /// The task that reads the stream.
    reader: tokio::task::AbortHandle,
    pub(crate) event_conn_counts: Arc<Vec<AtomicUsize>>,
    #[cfg(feature = "telemetry")]
    bench_embed_ts: bool,
    start_offset: Option<u64>,
    live_offset: Option<u64>,
    queue_capacity: Option<u32>,
    /// Filled by the dispatch task before it closes the event queue.
    ended: Arc<OnceLock<Ended>>,
}

impl Subscription {
    pub(crate) fn with_join(mut self, start_offset: Option<u64>, live_offset: Option<u64>) -> Self {
        self.start_offset = start_offset;
        self.live_offset = live_offset;
        self
    }

    pub(crate) fn with_queue_capacity(mut self, queue_capacity: Option<u32>) -> Self {
        self.queue_capacity = queue_capacity;
        self
    }

    /// The broker-side queue capacity the broker granted, in published
    /// batches, when [`crate::ClientConfig::broker_sub_queue_capacity`] asked
    /// for one. `None` means the stream's default: none was asked for, or the
    /// broker predates the option.
    pub fn queue_capacity(&self) -> Option<u32> {
        self.queue_capacity
    }

    /// Where this subscription starts: no event below it is delivered.
    ///
    /// `None` for an in-memory stream, or from a broker older than event
    /// offsets. A plain tail subscribe reports the tail, as `Latest` does,
    /// stopping short of generation-start records the log ends with. Count
    /// drops before the first event as
    /// `offset - start_offset - skipped_before`; `start_offset` can be 0, so
    /// do not subtract 1 from it.
    pub fn start_offset(&self) -> Option<u64> {
        self.start_offset
    }

    /// The stream's tail when this subscription was registered.
    ///
    /// An event below it was already in the stream; one at or past it was
    /// written after, and none are skipped in between. Generation-start
    /// records at the end of the log are left out, since they never arrive as
    /// events, so a reader that reaches it has caught up. From `Latest` this
    /// equals [`Self::start_offset`]; a broker before 0.6.1 reported both at
    /// the raw tail there.
    pub fn live_offset(&self) -> Option<u64> {
        self.live_offset
    }

    /// Why the subscription ended, when it ended because its shard moved to
    /// another broker.
    ///
    /// Set before [`Self::next_event`] returns `None`, so check it then:
    /// `Some` means resubscribe where it says, `None` means the stream simply
    /// closed. [`crate::Client::subscribe`] does this on its own.
    pub fn shard_moved(&self) -> Option<&ShardMoved> {
        match self.ended.get() {
            Some(Ended::Moved(moved)) => Some(moved),
            _ => None,
        }
    }

    /// Whether the subscription ended because its stream was deleted.
    ///
    /// Set before [`Self::next_event`] returns `None`, like
    /// [`Self::shard_moved`]. There is nothing to resubscribe to. Always
    /// `false` against a broker that does not advertise
    /// [`felix_wire::FEATURE_STREAM_DELETED`], where a delete ends the stream
    /// like any other close.
    pub fn stream_deleted(&self) -> bool {
        matches!(self.ended.get(), Some(Ended::Deleted))
    }

    /// Whether the subscription ended because it reached the `end` it was
    /// opened with ([`crate::Connection::subscribe_range`]).
    ///
    /// Set before [`Self::next_event`] returns `None`, like
    /// [`Self::shard_moved`]. `false` after a `None` means the stream closed
    /// some other way, and a range reader has not got every record.
    pub fn reached_end(&self) -> bool {
        matches!(self.ended.get(), Some(Ended::Reached))
    }

    /// The next event, or `None` once the broker has closed the event stream.
    ///
    /// Losing the connection is an error, [`crate::SubscriptionLost`], not
    /// `None`. So is falling behind on a durable stream: when the broker's
    /// queue for this subscription or this client's own drops records, the
    /// events before the drop are yielded and then
    /// [`crate::SubscriptionLagged`] says where to resume. An error is the
    /// last thing a subscription yields: the pipeline stops after reporting
    /// it.
    pub async fn next_event(&mut self) -> Result<Option<Event>> {
        #[cfg(feature = "telemetry")]
        {
            let now = Instant::now();
            if let Some(last) = self.last_poll {
                let gap_ns = now.duration_since(last).as_nanos() as u64;
                t_histogram!("client_sub_consumer_gap_ns").record(gap_ns as f64);
                timings::record_sub_consumer_gap_ns(gap_ns);
            }
            self.last_poll = Some(now);
        }

        let Some(queued) = self.event_rx.recv().await else {
            return Ok(None);
        };
        match queued {
            QueuedEvent::Payload {
                payload,
                offset,
                skipped_before,
                skip_reason,
                publisher,
                timestamp_micros,
                headers,
            } => {
                record_e2e_latency(
                    &payload,
                    #[cfg(feature = "telemetry")]
                    self.bench_embed_ts,
                );
                Ok(Some(Event {
                    tenant_id: Arc::clone(&self.tenant_id),
                    namespace: Arc::clone(&self.namespace),
                    stream: Arc::clone(&self.stream),
                    payload,
                    offset,
                    skipped_before,
                    skip_reason,
                    publisher,
                    timestamp_micros,
                    headers,
                }))
            }
            QueuedEvent::Error(err) => Err(err),
        }
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        // Ending the read is what tells the broker the subscription is over.
        // On a quiet stream no frame arrives to find the queue closed.
        self.reader.abort();
        // Update connection-level subscription counts for metrics.
        let counter = &self.event_conn_counts[self.event_conn_index];
        let mut current = counter.load(Ordering::Relaxed);
        while current > 0 {
            match counter.compare_exchange(
                current,
                current - 1,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    t_gauge!(
                        "felix_client_event_conn_subscriptions",
                        "conn" => self.event_conn_index.to_string()
                    )
                    .set((current - 1) as f64);
                    break;
                }
                Err(next) => current = next,
            }
        }
    }
}

/// One record delivered to a [`Subscription`].
pub struct Event {
    /// The tenant of the stream the event was read from.
    pub tenant_id: Arc<str>,
    /// The namespace of the stream the event was read from.
    pub namespace: Arc<str>,
    /// The stream the event was read from.
    pub stream: Arc<str>,
    /// The record as it was published.
    pub payload: Bytes,
    /// Log offset of this event on a durable stream, or `None` for an in-memory
    /// one and for any broker that did not negotiate offsets.
    ///
    /// Two uses. Record it to resume from `offset + 1` after a reconnect. And
    /// to see drops: a durable stream's log also holds records that are not
    /// events (a new leader's generation-start record), so a jump between
    /// consecutive events is a drop exactly when it is larger than
    /// [`Event::skipped_before`] explains --
    /// `offset - previous - 1 - skipped_before` events were dropped (for the
    /// first event, `offset - start_offset - skipped_before`). A broker
    /// that predates the skip count reports none, and a generation start then
    /// reads as a drop of one.
    pub offset: Option<u64>,
    /// How many offsets immediately before [`Event::offset`] hold no event.
    ///
    /// Zero almost always. Non-zero after records the broker never delivers
    /// (a shard's first entries, a generation start) and after a re-form's
    /// jump. Only ever describes the offsets just before this event, so if
    /// the event carrying it was itself dropped, the next jump counts those
    /// offsets as dropped too: a drop is still reported, only its size is
    /// overstated.
    pub skipped_before: u64,
    /// Why the [`Event::skipped_before`] offsets hold no event:
    /// [`SkipReason::Removed`] for records that are never delivered or that
    /// retention removed, [`SkipReason::LostInReform`] for acknowledged
    /// records the broker lost, and [`SkipReason::SkippedByReform`] for
    /// offsets a re-form passed over without knowing what they held.
    /// `Removed` when `skipped_before` is zero.
    ///
    /// [`SkipReason::Removed`]: crate::SkipReason::Removed
    /// [`SkipReason::LostInReform`]: crate::SkipReason::LostInReform
    /// [`SkipReason::SkippedByReform`]: crate::SkipReason::SkippedByReform
    pub skip_reason: crate::SkipReason,
    /// The principal that published this event: the subject of the token
    /// the broker accepted the write from. `None` unless
    /// [`crate::ClientConfig::publishers`] asked for it, and for an event
    /// whose broker did not record one.
    ///
    /// It says the broker accepted the write from that principal, which is
    /// as far as the broker can vouch. It says nothing about who wrote the
    /// payload's contents, and a principal allowed to publish can publish
    /// anything.
    pub publisher: Option<Arc<str>>,
    /// When the broker appended this event's record, in microseconds since
    /// the Unix epoch, by the clock of the broker that led the shard. `None`
    /// unless [`crate::ClientConfig::timestamps`] asked for it, and for an
    /// in-memory stream, which stores no time.
    pub timestamp_micros: Option<u64>,
    /// The key and headers the publisher gave this record. `None` for a record
    /// published without either, and when
    /// [`crate::ClientConfig::record_headers`] is off or the broker did not
    /// accept the extension.
    pub headers: Option<RecordHeaders>,
}

/// Where a subscription's shard went, sent by the broker as the last frame
/// before it ended the subscription.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardMoved {
    /// The first offset the old owner did not hand to this subscription.
    /// Resuming at the larger of this and the last delivered offset plus one
    /// neither repeats nor skips a record. `None` for an in-memory stream, for
    /// a cache watch whose shard was still taking writes when it ended, and
    /// for a subscription whose Raft leader was deposed.
    pub resume_from: Option<u64>,
    /// The broker taking the shard, when the old owner knew. A hint only: the
    /// shard may have moved again, and that broker then redirects.
    pub node_id: Option<String>,
    /// That broker's client address, when the cluster publishes one.
    pub addr: Option<String>,
    /// The assignment generation that moved the shard.
    pub generation: u64,
}

/// Why the broker ended a subscription, when it said.
#[derive(Debug)]
enum Ended {
    Moved(ShardMoved),
    Deleted,
    Reached,
}

enum QueuedEvent {
    /// A payload, for a durable stream the log offset it sits at, how many
    /// offsets just before it hold no event, and who published it.
    Payload {
        payload: Bytes,
        offset: Option<u64>,
        skipped_before: u64,
        skip_reason: crate::SkipReason,
        publisher: Option<Arc<str>>,
        timestamp_micros: Option<u64>,
        headers: Option<RecordHeaders>,
    },
    Error(anyhow::Error),
}

#[cfg(test)]
mod tests;
