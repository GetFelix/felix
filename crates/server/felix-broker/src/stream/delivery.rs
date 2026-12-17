//! Shared delivery batches and the queue-depth accounting that rides with them.
//!
//! `QueuedDelivery` owns one unit of queue depth: the count is incremented by
//! the publisher between reserving a permit and sending, and released in
//! `Drop`. Keeping the increment, the `Drop`, and `decrement_queue_depth`
//! together is what makes depth accounting leak-free across receiver drops and
//! cancelled `recv` calls.

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use bytes::Bytes;
use felix_wire::SkipReason;
use parking_lot::Mutex;

use super::budget::HeldBytes;

/// One published batch, shared by every subscriber it is delivered to.
#[derive(Debug, Clone)]
pub struct DeliveryEnvelope {
    inner: Arc<DeliveryBatch>,
}

impl DeliveryEnvelope {
    #[cfg(test)]
    pub(crate) fn with_base_offset(payloads: &[Bytes], base_offset: Option<u64>) -> Self {
        Self::published(
            payloads,
            base_offset,
            (0, SkipReason::Removed),
            None,
            None,
            None,
        )
    }

    /// A batch published by `publisher` and appended at `timestamp_micros`,
    /// whose first record follows `skipped_before` offsets that hold no event,
    /// for `skip_reason` (see [`Self::skipped_before`]). `record_headers` is
    /// one block per record, or `None` when no record has one.
    pub(crate) fn published(
        payloads: &[Bytes],
        base_offset: Option<u64>,
        (skipped_before, skip_reason): (u64, SkipReason),
        publisher: Option<Bytes>,
        timestamp_micros: Option<u64>,
        record_headers: Option<Arc<[Option<Bytes>]>>,
    ) -> Self {
        debug_assert!(
            record_headers
                .as_ref()
                .is_none_or(|h| h.len() == payloads.len())
        );
        let headers_bytes = record_headers.as_ref().map_or(0, |headers| {
            headers.iter().flatten().map(Bytes::len).sum::<usize>()
        });
        Self {
            inner: Arc::new(DeliveryBatch {
                payload_bytes: payloads.iter().map(Bytes::len).sum(),
                headers_bytes,
                payloads: Arc::from(payloads),
                base_offset,
                ring_seq: None,
                skipped_before,
                skip_reason,
                publisher,
                timestamp_micros,
                record_headers,
                enqueued_at: Instant::now(),
                encoded: Default::default(),
                encoded_headers: OnceLock::new(),
                #[cfg(test)]
                encodes: AtomicUsize::new(0),
            }),
        }
    }

    /// Mark a batch of an in-memory stream with where its first record sits
    /// in the replay ring. It never reaches the wire: it only tells a
    /// subscriber which of its queued batches came before a drop.
    pub(crate) fn at_ring_seq(mut self, seq: u64) -> Self {
        let batch = Arc::get_mut(&mut self.inner).expect("marked before it is shared");
        batch.ring_seq = Some(seq);
        self
    }

    /// The same records from `index` on, keeping their offsets, publisher,
    /// time and headers.
    pub(crate) fn skip_records(&self, index: usize) -> Self {
        let record_headers = self
            .inner
            .record_headers
            .as_deref()
            .map(|headers| &headers[index..])
            .filter(|headers| headers.iter().any(Option::is_some))
            .map(Arc::from);
        let skipped = Self::published(
            &self.inner.payloads[index..],
            self.inner.base_offset.map(|base| base + index as u64),
            (0, SkipReason::Removed),
            self.inner.publisher.clone(),
            self.inner.timestamp_micros,
            record_headers,
        );
        match self.inner.ring_seq {
            Some(seq) => skipped.at_ring_seq(seq + index as u64),
            None => skipped,
        }
    }

    /// The first `count` records, keeping their offsets, publisher, time and
    /// headers, and the skip before the first.
    pub(crate) fn take_records(&self, count: usize) -> Self {
        let record_headers = self
            .inner
            .record_headers
            .as_deref()
            .map(|headers| &headers[..count])
            .filter(|headers| headers.iter().any(Option::is_some))
            .map(Arc::from);
        let taken = Self::published(
            &self.inner.payloads[..count],
            self.inner.base_offset,
            (self.inner.skipped_before, self.inner.skip_reason),
            self.inner.publisher.clone(),
            self.inner.timestamp_micros,
            record_headers,
        );
        match self.inner.ring_seq {
            Some(seq) => taken.at_ring_seq(seq),
            None => taken,
        }
    }

    /// The batch's records, in publish order.
    pub fn payloads(&self) -> &[Bytes] {
        &self.inner.payloads
    }

    /// How many records the batch holds.
    pub fn len(&self) -> usize {
        self.inner.payloads.len()
    }

    /// The records' payload and headers bytes, summed. What a queued batch
    /// counts against a subscriber's byte bound.
    pub fn record_bytes(&self) -> usize {
        self.inner.payload_bytes + self.inner.headers_bytes
    }

    /// The records' payload bytes alone.
    pub fn payload_bytes(&self) -> usize {
        self.inner.payload_bytes
    }

    /// The headers blocks' bytes, summed.
    pub fn headers_bytes(&self) -> usize {
        self.inner.headers_bytes
    }

    /// Whether the batch holds no records.
    pub fn is_empty(&self) -> bool {
        self.inner.payloads.is_empty()
    }

    /// Offset of the first payload, when this batch came from a durable stream.
    pub fn base_offset(&self) -> Option<u64> {
        self.inner.base_offset
    }

    /// Where the first record of an in-memory stream's batch sits in the
    /// replay ring. `None` for a batch with offsets, and for a batch not
    /// published through the ring.
    pub(crate) fn ring_seq(&self) -> Option<u64> {
        self.inner.ring_seq
    }

    /// How many offsets immediately below [`Self::base_offset`] hold no
    /// event: records that take an offset but are never delivered, or a
    /// re-form's gap. Zero for almost every batch.
    pub fn skipped_before(&self) -> u64 {
        self.inner.skipped_before
    }

    /// Why the [`Self::skipped_before`] offsets hold no event.
    pub fn skip_reason(&self) -> SkipReason {
        self.inner.skip_reason
    }

    /// The principal that published the batch, when one was recorded. A
    /// batch is one publish, so one principal covers all of it.
    pub fn publisher(&self) -> Option<&Bytes> {
        self.inner.publisher.as_ref()
    }

    /// Each record's headers block, one per payload, when any record has one.
    pub fn record_headers(&self) -> Option<&[Option<Bytes>]> {
        self.inner.record_headers.as_deref()
    }

    /// When the batch was appended, in microseconds since the Unix epoch.
    /// One publish is stamped once, so one time covers all of it. `None` on
    /// an in-memory stream, which stores no time.
    pub fn timestamp_micros(&self) -> Option<u64> {
        self.inner.timestamp_micros
    }

    /// The batch encoded as one event frame, encoded on first use and shared
    /// with every subscriber after that.
    pub fn shared_event_frame(&self) -> felix_wire::Result<Bytes> {
        self.shared_event_frame_as(FrameShape::default())
    }

    /// The shared frame carrying offsets, for subscribers that negotiated them.
    ///
    /// Falls back to the plain frame when this batch has no offset to report,
    /// so an in-memory stream costs nothing extra and an offset-capable
    /// subscriber on one simply sees no offsets -- which is what the protocol
    /// says an ephemeral event carries.
    pub fn shared_event_frame_with_offsets(&self) -> felix_wire::Result<Bytes> {
        self.shared_event_frame_as(FrameShape {
            offsets: true,
            ..FrameShape::default()
        })
    }

    /// The shared frame for subscribers that negotiated offsets and skip
    /// counts. The offsets-only frame unless this batch follows a skip, so the
    /// extra encoding exists only for the rare batch that needs it.
    pub fn shared_event_frame_with_skip(&self) -> felix_wire::Result<Bytes> {
        self.shared_event_frame_as(FrameShape {
            offsets: true,
            skips: true,
            ..FrameShape::default()
        })
    }

    /// The shared frame in the shape a subscriber negotiated.
    ///
    /// A field the batch has nothing for is left off, so the frame is the
    /// plainer one other subscribers share: an in-memory batch has no
    /// offsets or times, most batches follow no skip, and a batch with no
    /// recorded publisher carries none, and a batch no record of which has
    /// headers is the same frame whatever the shape asked. Each distinct frame
    /// is encoded once.
    pub fn shared_event_frame_as(&self, shape: FrameShape) -> felix_wire::Result<Bytes> {
        let batch = &self.inner;
        let base_offset = batch.base_offset.filter(|_| shape.offsets);
        let skipped_before = match base_offset {
            Some(_) if shape.skips => batch.skipped_before,
            _ => 0,
        };
        let publisher = batch.publisher.as_deref().filter(|_| shape.publisher);
        let timestamp = batch.timestamp_micros.filter(|_| shape.timestamps);
        let slot = match (base_offset, skipped_before) {
            (None, _) => 0,
            (Some(_), 0) => 1,
            (Some(_), _) => 2,
        } + if publisher.is_some() { 3 } else { 0 }
            + if timestamp.is_some() { 6 } else { 0 };
        let headers = batch.record_headers.as_deref().filter(|_| shape.headers);
        // Frames with headers are cached apart, so the batches without any pay
        // for no second set.
        let encoded = match headers {
            Some(_) => batch.encoded_headers.get_or_init(Default::default),
            None => &batch.encoded,
        };
        let mut cached = encoded[slot].lock();
        if let Some(frame) = cached.as_ref() {
            return Ok(frame.clone());
        }
        #[cfg(test)]
        batch.encodes.fetch_add(1, Ordering::Relaxed);
        let frame = if slot == 0 && headers.is_none() {
            felix_wire::binary::encode_shared_event_batch_bytes(&batch.payloads)?
        } else {
            let timestamps = timestamp.map(|time| vec![time; batch.payloads.len()]);
            felix_wire::binary::encode_shared_event_batch_bytes_with_meta(
                &batch.payloads,
                felix_wire::binary::EventBatchMeta {
                    base_offset,
                    skipped_before,
                    skip_reason: batch.skip_reason,
                    publisher,
                    timestamps: timestamps.as_deref(),
                    record_headers: headers,
                },
            )?
        };
        *cached = Some(frame.clone());
        Ok(frame)
    }

    /// How many frames this batch has encoded, of any shape.
    #[cfg(test)]
    pub(crate) fn encodes(&self) -> usize {
        self.inner.encodes.load(Ordering::Relaxed)
    }

    /// Whether `other` is this same batch, not a copy of it.
    #[cfg(test)]
    pub(crate) fn same_batch(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// When the batch was built, for measuring how long it waited in a queue.
    pub fn enqueued_at(&self) -> Instant {
        self.inner.enqueued_at
    }
}

/// Which optional fields a subscriber negotiated on its event frames.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct FrameShape {
    /// `FLAG_EVENT_BATCH_OFFSETS`.
    pub offsets: bool,
    /// `FLAG_EVENT_BATCH_SKIPPED`; meaningful only with `offsets`.
    pub skips: bool,
    /// `FLAG_EVENT_BATCH_PUBLISHER`.
    pub publisher: bool,
    /// `EXT_RECORD_HEADERS`.
    pub headers: bool,
    /// `FLAG_EVENT_BATCH_TIMESTAMPS`.
    pub timestamps: bool,
}

#[derive(Debug)]
struct DeliveryBatch {
    payloads: Arc<[Bytes]>,
    payload_bytes: usize,
    headers_bytes: usize,
    /// Offset of `payloads[0]` for a durable stream; `None` for an in-memory
    /// one, which has no durable position to report.
    ///
    /// One value per batch is enough because a publish batch takes a contiguous
    /// run of offsets. That is what keeps offsets off the per-event cost model
    /// and lets them ride the shared encode-once frame: the offsets belong to
    /// the stream, not to any subscriber.
    base_offset: Option<u64>,
    /// See [`DeliveryEnvelope::ring_seq`].
    ring_seq: Option<u64>,
    /// See [`DeliveryEnvelope::skipped_before`]. Like the offsets, a property
    /// of the stream, so it rides the shared encoding too.
    skipped_before: u64,
    /// See [`DeliveryEnvelope::skip_reason`].
    skip_reason: SkipReason,
    /// See [`DeliveryEnvelope::publisher`]. One per batch for the same reason
    /// as the offsets.
    publisher: Option<Bytes>,
    /// See [`DeliveryEnvelope::timestamp_micros`].
    timestamp_micros: Option<u64>,
    /// See [`DeliveryEnvelope::record_headers`]. Shared with the publish that
    /// made it, so a batch with headers copies none of them.
    record_headers: Option<Arc<[Option<Bytes>]>>,
    enqueued_at: Instant,
    /// The batch's encodings, one per frame shape a subscriber of it
    /// negotiated: plain, with offsets, with offsets and a skip, each of
    /// those with the publisher, and all of them with times. Cached apart
    /// because a stream can have subscribers of every kind and each must get
    /// the frame it agreed to; at most twelve encodings per batch however
    /// many subscribers there are, and only the shapes someone asked for.
    encoded: [Mutex<Option<Bytes>>; 12],
    /// The same twelve for subscribers that negotiated headers, made on first
    /// use and only for a batch that has some.
    encoded_headers: OnceLock<Box<[Mutex<Option<Bytes>>; 12]>>,
    #[cfg(test)]
    encodes: AtomicUsize,
}

#[derive(Debug)]
pub(crate) struct QueuedDelivery {
    envelope: Option<DeliveryEnvelope>,
    item_count: usize,
    queued_items: Arc<AtomicUsize>,
    /// Given back to the subscriber's byte budgets when the batch leaves the
    /// queue, unless the receiver takes them on with the batch.
    bytes: HeldBytes,
}

impl QueuedDelivery {
    pub(crate) fn new(
        envelope: DeliveryEnvelope,
        queued_items: Arc<AtomicUsize>,
        bytes: HeldBytes,
    ) -> Self {
        let item_count = envelope.len();
        Self {
            envelope: Some(envelope),
            item_count,
            queued_items,
            bytes,
        }
    }

    pub(crate) fn envelope(&self) -> &DeliveryEnvelope {
        self.envelope
            .as_ref()
            .expect("queued delivery has envelope")
    }

    /// The batch and the bytes it still holds. Its queue entry is released
    /// here either way.
    pub(crate) fn into_parts(mut self) -> (DeliveryEnvelope, HeldBytes) {
        let envelope = self.envelope.take().expect("queued delivery has envelope");
        (envelope, std::mem::take(&mut self.bytes))
    }
}

impl Drop for QueuedDelivery {
    fn drop(&mut self) {
        decrement_queue_depth(&self.queued_items, self.item_count);
    }
}

/// What a publish does when a subscriber's queue is full, by entry count or
/// by bytes.
///
/// `DropNew` is the default, so a slow subscriber costs itself records rather
/// than slowing the publisher.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SubQueuePolicy {
    /// Wait for room. Every publisher of the shard waits with it.
    Block,
    /// Drop the batch for this subscriber.
    DropNew,
    /// Treated as `DropNew`: a bounded channel cannot evict what it already holds.
    DropOld,
}

/// Subscriber-queue metrics, resolved once instead of per enqueue and dequeue.
/// Resolved on first use, which is after the broker installs its recorder.
pub(super) struct QueueMetrics {
    pub(super) len: metrics::Gauge,
    pub(super) enqueued: metrics::Counter,
    dequeued: metrics::Counter,
    /// Batches handed to a subscriber queue as a shared envelope.
    pub(super) shared_batch_handles: metrics::Counter,
}

pub(super) fn queue_metrics() -> &'static QueueMetrics {
    static METRICS: std::sync::OnceLock<QueueMetrics> = std::sync::OnceLock::new();
    METRICS.get_or_init(|| QueueMetrics {
        len: metrics::gauge!("felix_sub_queue_len"),
        enqueued: metrics::counter!("felix_sub_queue_enqueued_total"),
        dequeued: metrics::counter!("felix_sub_queue_dequeued_total"),
        shared_batch_handles: metrics::counter!("felix_sub_shared_batch_handles_total"),
    })
}

fn decrement_queue_depth(queued_items: &AtomicUsize, count: usize) {
    if queued_items
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |value| {
            value.checked_sub(count)
        })
        .is_ok()
    {
        let metrics = queue_metrics();
        metrics.len.decrement(count as f64);
        metrics.dequeued.increment(count as u64);
    }
}

#[cfg(test)]
mod tests;
