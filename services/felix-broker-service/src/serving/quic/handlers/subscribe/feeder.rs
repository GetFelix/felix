//! Feeder task: drains the broker subscription queue into a writer lane.

use std::sync::{Arc, Weak};
use std::time::Instant;

use bytes::Bytes;
use felix_broker::{DeliveryEnvelope, HeldBytes, SubscriptionReceiver};

use crate::observability::tenants::TenantDelivery;
use crate::observability::timings;
use crate::serving::quic::handlers::publish::IdentityLimits;
use crate::serving::quic::handlers::subscribe::config::EventWriterConfig;
use crate::serving::quic::handlers::subscribe::egress::EgressBytes;
use crate::serving::quic::handlers::subscribe::lane::{LaneCommand, WireFrame, WriterLaneManager};
use crate::serving::quic::telemetry::{t_histogram, t_now_if, t_should_sample};

/// A batch this feeder assembled itself, in the frame shape the subscriber
/// negotiated, referencing payload and record-header [`Bytes`] zero-copy (#3440).
fn encode_batch(
    config: &EventWriterConfig,
    batch: &[Bytes],
    base_offset: Option<u64>,
    (skipped_before, skip_reason): (u64, felix_wire::SkipReason),
    publisher: Option<&Bytes>,
    timestamps: Option<&[u64]>,
    headers: Option<&[Option<Bytes>]>,
) -> felix_wire::Result<WireFrame> {
    let meta = felix_wire::binary::EventBatchMeta {
        base_offset,
        skipped_before,
        skip_reason,
        publisher: publisher
            .filter(|_| config.publisher_enabled)
            .map(Bytes::as_ref),
        timestamps: timestamps.filter(|_| config.timestamps_enabled),
        record_headers: headers.filter(|_| config.headers_enabled),
    };
    encode_batch_inner(batch, meta)
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn run_lane_feeder(
    mut event_rx: SubscriptionReceiver,
    manager: Weak<WriterLaneManager>,
    lane_idx: usize,
    connection_id: Option<u64>,
    config: EventWriterConfig,
    subscriptions: Arc<IdentityLimits>,
    delivery: TenantDelivery,
    mut revocation: Option<SubscriberRevocation>,
    // Resolves when the client stops the event stream or its connection ends.
    // On a quiet stream there is no write to fail and say so.
    gone: impl Future<Output = ()>,
) {
    let mut gone = std::pin::pin!(gone);
    let Some(share) = manager.upgrade().map(|manager| manager.egress.join()) else {
        subscriptions.release();
        return;
    };
    let mut revoked_frame = None;
    let mut revoked = {
        let revocable = revocation.as_ref().map(|r| r.revocable.clone());
        Box::pin(async move {
            match revocable {
                Some(revocable) => revocable.revoked().await,
                None => std::future::pending().await,
            }
        })
    };
    let max_events = config.max_events.max(1);
    let max_bytes = config.max_bytes.max(1);
    let _lane_flush_hints = (
        config.flush_max_items,
        config.flush_max_delay,
        config.max_bytes_per_write,
    );
    // A batch counts against the subscriber's queue bound until its frame is
    // handed to the lanes, and against this subscription's share of the
    // connection's egress budget from when the feeder takes it until the
    // frame is written. A broker-wide queue
    // bound, if set, covers it the whole way.
    let mut pending: Option<(DeliveryEnvelope, HeldBytes)> = None;
    let mut busy = false;

    loop {
        let (envelope, mut queued) = match pending.take() {
            Some(next) => next,
            // Revoke first: a subscription handed over from a replay can
            // start already revoked with batches queued, and none may go out.
            None => tokio::select! {
                biased;
                () = &mut revoked => {
                    revoked_frame = revoke(&config, revocation.take());
                    break;
                }
                next = event_rx.recv_held() => match next {
                    Some(next) => next,
                    None => break,
                },
                () = &mut gone => break,
            },
        };
        // Waits only on this subscription's own frames, so a stalled stream
        // holds up nobody else. Its broker queue fills and sheds meanwhile.
        let mut held = tokio::select! {
            biased;
            held = share.hold(envelope.record_bytes()) => held,
            () = &mut revoked => {
                revoked_frame = revoke(&config, revocation.take());
                break;
            }
        };
        // Given back at the end of this pass, once the frame is handed to the
        // lanes. Giving it back before encoding put the release on the
        // delivery path and cost single-publisher throughput.
        let mut subscriber = queued.take_subscriber();
        held.carry(queued);
        let first_enqueued_at = envelope.enqueued_at();
        let Some(manager) = manager.upgrade() else {
            break;
        };

        if envelope.len() > 1 || config.single_event_mode {
            let payloads = envelope.payloads();
            let payload_bytes = envelope.payload_bytes();
            // Blocks count against the frame limit only when the frame has them.
            let frame_bytes = if config.headers_enabled {
                envelope.record_bytes()
            } else {
                payload_bytes
            };
            if payloads.len() <= max_events && frame_bytes <= max_bytes {
                let prefix_start = t_now_if(t_should_sample());
                let frame = match envelope.shared_event_frame_as(config.shape()) {
                    Ok(frame) => frame,
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            subscriber_id = config.subscription_id,
                            "encode shared lane delivery failed"
                        );
                        continue;
                    }
                };
                if let Some(start) = prefix_start {
                    let prefix_ns = start.elapsed().as_nanos() as u64;
                    timings::record_sub_prefix_ns(prefix_ns);
                    t_histogram!("felix_broker_sub_prefix_build_ns").record(prefix_ns as f64);
                }
                enqueue_lane_frame(
                    &manager,
                    lane_idx,
                    config.subscription_id,
                    WireFrame::Single(frame),
                    payloads.len(),
                    envelope.base_offset(),
                    first_enqueued_at,
                    held,
                )
                .await;
                delivery.record(payloads.len(), payload_bytes);
                continue;
            }

            // The last piece carries the bytes: it is written after the others.
            let mut held = Some(held);
            let mut start = 0usize;
            while start < payloads.len() {
                let mut end = start;
                let mut bytes = 0usize;
                while end < payloads.len()
                    && end - start < max_events
                    && (end == start
                        || bytes.saturating_add(frame_len(&envelope, end, config.headers_enabled))
                            <= max_bytes)
                {
                    bytes = bytes.saturating_add(frame_len(&envelope, end, config.headers_enabled));
                    end += 1;
                }
                let batch = &payloads[start..end];
                // A split batch keeps its own base offset: the envelope's
                // offsets are contiguous, so this sub-batch begins `start`
                // records into the run. Only the first follows the skip.
                let skipped = if start == 0 {
                    (envelope.skipped_before(), envelope.skip_reason())
                } else {
                    (0, felix_wire::SkipReason::Removed)
                };
                let times = envelope
                    .timestamp_micros()
                    .map(|time| vec![time; batch.len()]);
                let encoded = encode_batch(
                    &config,
                    batch,
                    envelope.base_offset().map(|base| base + start as u64),
                    skipped,
                    envelope.publisher(),
                    times.as_deref(),
                    envelope
                        .record_headers()
                        .map(|headers| &headers[start..end]),
                );
                match encoded {
                    Ok(frame) => {
                        enqueue_lane_frame(
                            &manager,
                            lane_idx,
                            config.subscription_id,
                            frame,
                            batch.len(),
                            envelope.base_offset().map(|base| base + start as u64),
                            first_enqueued_at,
                            if end == payloads.len() {
                                held.take().unwrap_or_default()
                            } else {
                                EgressBytes::default()
                            },
                        )
                        .await;
                        delivery.record(batch.len(), bytes);
                    }
                    Err(err) => tracing::warn!(
                        error = %err,
                        subscriber_id = config.subscription_id,
                        "encode split lane delivery failed"
                    ),
                }
                start = end;
            }
            continue;
        }

        let first = envelope.payloads()[0].clone();

        let mut batch = Vec::with_capacity(max_events);
        let mut batch_bytes = frame_len(&envelope, 0, config.headers_enabled);
        batch.push(first);
        // Coalescing merges *separate* publishes into one frame, and their
        // offsets are only contiguous if nothing landed between them. One
        // `base_offset` describes the frame only while that holds, so a break in
        // the run ends the batch exactly as a byte or count limit would.
        let batch_base = envelope.base_offset();
        let batch_skipped = (envelope.skipped_before(), envelope.skip_reason());
        // One publisher describes the frame, so a different one ends it.
        let batch_publisher = envelope.publisher().cloned();
        // Each coalesced publish brings its own time.
        let mut batch_times = envelope
            .timestamp_micros()
            .filter(|_| config.timestamps_enabled)
            .map(|time| {
                let mut times = Vec::with_capacity(max_events);
                times.push(time);
                times
            });
        // Kept only for a subscriber that negotiated headers; each coalesced
        // publish is one record and brings its own block, or none. Built on
        // the first block, so a frame of header-less records allocates nothing.
        let mut batch_headers: Option<Vec<Option<Bytes>>> = None;
        if let Some(block) = block_of(&envelope, 0).filter(|_| config.headers_enabled) {
            let mut headers = Vec::with_capacity(max_events);
            headers.push(Some(block));
            batch_headers = Some(headers);
        }
        let mut expected_next = batch_base.map(|base| base + envelope.len() as u64);
        // Wait for more only while the previous batch found events already
        // queued behind its first, i.e. arrivals outpace this feeder. Otherwise a
        // lone event would sit out `flush_delay` for a batch that never fills.
        // One deadline for the whole batch: a per-recv timeout would let a
        // steady stream hold the first event until the count or byte cap.
        // A zero delay must not arm a timer at all: tokio rounds every deadline
        // up to its next 1 ms tick, so even `now + 0` can wait most of a ms.
        let deadline = (busy && !config.flush_delay.is_zero())
            .then(|| tokio::time::Instant::now() + config.flush_delay);
        let mut found_queued = false;

        while !config.single_event_mode && batch.len() < max_events && batch_bytes < max_bytes {
            let next = match event_rx.try_recv_held() {
                Ok(next) => {
                    found_queued = true;
                    Some(next)
                }
                Err(_) => match deadline {
                    Some(deadline) => {
                        // Nothing taken waits out the flush delay on the
                        // subscriber's bound.
                        drop(std::mem::take(&mut subscriber));
                        tokio::time::timeout_at(deadline, event_rx.recv_held())
                            .await
                            .ok()
                            .flatten()
                    }
                    None => None,
                },
            };
            let Some((envelope, mut next_held)) = next else {
                break;
            };
            let payload_len = frame_len(&envelope, 0, config.headers_enabled);
            let held_len = envelope.record_bytes();
            let ends_batch = envelope.len() != 1
                // Numbering this into the current frame would misreport it.
                || envelope.base_offset() != expected_next
                || (config.publisher_enabled && envelope.publisher() != batch_publisher.as_ref())
                // A frame carries a time for every event or for none.
                || (batch_times.is_some() && envelope.timestamp_micros().is_none())
                || batch_bytes.saturating_add(payload_len) > max_bytes;
            if ends_batch {
                pending = Some((envelope, next_held));
                break;
            }
            // A full share ends the frame rather than waiting with it unsent.
            let Some(more) = share.try_hold(held_len) else {
                pending = Some((envelope, next_held));
                break;
            };
            let payload = envelope.payloads()[0].clone();
            held.absorb(more);
            subscriber.absorb(next_held.take_subscriber());
            held.carry(next_held);
            batch_bytes += payload_len;
            if config.headers_enabled {
                match (block_of(&envelope, 0), batch_headers.as_mut()) {
                    (Some(block), Some(headers)) => {
                        headers.resize(batch.len(), None);
                        headers.push(Some(block));
                    }
                    (Some(block), None) => {
                        let mut headers = Vec::with_capacity(max_events);
                        headers.resize(batch.len(), None);
                        headers.push(Some(block));
                        batch_headers = Some(headers);
                    }
                    (None, _) => {}
                }
            }
            batch.push(payload);
            if let (Some(times), Some(time)) = (batch_times.as_mut(), envelope.timestamp_micros()) {
                times.push(time);
            }
            expected_next = expected_next.map(|next| next + 1);
        }
        busy = found_queued;
        if let Some(headers) = batch_headers.as_mut() {
            headers.resize(batch.len(), None);
        }

        let sample = t_should_sample();
        let enqueue_start = t_now_if(sample);
        let prefix_start = t_now_if(sample);
        // A lone record goes out in the frame its other subscribers share,
        // encoded once for all of them rather than once each.
        let encoded = if batch.len() == 1 {
            envelope
                .shared_event_frame_as(config.shape())
                .map(WireFrame::Single)
        } else {
            encode_batch(
                &config,
                &batch,
                batch_base,
                batch_skipped,
                batch_publisher.as_ref(),
                batch_times.as_deref(),
                batch_headers.as_deref(),
            )
        };
        let frame = match encoded {
            Ok(frame) => frame,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    subscriber_id = config.subscription_id,
                    "encode lane delivery failed"
                );
                continue;
            }
        };
        if let Some(start) = prefix_start {
            let prefix_ns = start.elapsed().as_nanos() as u64;
            timings::record_sub_prefix_ns(prefix_ns);
            t_histogram!("felix_broker_sub_prefix_build_ns").record(prefix_ns as f64);
        }

        enqueue_lane_frame(
            &manager,
            lane_idx,
            config.subscription_id,
            frame,
            batch.len(),
            batch_base,
            first_enqueued_at,
            held,
        )
        .await;
        delivery.record(batch.len(), batch_bytes);
        if let Some(start) = enqueue_start {
            let enqueue_ns = start.elapsed().as_nanos() as u64;
            t_histogram!("broker_sub_lane_enqueue_ns", "lane" => lane_idx.to_string())
                .record(enqueue_ns as f64);
        }
    }
    if let Some(manager) = manager.upgrade() {
        // A lag or a loss outranks a move: following the move would hide
        // the records dropped before it.
        let last = match (event_rx.lag_ended(), event_rx.moved()) {
            _ if revoked_frame.is_some() => revoked_frame,
            _ if event_rx.reached_end() => config
                .end
                .and_then(|end| ended_frame(config.subscription_id, end)),
            _ if event_rx.loss_ended() => dropped_frame(config.subscription_id),
            (Some(resume_from), _) => lagged_frame(config.subscription_id, resume_from),
            (None, Some(moved)) => match shard_moved_frame(config.subscription_id, moved) {
                Ok(frame) => Some(frame),
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        subscriber_id = config.subscription_id,
                        "encode shard_moved failed"
                    );
                    None
                }
            },
            (None, None) if event_rx.deleted() => stream_deleted_frame(config.subscription_id),
            _ => None,
        };
        // The lane forgets the subscriber when it handles this, after the
        // deliveries queued ahead of it. Forgetting it here instead would
        // race those deliveries, which the lane routes by that mapping.
        let unregistered = manager
            .enqueue(
                lane_idx,
                LaneCommand::Unregister {
                    subscriber_id: config.subscription_id,
                    connection_id,
                    last,
                },
            )
            .await
            .is_ok();
        if !unregistered {
            manager.unregister_subscriber(config.subscription_id, connection_id);
        }
    }
    subscriptions.release();
}

/// The headers block of record `index`, if it has one.
fn block_of(envelope: &DeliveryEnvelope, index: usize) -> Option<Bytes> {
    envelope.record_headers()?[index].clone()
}

/// What record `index` adds to a frame: its payload, and its block when the
/// subscriber negotiated headers.
fn frame_len(envelope: &DeliveryEnvelope, index: usize, headers: bool) -> usize {
    let block = if headers {
        envelope
            .record_headers()
            .and_then(|headers| headers[index].as_ref())
            .map_or(0, Bytes::len)
    } else {
        0
    };
    envelope.payloads()[index].len() + block
}

/// Average payload + header size per record above which zero-copy `Parts`
/// encoding beats contiguous buffer encoding (measured crossover in release
/// mode is ~1.5 KiB/record: 1.25x faster at 2 KiB, 2.4x at 4 KiB, 12x at
/// 16 KiB, while tiny records avoid per-chunk atomic refcount overhead).
const ZERO_COPY_PARTS_MIN_AVG_BYTES: usize = 1536;

fn encode_batch_inner(
    batch: &[Bytes],
    meta: felix_wire::binary::EventBatchMeta<'_>,
) -> felix_wire::Result<WireFrame> {
    let payload_bytes: usize = batch.iter().map(Bytes::len).sum();
    let header_bytes: usize = meta
        .record_headers
        .map_or(0, |blocks| blocks.iter().flatten().map(Bytes::len).sum());
    let total = payload_bytes.saturating_add(header_bytes);
    if total >= batch.len().saturating_mul(ZERO_COPY_PARTS_MIN_AVG_BYTES) {
        felix_wire::binary::encode_shared_event_batch_parts_with_meta(batch, meta)
            .map(WireFrame::Parts)
    } else {
        felix_wire::binary::encode_shared_event_batch_bytes_with_meta(batch, meta)
            .map(WireFrame::Single)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn enqueue_lane_frame(
    manager: &WriterLaneManager,
    lane_idx: usize,
    subscriber_id: u64,
    frame: WireFrame,
    item_count: usize,
    base_offset: Option<u64>,
    first_enqueued_at: Instant,
    held: EgressBytes,
) {
    let cmd = LaneCommand::Delivery {
        subscriber_id,
        frame,
        item_count,
        base_offset,
        first_enqueued_at,
        enqueue_at: Instant::now(),
        held,
    };
    // Fails only once the connection's lanes are gone, and its subscriptions
    // with them.
    let _ = manager.enqueue(lane_idx, cmd).await;
}

fn revoke(config: &EventWriterConfig, revocation: Option<SubscriberRevocation>) -> Option<Bytes> {
    tracing::info!(
        subscriber_id = config.subscription_id,
        "ending a subscription: its credential was revoked"
    );
    revocation.map(|r| r.last_frame)
}

/// What ends a subscription when the credential it was opened with is
/// revoked, and the frame that tells the subscriber so.
pub(crate) struct SubscriberRevocation {
    pub(crate) revocable: crate::serving::revocation::Revocable,
    pub(crate) last_frame: Bytes,
}

/// The last frame of a subscription whose shard moved away.
pub(super) fn shard_moved_frame(
    subscription_id: u64,
    moved: &felix_broker::ShardMoved,
) -> felix_wire::Result<Bytes> {
    let message = felix_wire::Message::ShardMoved {
        subscription_id,
        resume_from: moved.resume_from,
        node_id: moved.to.node_id.clone(),
        addr: moved.to.addr.clone(),
        generation: moved.to.generation,
    };
    Ok(message.encode()?.encode())
}

/// The last frame of a subscription whose stream was deleted.
fn stream_deleted_frame(subscription_id: u64) -> Option<Bytes> {
    let message = felix_wire::Message::StreamDeleted { subscription_id };
    match message.encode() {
        Ok(frame) => Some(frame.encode()),
        Err(err) => {
            tracing::warn!(error = %err, subscription_id, "encode stream_deleted failed");
            None
        }
    }
}

/// The last frame of a subscription whose queue dropped records.
pub(super) fn lagged_frame(subscription_id: u64, resume_from: u64) -> Option<Bytes> {
    metrics::counter!("felix_subscription_lagged_total").increment(1);
    encode_lagged(subscription_id, resume_from)
}

/// `lagged_frame` without counting, for a caller replacing a lagged frame
/// that was already counted.
pub(super) fn encode_lagged(subscription_id: u64, resume_from: u64) -> Option<Bytes> {
    let message = felix_wire::Message::SubscriptionLagged {
        subscription_id,
        resume_from,
    };
    match message.encode() {
        Ok(frame) => Some(frame.encode()),
        Err(err) => {
            tracing::warn!(error = %err, subscription_id, "encode subscription_lagged failed");
            None
        }
    }
}

/// The last frame of an in-memory subscription that had records dropped.
pub(super) fn dropped_frame(subscription_id: u64) -> Option<Bytes> {
    metrics::counter!("felix_subscription_dropped_total").increment(1);
    encode_dropped(subscription_id)
}

/// `dropped_frame` without counting, for a caller replacing a frame that was
/// already counted.
pub(super) fn encode_dropped(subscription_id: u64) -> Option<Bytes> {
    let message = felix_wire::Message::SubscriptionDropped { subscription_id };
    match message.encode() {
        Ok(frame) => Some(frame.encode()),
        Err(err) => {
            tracing::warn!(error = %err, subscription_id, "encode subscription_dropped failed");
            None
        }
    }
}

/// The last frame of a subscription that reached the `end` it asked for.
fn ended_frame(subscription_id: u64, end: u64) -> Option<Bytes> {
    let message = felix_wire::Message::SubscriptionEnded {
        subscription_id,
        end,
    };
    match message.encode() {
        Ok(frame) => Some(frame.encode()),
        Err(err) => {
            tracing::warn!(error = %err, subscription_id, "encode subscription_ended failed");
            None
        }
    }
}
