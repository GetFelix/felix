//! Encoding a publish, admitting it, and handing it to a stream's writer.
//!
//! Every publish is a binary batch frame.

use std::borrow::Cow;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use anyhow::Context;
use felix_wire::AckMode;

use super::widths::Width;
use super::writer::PublishRequest;
use super::{AckOutcome, Publisher};
use crate::answer;
#[cfg(feature = "telemetry")]
use crate::telemetry::frame_counters;
#[cfg(feature = "telemetry")]
use crate::telemetry::maybe_append_publish_ts;
#[cfg(feature = "telemetry")]
use crate::timings;

impl Publisher {
    /// `payloads` with the bench send time appended to each, when this
    /// publisher embeds it. Borrowed otherwise, so a `Client` that may send
    /// the batch again keeps it without copying every record.
    pub(super) fn stamped<'a>(&self, payloads: &'a [Vec<u8>]) -> Cow<'a, [Vec<u8>]> {
        // Without telemetry nothing is appended, so there is nothing to copy for.
        #[cfg(feature = "telemetry")]
        if self.inner.bench_embed_ts {
            return Cow::Owned(
                payloads
                    .iter()
                    .map(|payload| {
                        let mut stamped = Vec::with_capacity(payload.len() + 8);
                        stamped.extend_from_slice(payload);
                        maybe_append_publish_ts(stamped, true)
                    })
                    .collect(),
            );
        }
        Cow::Borrowed(payloads)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn publish_batch_binary_inner(
        &self,
        key: Option<&[u8]>,
        shard: Option<u32>,
        width: Option<Arc<Width>>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payloads: &[Vec<u8>],
    ) -> AckOutcome {
        let worker = self
            .route_by(tenant_id, namespace, stream, key, shard, width)
            .await?;
        let payloads = self.stamped(payloads);
        self.inner.admission.note(AckMode::None);
        #[cfg(feature = "telemetry")]
        let sample = crate::telemetry::t_should_sample();
        #[cfg(not(feature = "telemetry"))]
        let sample = false;
        #[cfg(not(feature = "telemetry"))]
        let _ = sample;
        #[cfg(feature = "telemetry")]
        let start = crate::telemetry::t_now_if(sample);
        let (bytes, stats) = felix_wire::binary::encode_publish_batch_bytes_with_stats_keyed(
            key, tenant_id, namespace, stream, &payloads,
        )?;
        #[cfg(not(feature = "telemetry"))]
        let _ = stats;
        #[cfg(feature = "telemetry")]
        if let Some(start) = start {
            let encode_ns = start.elapsed().as_nanos() as u64;
            timings::record_encode_ns(encode_ns);
            timings::record_binary_encode_ns(encode_ns);
            t_histogram!("felix_client_encode_ns").record(encode_ns as f64);
        }
        #[cfg(feature = "telemetry")]
        if stats.reallocs > 0 {
            let counters = frame_counters();
            counters
                .binary_encode_reallocs
                .fetch_add(stats.reallocs, Ordering::Relaxed);
        }
        let permit = self
            .before_sending(ROOM, pin!(self.inner.admission.acquire(bytes.len())))
            .await?;
        let (response_tx, response_rx) = answer::for_write(WRITER_STOPPED);
        #[cfg(feature = "telemetry")]
        let enqueue_start = crate::telemetry::t_now_if(sample);
        let request = PublishRequest::BinaryBytes {
            bytes,
            item_count: payloads.len(),
            sample,
            declaration: worker.declaration.clone(),
            ack: AckMode::None,
            request_id: None,
            _permit: permit,
            response: response_tx,
        };
        self.before_sending(
            QUEUE,
            pin!(async {
                worker
                    .tx
                    .send(request)
                    .await
                    .context("enqueue binary batch")
            }),
        )
        .await?;
        #[cfg(feature = "telemetry")]
        if let Some(start) = enqueue_start {
            let enqueue_ns = start.elapsed().as_nanos() as u64;
            timings::record_publish_enqueue_wait_ns(enqueue_ns);
            t_histogram!("client_pub_enqueue_wait_ns").record(enqueue_ns as f64);
        }
        self.answered(response_rx).await
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn publish_batch_binary_acked_inner(
        &self,
        key: Option<&[u8]>,
        shard: Option<u32>,
        width: Option<Arc<Width>>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        payloads: &[Vec<u8>],
        ack: AckMode,
    ) -> AckOutcome {
        if ack == AckMode::None {
            return self
                .publish_batch_binary_inner(
                    key, shard, width, tenant_id, namespace, stream, payloads,
                )
                .await;
        }
        let worker = self
            .route_by(tenant_id, namespace, stream, key, shard, width)
            .await?;
        let payloads = self.stamped(payloads);
        let request_id = worker.request_counter.fetch_add(1, Ordering::Relaxed);
        #[cfg(feature = "telemetry")]
        let sample = crate::telemetry::t_should_sample();
        #[cfg(not(feature = "telemetry"))]
        let sample = false;
        #[cfg(not(feature = "telemetry"))]
        let _ = sample;
        #[cfg(feature = "telemetry")]
        let start = crate::telemetry::t_now_if(sample);
        let bytes = felix_wire::binary::encode_acked_publish_batch_bytes_keyed(
            request_id, ack, key, tenant_id, namespace, stream, &payloads,
        )?;
        #[cfg(feature = "telemetry")]
        if let Some(start) = start {
            let encode_ns = start.elapsed().as_nanos() as u64;
            timings::record_encode_ns(encode_ns);
            timings::record_binary_encode_ns(encode_ns);
            t_histogram!("felix_client_encode_ns").record(encode_ns as f64);
        }
        let permit = self
            .before_sending(ROOM, pin!(self.inner.admission.acquire(bytes.len())))
            .await?;
        let (response_tx, response_rx) = answer::for_write(WRITER_STOPPED);
        #[cfg(feature = "telemetry")]
        let enqueue_start = crate::telemetry::t_now_if(sample);
        let request = PublishRequest::BinaryBytes {
            bytes,
            item_count: payloads.len(),
            sample,
            declaration: worker.declaration.clone(),
            ack,
            request_id: Some(request_id),
            _permit: permit,
            response: response_tx,
        };
        self.before_sending(
            QUEUE,
            pin!(async {
                worker
                    .tx
                    .send(request)
                    .await
                    .context("enqueue acked binary batch")
            }),
        )
        .await?;
        #[cfg(feature = "telemetry")]
        if let Some(start) = enqueue_start {
            let enqueue_ns = start.elapsed().as_nanos() as u64;
            timings::record_publish_enqueue_wait_ns(enqueue_ns);
            t_histogram!("client_pub_enqueue_wait_ns").record(enqueue_ns as f64);
        }
        let answer = self.answered(response_rx).await;
        self.forget_width_if_gone(tenant_id, namespace, stream, key, &answer);
        answer
    }

    /// A batch to the shard the caller named, on that shard's writer, under
    /// `EXT_PUBLISH_SHARD`.
    pub(super) async fn publish_batch_binary_on_shard(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        payloads: &[Vec<u8>],
        ack: AckMode,
    ) -> AckOutcome {
        let worker = self
            .route_to_shard(tenant_id, namespace, stream, shard)
            .await?;
        let payloads = self.stamped(payloads);
        self.inner.admission.note(ack);
        let request_id =
            (ack != AckMode::None).then(|| worker.request_counter.fetch_add(1, Ordering::Relaxed));
        let bytes = felix_wire::binary::encode_publish_batch_bytes_with_headers(
            request_id.map(|id| (id, ack)),
            None,
            Some(shard),
            None,
            tenant_id,
            namespace,
            stream,
            &payloads,
            &vec![None; payloads.len()],
        )?;
        let permit = self
            .before_sending(ROOM, pin!(self.inner.admission.acquire(bytes.len())))
            .await?;
        let (response_tx, response_rx) = answer::for_write(WRITER_STOPPED);
        let request = PublishRequest::BinaryBytes {
            bytes,
            item_count: payloads.len(),
            sample: false,
            declaration: None,
            ack,
            request_id,
            _permit: permit,
            response: response_tx,
        };
        self.before_sending(
            QUEUE,
            pin!(async {
                worker
                    .tx
                    .send(request)
                    .await
                    .context("enqueue publish to a named shard")
            }),
        )
        .await?;
        self.answered(response_rx).await
    }
}

/// What a publish cut off before it was sent was doing.
pub(super) const ROOM: &str = "waiting for room in the publish budget";
pub(super) const QUEUE: &str = "waiting for room in the publish queue";

/// Why a publish has no answer when its writer stopped first, as when
/// [`Publisher::finish`] times out and aborts the writer.
pub(super) const WRITER_STOPPED: &str = "the publish stream was stopped before the broker answered";

/// Counts a publish whose caller went away between the enqueue and the answer.
///
/// Cancelling a publish -- a `timeout`, a losing `select!` branch -- after it
/// has been handed to the worker does not cancel the publish. The record is
/// sent, and very likely lands; the only thing lost is the caller learning so.
/// That is inherent to any cancelled network call and not a defect, but it does
/// mean a timeout must not be read as "it did not happen": the outcome is
/// unknown, which is the same position a failed acknowledgement leaves you in.
///
/// Nothing can report this to the caller -- their future is gone -- so it is
/// reported to the operator instead. A publisher that cancels under load shows
/// up here, and records nobody thinks they published have somewhere to be
/// explained from.
pub(super) struct CancelledAfterEnqueue(bool);

impl CancelledAfterEnqueue {
    pub(super) fn armed() -> Self {
        Self(true)
    }

    pub(super) fn answered(mut self) {
        self.0 = false;
    }
}

impl Drop for CancelledAfterEnqueue {
    fn drop(&mut self) {
        if self.0 {
            t_counter!("felix_client_publish_cancelled_after_enqueue_total").increment(1);
        }
    }
}
