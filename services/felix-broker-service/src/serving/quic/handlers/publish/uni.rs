//! Publish handlers for uni-directional streams (fire-and-forget, no acks).

#[cfg(feature = "telemetry")]
use std::sync::atomic::Ordering;

use anyhow::{Context, Result};
use felix_authz::Action;
use felix_broker::Broker;
use felix_wire::Frame;

use crate::serving::auth::AuthContext;
use crate::serving::quic::handlers::publish::headers::publishable;
use crate::serving::quic::handlers::publish::ingress::enqueue_tenant_publish;
use crate::serving::quic::handlers::publish::route::{
    publish_target, resolve_publish_shard, resolve_route,
};
use crate::serving::quic::handlers::publish::{PublishContext, PublishJob, StreamHandleCache};
use crate::serving::quic::telemetry::{
    count_publish, count_publish_accepted, log_decode_error, payload_len_sum,
};

pub(crate) async fn handle_binary_publish_batch_uni(
    broker: &Broker,
    stream_cache: &mut StreamHandleCache,
    stream_cache_key: &mut String,
    publish_ctx: &PublishContext,
    frame: &Frame,
    auth_ctx: Option<&AuthContext>,
) -> Result<bool> {
    let batch = match felix_wire::binary::decode_publish_batch(frame)
        .context("decode binary publish batch")
    {
        Ok(batch) => batch,
        Err(err) => {
            #[cfg(feature = "telemetry")]
            {
                let counters = crate::serving::quic::telemetry::frame_counters();
                counters.frames_in_err.fetch_add(1, Ordering::Relaxed);
                counters.pub_frames_in_err.fetch_add(1, Ordering::Relaxed);
                counters.pub_batches_in_err.fetch_add(1, Ordering::Relaxed);
            }
            log_decode_error("uni_binary_publish_batch", &err, frame);
            return Err(err);
        }
    };
    let auth_ctx = match auth_ctx {
        Some(ctx) => ctx,
        None => return Ok(false),
    };
    if auth_ctx.tenant_id() != batch.tenant_id {
        return Ok(false);
    }
    if !auth_ctx.allows_stream(Action::StreamPublish, &batch.namespace, &batch.stream) {
        return Ok(false);
    }
    #[cfg(feature = "telemetry")]
    {
        let counters = crate::serving::quic::telemetry::frame_counters();
        counters.pub_frames_in_ok.fetch_add(1, Ordering::Relaxed);
        counters.pub_batches_in_ok.fetch_add(1, Ordering::Relaxed);
        counters
            .pub_items_in_ok
            .fetch_add(batch.payloads.len() as u64, Ordering::Relaxed);
    }
    // No reply channel on a uni stream: a named shard the stream does not
    // have drops the batch.
    let Ok(shard) = resolve_publish_shard(
        publish_ctx,
        &batch.tenant_id,
        &batch.namespace,
        &batch.stream,
        batch.key.as_deref(),
        batch.shard,
    ) else {
        // The router counted the refusal.
        return Ok(true);
    };
    let Ok(target) = publish_target(
        resolve_route(
            broker,
            publish_ctx.authority(),
            stream_cache,
            stream_cache_key,
            &batch.tenant_id,
            &batch.namespace,
            &batch.stream,
            shard,
        )
        .await,
        publish_ctx,
        &batch.tenant_id,
        &batch.namespace,
        &batch.stream,
        shard,
        // Fire-and-forget: the owner is told no acknowledgement is expected, the
        // same contract the client gave this broker.
        felix_wire::internal::AckMode::None,
        &auth_ctx.forward_credential(),
    ) else {
        // The router counted the refusal.
        return Ok(true);
    };
    // No reply channel on a uni stream: refused headers drop the batch.
    let headers = match publishable(batch.record_headers) {
        Ok(headers) => headers,
        Err(err) => {
            count_publish("error");
            tracing::warn!(error = %err, "dropping a publish batch with refused headers");
            return Ok(true);
        }
    };
    let payloads = batch.payloads;
    let payload_bytes = payload_len_sum(&payloads);
    match enqueue_tenant_publish(
        publish_ctx,
        &batch.tenant_id,
        PublishJob {
            headers,
            target,
            payloads,
            response: None,
            acked_on_enqueue: false,
            admission_permit: None,
            fenced: None,
            publisher: auth_ctx.publisher.clone(),
        },
        publish_ctx.overflow_policy(),
        None,
    )
    .await
    {
        Ok(true) => {
            count_publish_accepted("accepted", payload_bytes);
        }
        Ok(false) => {
            count_publish("dropped");
        }
        Err(_) => {
            count_publish("error");
            return Ok(false);
        }
    }
    Ok(true)
}
