//! Publishing through a [`Connection`], and the producer ids idempotent publishes need.

use std::sync::Arc;

use anyhow::Result;
use felix_wire::Message;

use super::Connection;
use crate::publish::{IdempotentProducer, Publisher, PublisherInner};

impl Connection {
    /// A publisher over this client's publish streams.
    ///
    /// Cheap to make: every publisher from one client shares its streams and
    /// its in-flight byte budget.
    ///
    /// Under [`crate::PublishSharding::HashStream`] each shard of a stream
    /// gets a stream of its own, so one stream's shards spread across the
    /// client's connections while every publish to one shard keeps one
    /// writer. A keyed publish learns the stream's width from the broker
    /// once, on the first keyed publish to it.
    ///
    /// A publisher never re-sends, because a resend would reorder the stream.
    /// A publish to an in-memory shard that is moving to another broker is
    /// refused as `shard_unavailable` with reason `moving`, and nothing is
    /// written. That refusal is retryable: send the publish again, and it
    /// reaches the new owner once the routes name it.
    pub async fn publisher(&self) -> Result<crate::publish::Publisher> {
        Ok(self.publisher_handle())
    }

    /// The widths this client's publishers route keyed publishes by.
    pub(crate) fn publish_widths(&self) -> &Arc<crate::publish::StreamWidths> {
        &self.publish_widths
    }

    /// Whether this client took a publish that asked for no ack.
    pub(crate) fn sent_unacked(&self) -> bool {
        self.publish_admission.sent_unacked()
    }

    /// Whether the caller's handle is the only way left to publish here: no
    /// other holder of the client, and no `Publisher` made from it.
    pub(crate) fn is_unreachable_to_publishers(self: &Arc<Self>) -> bool {
        Arc::strong_count(self) == 1 && Arc::strong_count(&self.publish_workers) == 1
    }

    pub(crate) fn publisher_handle(&self) -> Publisher {
        let mut inner = PublisherInner::with_runtime_config(
            Arc::clone(&self.publish_workers),
            self.publish_sharding,
            Arc::clone(&self.publish_admission),
            self.publish_stream_hasher.clone(),
            Arc::clone(&self.publish_shard_streams),
            Arc::clone(&self.publish_widths),
            self.runtime_config.bench_embed_ts,
        );
        inner.pool_streams = self.publish_pool_streams.clone();
        inner.lanes = self.publish_lanes.clone();
        inner.finish_timeout = Some(self.runtime_config.finish_timeout);
        Publisher {
            cutoff: None,
            inner: Arc::new(inner),
        }
    }

    /// A producer id from the broker, for idempotent publishes.
    pub async fn producer_init(&self) -> Result<u64> {
        static REQUEST_IDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
        let request_id = REQUEST_IDS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        match self
            .group_round_trip(
                Message::ProducerInit { request_id },
                request_id,
                "producer_init refused",
            )
            .await?
        {
            Message::ProducerInitOk { producer_id, .. } => Ok(producer_id),
            other => Err(anyhow::anyhow!(
                "unexpected answer to producer_init: {:?}",
                std::mem::discriminant(&other)
            )),
        }
    }

    /// A producer whose publishes through this client land once, however
    /// many times they are sent. See [`crate::IdempotentProducer`].
    ///
    /// Bound to this one broker: a batch for a shard led elsewhere is refused
    /// with the leader's address, which a [`crate::Client`]'s producer
    /// follows and this one reports.
    ///
    /// The producer keeps a handle on this client, so it can be stored or
    /// moved into a task of its own.
    pub async fn idempotent_producer(self: &Arc<Self>) -> Result<IdempotentProducer> {
        let producer_id = self.producer_init().await?;
        Ok(IdempotentProducer::for_client(
            Arc::clone(self),
            producer_id,
        ))
    }
}
