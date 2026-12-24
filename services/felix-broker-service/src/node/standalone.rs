//! A standalone broker's shards without the rest of the process: no listener
//! and no control plane. For tests and tools that build a broker themselves,
//! since a durable stream is served by its Raft group and no other way.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use felix_broker::Broker;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use super::{StandaloneEngine, start_standalone_engine};
use crate::serving::direct_publish::{
    DirectPublishError, LocalTarget, Resolution, publish_direct, resolve_publish,
};
use crate::serving::quic::ClusterContext;
use crate::shards::routing::{IngressRouter, StreamEngine};

/// How long a shard may take to be led, and a publish to commit. Both take
/// milliseconds on a group of one; a loaded machine gets the rest.
const PATIENCE: Duration = Duration::from_secs(30);

/// `broker`'s shards, each a Raft group of one, and the feed that opens a
/// group for whatever the broker registers.
///
/// Dropping it stops the feed. [`Self::shutdown`] also closes the logs.
#[doc(hidden)]
pub struct StandaloneGroups {
    broker: Arc<Broker>,
    engine: StandaloneEngine,
    stop: CancellationToken,
    writers: TaskTracker,
}

impl StandaloneGroups {
    /// Start the groups for `broker`, which needs durable storage and a cache
    /// that keeps a log. Call it before anything registers.
    pub fn start(broker: &Arc<Broker>) -> Result<Self> {
        Self::start_with(broker, None, None)
    }

    /// [`Self::start`]. With `serving` the broker routes by shard, as a
    /// cluster member does; a bare standalone broker takes every stream as one
    /// shard wide. `cache_snapshot_every` replaces the default number of
    /// entries between a cache shard's snapshots.
    pub fn start_with(
        broker: &Arc<Broker>,
        serving: Option<Arc<IngressRouter>>,
        cache_snapshot_every: Option<u64>,
    ) -> Result<Self> {
        // A lone broker has no older peer to hold these back, as the binary
        // starts it.
        broker.allow_raft_follower_reads_when(|| true);
        broker.allow_raft_record_headers_when(|| true);
        broker.allow_raft_batch_entries_when(|| true);
        let stop = CancellationToken::new();
        let writers = TaskTracker::new();
        let engine =
            start_standalone_engine(broker, serving, cache_snapshot_every, &stop, &writers)?;
        Ok(Self {
            broker: Arc::clone(broker),
            engine,
            stop,
            writers,
        })
    }

    /// The engine that serves the groups.
    pub fn engine(&self) -> &Arc<StreamEngine> {
        &self.engine.engine
    }

    /// The cluster context a listener serves these groups with.
    pub fn cluster(&self) -> ClusterContext {
        ClusterContext {
            engine: Arc::clone(self.engine()),
            ..Default::default()
        }
    }

    /// Wait until the shard's group leads, and return where a publish to it
    /// goes. A durable stream needs `replication_factor: Some(1)`: a group
    /// never forms for one that names none.
    pub async fn served(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<LocalTarget> {
        let metadata = self
            .broker
            .stream_metadata(tenant_id, namespace, stream)
            .await;
        anyhow::ensure!(
            metadata.is_none_or(|stream| !stream.durable || stream.replication_factor.is_some()),
            "{stream} was registered without a replication factor, so no group forms for it"
        );
        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            let resolved = resolve_publish(
                &self.broker,
                self.engine().serving().map(|ingress| &**ingress),
                None,
                Some(self.engine()),
                tenant_id,
                namespace,
                stream,
                None,
                Some(shard),
            )
            .await;
            match resolved {
                Ok(Resolution::Local(target)) => return Ok(target),
                Ok(Resolution::Forward(owner)) => {
                    anyhow::bail!("{stream} shard {shard} is led by {}", owner.node_id)
                }
                // A stream registered since the feed's last pass has no group
                // yet, and is answered as one that does not exist.
                Err(refused)
                    if tokio::time::Instant::now() < deadline
                        && (refused.retry == felix_wire::RetryClass::Retry
                            || self
                                .broker
                                .stream_exists(tenant_id, namespace, stream)
                                .await) =>
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                Err(refused) => {
                    anyhow::bail!("{stream} shard {shard} is not served: {}", refused.message)
                }
            }
        }
    }

    /// Publish `payloads` to the shard as one batch, as a client's publish is
    /// written, and return the first record's offset once it is answered.
    /// `None` on an in-memory stream.
    pub async fn publish(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
        payloads: &[Bytes],
    ) -> Result<Option<u64>> {
        let target = self.served(tenant_id, namespace, stream, shard).await?;
        publish_direct(
            &self.broker,
            self.engine().serving().map(|ingress| &**ingress),
            self.engine(),
            target,
            payloads,
            None,
            PATIENCE,
        )
        .await
        .map_err(|err| match err {
            DirectPublishError::NotWritten(err) => err.context("nothing was written"),
            DirectPublishError::OutcomeUnknown(err) => err.context("the outcome is unknown"),
        })
        .with_context(|| format!("publish to {stream} shard {shard}"))
    }

    /// Stop the groups and close their logs, so the data directory can be
    /// opened again. Call it before `Broker::shutdown_storage`. False if a
    /// member did not close cleanly.
    pub async fn shutdown(&self) -> bool {
        self.stop.cancel();
        self.writers.close();
        self.writers.wait().await;
        self.engine.shutdown().await
    }
}

/// A fixture that ends by aborting its server does not leave the feed
/// running.
impl Drop for StandaloneGroups {
    fn drop(&mut self) {
        self.stop.cancel();
        self.writers.close();
    }
}

#[cfg(test)]
mod tests;
