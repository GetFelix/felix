//! What this broker keeps for a shard it serves: the readers it ends when it
//! stops, and the limits and helpers the Raft engine and memory groups share.
//!
//! Opening, leading and handing off a shard belongs to the engine. This module
//! used to hold the shard lifecycle that did it for the stores the engine does
//! not run. The engine runs every shard now, so none is left.
pub mod fence;
pub mod metrics;

use felix_common::random::HashMap;
use std::sync::Arc;
use tokio::time::Instant;

use crate::shards::{ShardKey, ShardKind};

/// The most often a shard's held-open warning is logged.
pub(crate) const HELD_WARN_EVERY: std::time::Duration = std::time::Duration::from_secs(30);

/// When each key last logged a warning, so a fault that repeats every pass
/// does not log every pass.
#[derive(Debug, Default)]
pub(crate) struct WarnThrottle(HashMap<ShardKey, Instant>);

impl WarnThrottle {
    /// Whether `key` may log now, noting that it did if so.
    pub(crate) fn due(&mut self, key: &ShardKey) -> bool {
        let now = Instant::now();
        match self.0.get(key) {
            Some(last) if now.duration_since(*last) < HELD_WARN_EVERY => false,
            _ => {
                self.0.insert(key.clone(), now);
                true
            }
        }
    }

    /// `key` stopped faulting.
    pub(crate) fn clear(&mut self, key: &ShardKey) {
        self.0.remove(key);
    }
}

/// How long ending a shard's readers waits for writes already in flight. A
/// write inside the fence is a commit and a fanout, normally milliseconds.
pub(crate) const QUIESCE_BOUND: std::time::Duration = std::time::Duration::from_secs(2);

/// Where a reader of a shard this broker stopped serving resumes: nowhere
/// named, so the client finds the shard again through its entry broker.
pub(crate) fn no_owner(generation: u64) -> felix_broker::ShardHandoff {
    felix_broker::ShardHandoff {
        node_id: None,
        addr: None,
        generation,
    }
}

/// Ends the readers of a released shard, for the stores that serve them.
#[derive(Clone)]
pub struct ShardReaders {
    broker: std::sync::Arc<felix_broker::Broker>,
    endpoints: Option<Arc<crate::cluster::client_endpoints::ClientEndpoints>>,
}

impl ShardReaders {
    pub fn new(broker: std::sync::Arc<felix_broker::Broker>) -> Self {
        Self {
            broker,
            endpoints: None,
        }
    }

    /// Where to look up the next owner's client address for a moved reader.
    pub fn with_endpoints(
        mut self,
        endpoints: Arc<crate::cluster::client_endpoints::ClientEndpoints>,
    ) -> Self {
        self.endpoints = Some(endpoints);
        self
    }

    /// End the readers of the shards this broker may no longer serve, until
    /// `shutdown`: those `engine` serves in memory.
    ///
    /// A lapsed lease means another broker may lead these shards by now, so a
    /// reader here could be following a log the new leader has moved past.
    /// Each subscription and watch ends the way a moved one does, with where
    /// to resume and no named owner, and the client finds the shard again
    /// through its entry broker. New reads are refused until the lease comes
    /// back (`redirect_for`).
    pub(crate) async fn watch_leadership(
        self,
        lease: Option<Arc<crate::cluster::lease::LeaseState>>,
        engine: Option<Arc<dyn crate::shards::routing::EngineShards>>,
        shutdown: tokio_util::sync::CancellationToken,
    ) {
        let Some(lease) = lease else {
            return;
        };
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return,
                _ = lease.lapsed() => {
                    let mut led: Vec<(ShardKey, u64)> = Vec::new();
                    if let Some(engine) = &engine {
                        led.extend(engine.memory_servable());
                    }
                    led.sort();
                    for (key, generation) in led {
                        self.end(&key, Some(no_owner(generation)), false).await;
                    }
                }
            }
        }
    }

    /// Close everything the broker holds open for the shard.
    pub(crate) async fn close(
        &self,
        key: &ShardKey,
        handoff: Option<felix_broker::ShardHandoff>,
    ) -> anyhow::Result<()> {
        let closed = match key.kind {
            ShardKind::Stream => {
                self.broker
                    .close_stream_shard(
                        &key.tenant_id,
                        &key.namespace,
                        &key.stream,
                        key.shard,
                        handoff.map(|to| self.with_addr(to)),
                    )
                    .await
            }
            ShardKind::Cache => {
                self.broker
                    .close_cache_shard(&key.tenant_id, &key.namespace, &key.stream, key.shard)
                    .await
            }
        };
        closed.map_err(|err| anyhow::Error::new(err).context("close shard"))
    }

    /// `to` with the next owner's client address filled in, when the cluster
    /// publishes one.
    fn with_addr(&self, mut to: felix_broker::ShardHandoff) -> felix_broker::ShardHandoff {
        if to.addr.is_none()
            && let (Some(node_id), Some(endpoints)) = (&to.node_id, &self.endpoints)
        {
            to.addr = endpoints.redirect_addr(node_id);
        }
        to
    }

    async fn end(&self, key: &ShardKey, handoff: Option<felix_broker::ShardHandoff>, quiet: bool) {
        let handoff = handoff.map(|to| self.with_addr(to));
        let ended = match key.kind {
            ShardKind::Stream => {
                self.broker
                    .end_subscriptions(
                        &key.tenant_id,
                        &key.namespace,
                        &key.stream,
                        key.shard,
                        handoff,
                    )
                    .await
            }
            ShardKind::Cache => {
                let moved = match handoff {
                    Some(to) => Some(felix_broker::ShardMoved {
                        resume_from: self.cache_tail(key, quiet).await,
                        to,
                    }),
                    None => None,
                };
                self.broker.cache_watches().map_or(0, |hub| {
                    hub.end_shard(
                        &key.tenant_id,
                        &key.namespace,
                        &key.stream,
                        key.shard,
                        moved,
                    )
                })
            }
        };
        if ended > 0 {
            tracing::info!(
                kind = ?key.kind,
                name = %key.stream,
                shard = key.shard,
                ended,
                "ended readers of a shard this broker no longer serves",
            );
        }
    }

    /// Where a moved cache watch resumes: the shard log's tail, but only once
    /// the writes in flight have landed. A change still being applied could
    /// otherwise sit below the tail and reach no watcher, and resuming from
    /// the watch's own last offset is gapless anyway.
    async fn cache_tail(&self, key: &ShardKey, quiet: bool) -> Option<u64> {
        use felix_storage::log::AppendOnlyLog;
        if !quiet {
            return None;
        }
        let log = self
            .broker
            .cache()
            .shard_log(&key.tenant_id, &key.namespace, &key.stream, key.shard)
            .await?;
        log.tail_offset().await.ok()
    }
}

/// Whether an open was refused for want of its tenant's encryption key, or
/// for not knowing whether the tenant encrypts, however the error was
/// wrapped. Nothing was written and the shard's files are untouched; the open
/// is tried again once the key arrives.
pub(crate) fn key_unavailable(err: &anyhow::Error) -> bool {
    use felix_storage::encryption::{KeyringError, refused_keyring};
    err.chain().any(|err| {
        matches!(
            err.downcast_ref::<std::io::Error>()
                .and_then(refused_keyring),
            Some(
                KeyringError::UnknownTenantKey(_)
                    | KeyringError::Unanswered(_)
                    | KeyringError::MissingTenantKey(_)
                    | KeyringError::NoRootKey(_)
            )
        ) || err
            .downcast_ref::<felix_storage::StorageError>()
            .is_some_and(felix_storage::StorageError::key_unavailable)
            || matches!(
                err.downcast_ref::<felix_broker::BrokerError>(),
                Some(felix_broker::BrokerError::TenantKeyUnavailable(_))
            )
    })
}

/// Whether an open failed for want of file descriptors, however the error
/// was wrapped.
pub(crate) fn out_of_files(err: &anyhow::Error) -> bool {
    err.chain().any(|err| {
        felix_storage::open_files::exhausted_in(err)
            || matches!(
                err.downcast_ref::<felix_broker::BrokerError>(),
                Some(felix_broker::BrokerError::OpenFileLimit(_))
            )
    })
}
