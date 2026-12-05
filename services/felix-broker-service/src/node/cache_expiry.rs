//! Writing a delete for each cache entry whose TTL has passed.
//!
//! A cache read treats an expired entry as absent, but a watch only hears
//! about what reaches the log. The shard's leader therefore writes the
//! delete, and replication
//! carries it to the followers like any other record.

use std::sync::Arc;
use std::time::Duration;

use felix_broker::Broker;
use tokio_util::sync::CancellationToken;

use felix_storage::StorageApi;

use crate::shards::routing::IngressRouter;
use crate::shards::{ShardKey, ShardKind};

/// How often due entries are looked for. A watcher hears of an expiry at most
/// this long after it.
pub(super) const INTERVAL: Duration = Duration::from_secs(1);

/// Deletes written per shard per pass, so one shard with a mass expiry does
/// not hold up the others.
const PER_SHARD: usize = 1024;

/// Expire due entries on every cache shard this broker leads, until
/// `shutdown`.
pub(super) async fn run(
    broker: Arc<Broker>,
    ingress: Option<Arc<IngressRouter>>,
    interval: Duration,
    shutdown: CancellationToken,
) {
    loop {
        tokio::select! {
            _ = shutdown.cancelled() => return,
            _ = tokio::time::sleep(interval) => {}
        }
        expire_once(&broker, ingress.as_deref()).await;
    }
}

/// One pass over the cache shards open here.
///
/// A cluster member writes none: its cache shards are Raft groups, whose
/// leader expires them.
pub(crate) async fn expire_once(broker: &Broker, ingress: Option<&IngressRouter>) {
    if ingress.is_some() {
        return;
    }
    let cache = broker.cache();
    for (tenant_id, namespace, name, shard) in cache.open_shards() {
        let key = ShardKey {
            tenant_id,
            namespace,
            stream: name,
            shard,
            kind: ShardKind::Cache,
        };
        expire_shard(cache, &key).await;
    }
}

/// Write one shard's due deletes.
async fn expire_shard(cache: &(dyn StorageApi + Send), key: &ShardKey) {
    if let Err(err) = cache
        .expire_due(
            &key.tenant_id,
            &key.namespace,
            &key.stream,
            key.shard,
            PER_SHARD,
            &|| true,
        )
        .await
    {
        tracing::warn!(
            cache = %key.stream,
            shard = key.shard,
            error = %err,
            "could not write the deletes for expired cache entries",
        );
    }
}

#[cfg(test)]
mod tests;
