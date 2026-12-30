//! Where a cache operation should be applied.
//!
//! A cache key hashes to a shard the same way a routing key does for a publish,
//! and that shard has exactly one owner. Resolving here, before any storage is
//! touched, is what stops two brokers accepting writes for the same key — the
//! divergence the log-backed cache had no defence against.
use bytes::Bytes;
use felix_wire::internal::{ForwardCacheOutcome, ForwardLease};

use crate::serving::forward::{CacheRequest, ForwardCredential, ForwardKey, ForwardTarget};
use crate::serving::lease::LeaseMint;
use crate::serving::quic::client_error::ClientError;
use crate::shards::routing::{Dispatch, IngressRouter, StreamEngine, shard_for};
use crate::shards::{ShardKey, ShardKind};

/// Where one cache operation belongs.
#[derive(Debug)]
pub(crate) enum CacheRoute {
    /// This broker owns the shard the key falls in, at `generation`.
    Local { shard: u32, generation: u64 },
    /// Another broker owns it.
    Forward {
        key: ForwardKey,
        target: ForwardTarget,
    },
    /// Nobody can serve it right now, and this says why.
    Refused(crate::shards::routing::Reason),
}

/// Resolve a cache key to the broker that owns it.
///
/// A single-node broker has no ingress router and takes everything locally,
/// which is what an unsharded cache always did. On a cluster member an
/// operation on a shard that is mid-move waits for the cut-over and then goes
/// to the new owner, as a publish does, rather than being refused.
pub(crate) async fn resolve_cache_route(
    ingress: Option<&IngressRouter>,
    engine: Option<&StreamEngine>,
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
) -> CacheRoute {
    let Some(router) = ingress else {
        // A standalone broker's cache is a Raft group of one, written at the
        // term it leads, or, without a disk, a memory group at its
        // generation. A cache registered since the feed's last pass has its
        // memory group opened here.
        let shard_key = ShardKey {
            tenant_id: tenant_id.to_string(),
            namespace: namespace.to_string(),
            stream: cache.to_string(),
            shard: 0,
            kind: ShardKind::Cache,
        };
        let dispatch = match engine {
            Some(engine) => engine.standalone_dispatch_write(&shard_key).await,
            None => None,
        };
        let generation = match dispatch {
            Some(Dispatch::Local { generation }) => generation,
            Some(Dispatch::Unavailable(reason)) => return CacheRoute::Refused(reason),
            Some(Dispatch::Forward { .. }) | None => 0,
        };
        return CacheRoute::Local {
            shard: 0,
            generation,
        };
    };

    // The cache's own width, not the stream of the same name: `shards_for`
    // takes the kind precisely so those two cannot be confused.
    let shards = router.shards_for(ShardKind::Cache, tenant_id, namespace, cache);
    let shard = shard_for(shards, Some(key.as_bytes()));
    let shard_key = ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: cache.to_string(),
        shard,
        kind: ShardKind::Cache,
    };

    let dispatched = router.dispatch_write(&shard_key);
    match dispatched {
        Dispatch::Local { generation } => CacheRoute::Local { shard, generation },
        Dispatch::Forward {
            node_id,
            advertise_addr,
            generation,
            incarnation,
        } => CacheRoute::Forward {
            key: ForwardKey {
                tenant_id: shard_key.tenant_id,
                namespace: shard_key.namespace,
                stream: shard_key.stream,
                shard,
            },
            target: ForwardTarget {
                node_id,
                advertise_addr,
                generation,
                incarnation,
            },
        },
        Dispatch::Unavailable(reason) => CacheRoute::Refused(reason),
    }
}

/// Apply a cache operation wherever the key belongs.
///
/// The single chokepoint every cache request goes through, which is why the
/// ownership decision lives here: exactly one broker writes any given key, and
/// the others hand the operation to it rather than serving a second copy.
///
/// `Err` carries a message for the client. It never means "applied somewhere
/// else" — a forward that could not be resolved is refused, not silently
/// downgraded to a local write.
// A cache entry's identity is five fields, and routing needs two more sources
// to resolve it. Bundling them would move the argument list rather than shorten
// it, and the publish handlers carry the same allow for the same reason.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_cache_op(
    // Read by a write to a `Quorum` cache, which is not acknowledged until a
    // majority of the shard's replicas hold it.
    quorum: (&StreamEngine, std::time::Duration),
    ingress: Option<&IngressRouter>,
    peers: Option<&felix_replication::peer::PeerPool>,
    // The caller's token and certificate chain, carried on a forward for the
    // owner to verify.
    credential: &ForwardCredential,
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
    request: CacheRequest,
) -> anyhow::Result<Option<Bytes>> {
    apply_cache_request(
        quorum, ingress, peers, credential, tenant_id, namespace, cache, key, request, None,
    )
    .await
    .map(|answer| answer.value)
}

/// [`apply_cache_op`] enforcing `expected_incarnation` on local execution.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_cache_op_at(
    quorum: (&StreamEngine, std::time::Duration),
    ingress: Option<&IngressRouter>,
    peers: Option<&felix_replication::peer::PeerPool>,
    credential: &ForwardCredential,
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
    request: CacheRequest,
    expected_incarnation: Option<u64>,
) -> anyhow::Result<Option<Bytes>> {
    apply_cache_request_at(
        quorum,
        ingress,
        peers,
        credential,
        tenant_id,
        namespace,
        cache,
        key,
        request,
        None,
        expected_incarnation,
    )
    .await
    .map(|answer| answer.value)
}

/// What a cache operation answered.
#[derive(Debug, Default)]
pub(crate) struct CacheAnswer {
    /// What a get found or a delete removed.
    pub(crate) value: Option<Bytes>,
    /// For a versioned request: whether it applied, and the version. `None`
    /// from an owner that predates versions, which only a get falls back to.
    pub(crate) outcome: Option<ForwardCacheOutcome>,
    /// For a put that asked for a lease token: the token, or why there is none.
    pub(crate) lease: Option<ForwardLease>,
}

/// [`apply_cache_op`] with the whole answer, which a versioned request needs.
///
/// With `lease`, a `PutIf` that applies also mints a lease token, on whichever
/// broker owns the key. The token is minted only once the write has the
/// cache's guarantee.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_cache_request(
    quorum: (&StreamEngine, std::time::Duration),
    ingress: Option<&IngressRouter>,
    peers: Option<&felix_replication::peer::PeerPool>,
    credential: &ForwardCredential,
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
    request: CacheRequest,
    lease: Option<&LeaseMint>,
) -> anyhow::Result<CacheAnswer> {
    apply_cache_request_at(
        quorum, ingress, peers, credential, tenant_id, namespace, cache, key, request, lease, None,
    )
    .await
}

/// [`apply_cache_request`] enforcing `expected_incarnation` when applied
/// locally, refusing as retryable if the open group serves another incarnation.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_cache_request_at(
    quorum: (&StreamEngine, std::time::Duration),
    ingress: Option<&IngressRouter>,
    peers: Option<&felix_replication::peer::PeerPool>,
    credential: &ForwardCredential,
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
    request: CacheRequest,
    lease: Option<&LeaseMint>,
    expected_incarnation: Option<u64>,
) -> anyhow::Result<CacheAnswer> {
    if lease.is_some() && !matches!(request, CacheRequest::PutIf { .. }) {
        return Err(ClientError::internal("only a conditional put mints a lease token").into());
    }
    match resolve_cache_route(ingress, Some(quorum.0), tenant_id, namespace, cache, key).await {
        CacheRoute::Local { shard, generation } => {
            apply_cache_local_at(
                quorum,
                tenant_id,
                namespace,
                cache,
                key,
                request,
                lease,
                shard,
                generation,
                expected_incarnation,
            )
            .await
        }
        CacheRoute::Forward {
            key: forward_key,
            target,
        } => {
            // The route said forward and there is nothing to forward with.
            // Refusing beats serving another broker's key locally, which is
            // exactly the divergence this path exists to prevent.
            let Some(pool) = peers else {
                return Err(ClientError::internal(format!(
                    "no peer transport: this broker cannot forward to {}",
                    target.node_id
                ))
                .with_retry(felix_wire::RetryClass::Retry)
                .into());
            };
            if lease.is_some() {
                return crate::serving::forward::forward_lease_put_if(
                    pool,
                    &target,
                    &forward_key,
                    key,
                    credential,
                    &request,
                )
                .await
                .map(|(ok, lease)| CacheAnswer {
                    value: ok.value,
                    outcome: ok.outcome,
                    lease: Some(lease),
                })
                .map_err(anyhow::Error::from);
            }
            crate::serving::forward::forward_cache_request(
                pool,
                &target,
                &forward_key,
                key,
                credential,
                &request,
            )
            .await
            .map(|ok| CacheAnswer {
                value: ok.value,
                outcome: ok.outcome,
                lease: None,
            })
            .map_err(anyhow::Error::from)
        }
        CacheRoute::Refused(reason) => Err(refused(&reason)),
    }
}

/// Apply a cache operation to a shard this broker owns, at `generation`.
///
/// What [`apply_cache_request`] does once routing says the key is local. The
/// shard's group checks the lease and the term or generation; with no group
/// open here the operation is refused, as retryable unless the engine runs no
/// groups at all.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_cache_local(
    quorum: (&StreamEngine, std::time::Duration),
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
    request: CacheRequest,
    lease: Option<&LeaseMint>,
    shard: u32,
    generation: u64,
) -> anyhow::Result<CacheAnswer> {
    apply_cache_local_at(
        quorum, tenant_id, namespace, cache, key, request, lease, shard, generation, None,
    )
    .await
}

/// [`apply_cache_local`] with an optional `expected_incarnation` check.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_cache_local_at(
    quorum: (&StreamEngine, std::time::Duration),
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
    request: CacheRequest,
    lease: Option<&LeaseMint>,
    shard: u32,
    generation: u64,
    expected_incarnation: Option<u64>,
) -> anyhow::Result<CacheAnswer> {
    if matches!(
        request,
        CacheRequest::CounterAdd { .. } | CacheRequest::CounterGet
    ) {
        return Err(
            ClientError::internal("not a cache operation: counters route separately").into(),
        );
    }
    let written = ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: cache.to_string(),
        shard,
        kind: ShardKind::Cache,
    };
    let (engine, quorum_timeout) = quorum;
    // Taken before the write, so a token never outlives the entry the group
    // expires from its own later stamp.
    let entry_expires_at = match &request {
        CacheRequest::PutIf { ttl_ms, .. } if *ttl_ms > 0 => {
            Some(felix_common::clock::system_time() + std::time::Duration::from_millis(*ttl_ms))
        }
        _ => None,
    };
    let on_group = raft::apply_at(
        engine,
        &written,
        generation,
        expected_incarnation,
        key,
        &request,
        quorum_timeout,
    )
    .await;
    let Some(answered) = on_group else {
        return Err(not_open(engine, &written));
    };
    let answered = answered.map_err(raft::NotServed::into_anyhow)?;
    let lease = lease.map(|mint| match answered.outcome {
        Some(ForwardCacheOutcome {
            applied: true,
            version: Some(version),
        }) => mint.mint(version, entry_expires_at),
        _ => ForwardLease::NotMinted,
    });
    Ok(CacheAnswer {
        value: answered.value,
        outcome: answered.outcome,
        lease,
    })
}

/// Apply a counter operation wherever the key belongs.
///
/// A counter key routes exactly as a cache key of the same cache does — same
/// hash, same shard, same owner — which is what "scoped like cache keys"
/// means in practice: one resolution, two stores. The same refusal rules
/// apply, for the same reasons: an unroutable operation is refused rather
/// than served locally, and a failed read is an error rather than a miss.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn apply_counter_op(
    broker: &felix_broker::Broker,
    // As for a cache op: a `Quorum` cache acknowledges a counter add, and
    // answers a counter read, only once a majority holds the counter log.
    quorum: (&StreamEngine, std::time::Duration),
    ingress: Option<&IngressRouter>,
    peers: Option<&felix_replication::peer::PeerPool>,
    credential: &ForwardCredential,
    tenant_id: &str,
    namespace: &str,
    cache: &str,
    key: &str,
    request: CacheRequest,
) -> anyhow::Result<Option<i64>> {
    match resolve_cache_route(ingress, Some(quorum.0), tenant_id, namespace, cache, key).await {
        CacheRoute::Local { shard, generation } => {
            // A sum any restart resets is worse than refusing to count, so a
            // broker without durable storage refuses counters, though its
            // caches run as memory groups.
            if broker.counters().is_none() {
                return Err(ClientError::internal(
                    "this broker has no durable storage for counters",
                )
                .with_retry(felix_wire::RetryClass::Fatal)
                .into());
            }
            let (engine, quorum_timeout) = quorum;
            // A counter lives on its cache's shard, so it is checked against it.
            let shard_key = ShardKey {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: cache.to_string(),
                shard,
                kind: ShardKind::Cache,
            };
            // A Raft cache shard keeps its counters in its own log.
            let on_raft = raft::apply(
                engine,
                &shard_key,
                generation,
                key,
                &request,
                quorum_timeout,
            );
            let Some(answered) = on_raft.await else {
                return Err(not_open(engine, &shard_key));
            };
            Ok(answered.map_err(raft::NotServed::into_anyhow)?.sum)
        }
        CacheRoute::Forward {
            key: forward_key,
            target,
        } => {
            let Some(pool) = peers else {
                return Err(ClientError::internal(format!(
                    "no peer transport: this broker cannot forward to {}",
                    target.node_id
                ))
                .with_retry(felix_wire::RetryClass::Retry)
                .into());
            };
            let answer = crate::serving::forward::forward_cache_op(
                pool,
                &target,
                &forward_key,
                key,
                credential,
                &request,
            )
            .await?;
            answer
                .map(|bytes| felix_storage::counter_log::decode_sum(&bytes))
                .transpose()
                .map_err(|err| ClientError::internal(err.to_string()).into())
        }
        CacheRoute::Refused(reason) => Err(refused(&reason)),
    }
}

/// A cache write, ready to forward.
pub(crate) fn put_request(value: Bytes, ttl: Option<std::time::Duration>) -> CacheRequest {
    CacheRequest::Put {
        value,
        // Zero means "no expiry" on the wire, and a TTL that rounds to zero
        // milliseconds is indistinguishable from none anyway.
        ttl_ms: ttl.map_or(0, |ttl| ttl.as_millis() as u64),
    }
}

pub(crate) mod raft;
#[cfg(test)]
mod tests;

/// Why no group answered for `shard`. On an engine that runs groups, the
/// shard's has not opened yet, which a retry outlives. A bare engine runs
/// none and never will: the node starts one for every broker that has a
/// cache, so only a broker served without it lands here, and retrying would
/// loop forever.
fn not_open(engine: &StreamEngine, shard: &ShardKey) -> anyhow::Error {
    if engine.runs_raft() {
        return raft::not_open(shard);
    }
    tracing::error!(
        tenant_id = %shard.tenant_id,
        namespace = %shard.namespace,
        cache = %shard.stream,
        "a cache operation reached a broker that runs no shard groups"
    );
    ClientError::internal(
        "this broker runs no shard groups, so it serves no caches or counters; \
         serve it with the engine `node` starts",
    )
    .with_retry(felix_wire::RetryClass::Fatal)
    .into()
}

fn refused(reason: &crate::shards::routing::Reason) -> anyhow::Error {
    ClientError::unavailable(reason, reason.to_string()).into()
}
