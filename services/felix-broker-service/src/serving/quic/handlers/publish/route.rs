//! Where a publish goes: served here, forwarded to the shard's owner, or
//! refused.

use std::time::Instant;

use felix_broker::{Broker, StreamHandle};

use super::PublishContext;
use super::ingress::PublishTarget;
use super::stream_cache::{CachedStream, StreamHandleCache, push_stream_cache_key};
use crate::serving::forward::ForwardTarget;
use crate::serving::quic::STREAM_CACHE_TTL;
use crate::serving::quic::client_error::ClientError;
use crate::serving::quic::telemetry::count_publish;
use crate::shards::routing::{Dispatch, IngressRouter, StreamEngine};
use crate::shards::{ShardKey, ShardKind};

/// The shard a publish that carries no routing key belongs to.
///
/// The same answer `shard_for` gives for `None`. Named so the keyless paths say
/// which shard they mean instead of each recomputing it, because route and batch
/// disagreeing about the shard is precisely the bug this replaced.
pub(crate) const UNKEYED_SHARD: u32 = 0;

/// Resolve a stream, or say where else the publish belongs.
///
/// The single chokepoint every publish path funnels through, which is why the
/// ownership gate is here: nothing reaches storage without passing it.
///
/// Ownership is checked *outside* the handle cache, deliberately. The cache
/// exists to avoid a registry lookup and holds for `STREAM_CACHE_TTL`; ownership
/// changes the instant the control plane says so, and caching it would keep a
/// broker serving a reassigned shard for up to a TTL. The check is two atomic
/// loads, so paying it per publish costs less than reasoning about staleness.
// Six of these are the shard's identity plus the two things needed to resolve
// it. Bundling them into a struct would move the argument list rather than
// shorten it, and the same allow is already on the publish handlers.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn resolve_route(
    broker: &Broker,
    authority: Authority<'_>,
    cache: &mut StreamHandleCache,
    key_scratch: &mut String,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
) -> PublishRoute {
    // Single-node brokers short-circuit on a null check; a cluster member pays
    // two loads. Either way there is no lock and no await.
    let Authority {
        ingress,
        lease,
        engine,
    } = authority;

    let mut generation = 0;
    // A shard another engine runs is held by that engine's term, not by
    // this broker's lease.
    let mut other_engine = false;
    // Built before dispatch so a cached entry's shard key can be borrowed:
    // the key is a function of these four values, so even an expired entry's
    // is right, and a hit builds no strings.
    push_stream_cache_key(key_scratch, tenant_id, namespace, stream, shard);
    let make_key = || ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        // The shard the caller resolved. Dispatch and the log this publish
        // lands in must agree on it, or a record is written to one shard's
        // log and replicated from another's.
        shard,
        kind: ShardKind::Stream,
    };
    let mut built = None;
    let key: &ShardKey = match cache.get(key_scratch.as_str()) {
        Some(cached) => &cached.key,
        None => built.insert(make_key()),
    };
    if let Some(ingress) = ingress {
        let (dispatched, engine_runs) = ingress.dispatch_write_engine(key);
        other_engine = engine_runs;
        match dispatched {
            Dispatch::Local { generation: at } => {
                generation = at;
            }
            Dispatch::Forward {
                node_id,
                advertise_addr,
                generation,
                incarnation,
            } => {
                return PublishRoute::Forward(ForwardTarget {
                    node_id,
                    advertise_addr,
                    generation,
                    incarnation,
                });
            }
            Dispatch::Unavailable(reason) => {
                count_publish("unroutable");
                tracing::debug!(
                    tenant_id, namespace, stream,
                    reason = %reason,
                    "publish refused: shard is not servable here",
                );
                return PublishRoute::Refused(ClientError::unavailable(
                    &reason,
                    reason.to_string(),
                ));
            }
        }
    } else if let Some(engine) = engine
        && engine.runs_raft()
    {
        // A standalone broker's durable shard is a Raft group of one, written
        // at the term it leads, and its in-memory shard a memory group.
        // Nothing else answers for them.
        match engine.standalone_dispatch_write(key).await {
            Some(Dispatch::Local { generation: term }) => generation = term,
            Some(Dispatch::Unavailable(reason)) => {
                count_publish("unroutable");
                return PublishRoute::Refused(ClientError::unavailable(
                    &reason,
                    reason.to_string(),
                ));
            }
            Some(Dispatch::Forward { .. }) | None => {}
        }
    }

    // The admission fence. Cheap and possibly stale, so it only sheds early --
    // the authoritative check happens again before the record is committed. See
    // `crate::cluster::lease`. After dispatch, because a shard a Raft member
    // runs here takes writes without the lease.
    if let Some(lease) = lease
        && !lease.looks_valid()
        && !other_engine
    {
        crate::cluster::lease::metrics::record_refusal(
            crate::cluster::lease::metrics::BOUNDARY_ADMISSION,
        );
        tracing::debug!(
            tenant_id,
            namespace,
            stream,
            "publish refused: this broker no longer holds a lease on the shards it led",
        );
        count_publish("unroutable");
        return PublishRoute::Refused(ClientError::fenced(
            "this broker no longer holds a lease on the shards it led",
        ));
    }

    // Short-lived cache to avoid repeated stream lookups on hot paths.
    //
    // Keyed by shard as well as stream: a broker can own several shards of one
    // stream, they are separate logs, and a cache that ignored the shard would
    // hand a publish for one of them the handle of another.
    if let Some(cached) = cache.get(key_scratch.as_str())
        && cached.expires > Instant::now()
        && cached.handle.as_ref().is_none_or(StreamHandle::is_active)
    {
        return PublishRoute::local(cached.handle.clone(), generation);
    }
    let handle = match broker
        .resolve_stream_handle(tenant_id, namespace, stream, shard)
        .await
    {
        Ok(handle) => Some(handle),
        Err(err) => {
            tracing::debug!(
                tenant_id, namespace, stream, shard, generation,
                error = %err,
                "publish refused: stream does not resolve",
            );
            // A shard that only has to open first is asked again, so it is
            // neither cached nor called not found.
            let refusal = ClientError::from_broker(&err, err.to_string());
            if *refusal.code() == felix_wire::ErrorCode::ShardUnavailable {
                count_publish("unroutable");
                return PublishRoute::Refused(refusal);
            }
            None
        }
    };
    let expires = Instant::now() + STREAM_CACHE_TTL;
    match cache.get_mut(key_scratch.as_str()) {
        Some(cached) => {
            cached.handle = handle.clone();
            cached.expires = expires;
        }
        None => {
            cache.insert(
                key_scratch.clone(),
                CachedStream {
                    handle: handle.clone(),
                    expires,
                    key: built.take().unwrap_or_else(make_key),
                },
            );
        }
    }
    PublishRoute::local(handle, generation)
}

/// Where a publish should be applied.
#[derive(Debug)]
pub(crate) enum PublishRoute {
    /// This broker owns the shard, at `generation`, and the stream resolved
    /// here.
    Local {
        handle: StreamHandle,
        generation: u64,
    },
    /// Another broker owns it.
    Forward(ForwardTarget),
    /// Nobody can take it right now, or the stream does not resolve, and why.
    /// The router has already counted the refusal, so callers do not.
    Refused(ClientError),
}

impl PublishRoute {
    fn local(handle: Option<StreamHandle>, generation: u64) -> Self {
        match handle {
            Some(handle) => Self::Local { handle, generation },
            None => {
                count_publish("error");
                Self::Refused(ClientError::not_found("stream does not resolve"))
            }
        }
    }
}

/// What decides whether this broker may serve a publish at all.
///
/// The two travel together because they answer halves of one question — the
/// router says whether this broker *should* hold the shard, the lease says
/// whether it still *may* act on that. Separating them at a call site is how one
/// gets forgotten.
#[derive(Clone, Copy)]
pub(crate) struct Authority<'a> {
    pub(crate) ingress: Option<&'a IngressRouter>,
    pub(crate) lease: Option<&'a crate::cluster::lease::LeaseState>,
    /// Answers for the shards a standalone broker runs on Raft, which have
    /// no ingress router to route them.
    pub(crate) engine: Option<&'a StreamEngine>,
}

/// Which shard a record with this routing key belongs to.
///
/// The stream's width and mapping come from the router's own snapshot rather
/// than the stream catalog: it is an `ArcSwap` read with no lock, on a path
/// that resolves a shard for every publish, and the router is already the
/// thing that decides how the cluster is divided.
///
/// A broker with no cluster behind it has one shard, so every key lands on 0 —
/// which is also what a stream placed with one shard does, and is why adding a
/// key to a single-shard stream changes nothing.
#[inline]
pub(crate) fn resolve_shard(
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
) -> u32 {
    shard_at(
        publish_ctx.ingress.as_deref(),
        tenant_id,
        namespace,
        stream,
        key,
    )
}

/// [`resolve_shard`] against a router, for callers with no publish context.
pub(crate) fn shard_at(
    ingress: Option<&IngressRouter>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
) -> u32 {
    ingress.map_or(0, |ingress| {
        ingress.shard_for_key(
            crate::shards::ShardKind::Stream,
            tenant_id,
            namespace,
            stream,
            key,
        )
    })
}

/// The shard a publish names, or the one its key routes to when it names none.
///
/// A named shard is used as given, never hashed, so it must be one the stream
/// has: anything else is refused rather than wrapped onto some other shard.
#[inline]
pub(crate) fn resolve_publish_shard(
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
    named: Option<u32>,
) -> Result<u32, ClientError> {
    publish_shard_at(
        publish_ctx.ingress.as_deref(),
        tenant_id,
        namespace,
        stream,
        key,
        named,
    )
}

/// [`resolve_publish_shard`] against a router, for callers with no publish
/// context.
pub(crate) fn publish_shard_at(
    ingress: Option<&IngressRouter>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
    named: Option<u32>,
) -> Result<u32, ClientError> {
    match named {
        Some(shard) => named_shard_at(ingress, tenant_id, namespace, stream, shard),
        None => Ok(shard_at(ingress, tenant_id, namespace, stream, key)),
    }
}

/// `shard`, if the stream has it here.
///
/// The width is the router's, the same one a key is hashed against. A broker
/// with no cluster serves one shard per stream. A cluster member whose routing
/// snapshot does not know the stream yet, as just after it is created, answers
/// a shard past 0 with a retryable `shard_unavailable` rather than
/// `invalid_request`: it cannot tell a shard out of range from one it has not
/// heard of.
#[inline]
pub(crate) fn named_shard(
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
) -> Result<u32, ClientError> {
    named_shard_at(
        publish_ctx.ingress.as_deref(),
        tenant_id,
        namespace,
        stream,
        shard,
    )
}

fn named_shard_at(
    ingress: Option<&IngressRouter>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
) -> Result<u32, ClientError> {
    let shards = match ingress {
        None => 1,
        Some(ingress) => match ingress.placement_for(
            crate::shards::ShardKind::Stream,
            tenant_id,
            namespace,
            stream,
        ) {
            Some(placement) => placement.shards,
            None if shard == 0 => return Ok(0),
            None => {
                count_publish("unroutable");
                let reason = if ingress.routes_published() {
                    crate::shards::routing::Reason::NotAssigned
                } else {
                    crate::shards::routing::Reason::NotReady
                };
                return Err(ClientError::unavailable(
                    &reason,
                    format!("shard {shard} of {stream} is not routed here yet"),
                ));
            }
        },
    };
    if shard < shards {
        return Ok(shard);
    }
    count_publish("shard_out_of_range");
    Err(ClientError::invalid(format!(
        "shard {shard} is out of range: {stream} has {shards} shard{} here",
        if shards == 1 { "" } else { "s" }
    )))
}

/// The width a client routed one stream's keyed publishes by, from its last
/// `publish_width` on this control stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeclaredWidth {
    pub(crate) tenant_id: String,
    pub(crate) namespace: String,
    pub(crate) stream: String,
    pub(crate) shards: u32,
    pub(crate) routing: felix_wire::routing::ShardRouting,
}

/// [`resolve_shard`], refusing a keyed publish routed by a width this broker
/// does not hold for the stream.
///
/// A client picks each key's writer from the width it learned. If the stream
/// was created again at another width since, keys now sharing a shard can be
/// on two writers and reach the shard out of order, so nothing routed by a
/// stale width is let through. Publishes to a stream the client declared
/// nothing for, or one the routing snapshot does not know, are not checked.
///
/// Nor is one that names its shard: no width chose it, and a shard the stream
/// no longer has is refused by [`named_shard`].
pub(crate) fn resolve_declared_shard(
    publish_ctx: &PublishContext,
    declared: Option<&DeclaredWidth>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    key: Option<&[u8]>,
    named: Option<u32>,
) -> Result<u32, ClientError> {
    if let Some(shard) = named {
        return named_shard(publish_ctx, tenant_id, namespace, stream, shard);
    }
    let Some(declared) = declared.filter(|declared| {
        key.is_some()
            && declared.stream == stream
            && declared.namespace == namespace
            && declared.tenant_id == tenant_id
    }) else {
        return Ok(resolve_shard(
            publish_ctx,
            tenant_id,
            namespace,
            stream,
            key,
        ));
    };
    // A stream the snapshot does not know is left to the route, which
    // answers `not_found` for one that is gone. A broker with no cluster has
    // one shard per stream, which no width can split. Return shard 0 from this
    // same snapshot load rather than re-reading the routing view: a newer
    // snapshot could know the stream and return a non-zero shard without
    // having checked `declared` against it.
    let Some(placement) = publish_ctx.ingress.as_ref().and_then(|ingress| {
        ingress.placement_for(
            crate::shards::ShardKind::Stream,
            tenant_id,
            namespace,
            stream,
        )
    }) else {
        return Ok(UNKEYED_SHARD);
    };
    let (shards, routing) = (placement.shards, placement.routing);
    // Every mapping puts every key of a one-shard stream on shard 0, so there
    // the width alone decides. A client that has not learned the stream's
    // mapping declares one shard by modulo.
    let one_shard = shards == 1 && declared.shards == 1;
    if !one_shard && (shards, routing) != (declared.shards, declared.routing) {
        count_publish("stale_width");
        return Err(ClientError::new(
            felix_wire::ErrorCode::StaleWidth,
            format!(
                "routed by a width of {} shards; the stream has {shards} here",
                declared.shards
            ),
        ));
    }
    Ok(felix_wire::routing::shard_for_routing(routing, shards, key))
}

/// Turn a resolved route into a publish target.
///
/// `Err` means this broker cannot serve the publish: the stream did not
/// resolve, the shard is not servable, or it belongs to a peer this broker has
/// no transport to. The error carries the code, and only an unresolvable
/// stream is `not_found`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn publish_target(
    route: PublishRoute,
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    // The shard `resolve_route` resolved and dispatched on. It has to travel
    // with the batch: the owner writes it to the shard this names, so a
    // hardcoded 0 here sends every keyed publish to shard 0's owner no matter
    // which shard the key belongs to.
    shard: u32,
    ack: felix_wire::internal::AckMode,
    // The publisher's own token and certificate chain. They travel with a
    // forward so the owner can check them rather than trust that this broker
    // did.
    credential: &crate::serving::forward::ForwardCredential,
) -> Result<PublishTarget, ClientError> {
    match route {
        PublishRoute::Local { handle, generation } => Ok(PublishTarget::Resolved {
            handle,
            shard: local_shard_key(publish_ctx, tenant_id, namespace, stream, shard),
            generation,
        }),
        PublishRoute::Forward(target) => {
            if publish_ctx.peers.is_none() {
                count_publish("not_owner");
                tracing::debug!(
                    tenant_id, namespace, stream,
                    owner = %target.node_id,
                    "publish refused: shard is owned by another broker and this one cannot forward",
                );
                return Err(ClientError::new(
                    felix_wire::ErrorCode::NotLeader,
                    format!("shard is owned by {}", target.node_id),
                ));
            }
            count_publish("forwarded");
            Ok(PublishTarget::Forward {
                target,
                key: crate::serving::forward::ForwardKey {
                    tenant_id: tenant_id.to_string(),
                    namespace: namespace.to_string(),
                    stream: stream.to_string(),
                    // The shard the route was resolved for. The owner appends to
                    // exactly this shard, so it must match what `resolve_route`
                    // dispatched on or the record lands in another shard's log.
                    shard,
                },
                ack,
                credential: credential.clone(),
            })
        }
        PublishRoute::Refused(refusal) => Err(refusal),
    }
}

/// How the owner should treat a forwarded batch, from what the client asked of
/// this broker.
///
/// Anything other than "no ack" becomes `OnCommit`, because the owner's write
/// path is durable-then-answer either way: a weaker mode would describe the
/// answer inaccurately rather than make it cheaper.
pub(crate) fn internal_ack(ack: Option<felix_wire::AckMode>) -> felix_wire::internal::AckMode {
    match ack {
        Some(felix_wire::AckMode::None) => felix_wire::internal::AckMode::None,
        _ => felix_wire::internal::AckMode::OnCommit,
    }
}

/// True when this publish lands on a durable stream owned by this broker.
pub(crate) fn targets_durable(target: &Option<PublishTarget>) -> bool {
    matches!(
        target,
        Some(PublishTarget::Resolved { handle, .. } | PublishTarget::Idempotent { handle, .. })
            if handle.is_durable()
    )
}

/// True when a Raft group runs the shard this publish is written to here.
///
/// Such a publish is answered at its commit (or a written majority on a relaxed
/// `Quorum` stream) whatever the ack settings say:
/// an answer on enqueue would promise a write the term may not live to make.
pub(crate) fn targets_raft(publish_ctx: &PublishContext, target: &Option<PublishTarget>) -> bool {
    matches!(
        target,
        Some(
            PublishTarget::Resolved { shard: Some(shard), .. }
                | PublishTarget::Idempotent { shard: Some(shard), .. }
        ) if publish_ctx.engine.on_raft(shard)
    )
}

/// True when this publish must not be acknowledged until a majority holds it.
///
/// `Quorum` is the stream that said "accepted by this broker is not good
/// enough", so the local ack-on-commit policy cannot answer for it.
pub(crate) fn needs_quorum(target: &Option<PublishTarget>) -> bool {
    matches!(
        target,
        Some(PublishTarget::Resolved { handle, .. } | PublishTarget::Idempotent { handle, .. })
            if handle.consistency() == felix_broker::ConsistencyLevel::Quorum
    )
}

/// The shard a local publish waits on for its quorum, when this broker is in
/// a cluster. Built the same way `resolve_route` built the key it dispatched
/// on, so the shard a publish waits for is the shard it landed on. `None` on a
/// single-node broker, which has no replica set and so nothing to wait for.
#[inline]
pub(crate) fn local_shard_key(
    publish_ctx: &PublishContext,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
) -> Option<ShardKey> {
    shard_key_at(
        publish_ctx.ingress.as_deref(),
        Some(&publish_ctx.engine),
        tenant_id,
        namespace,
        stream,
        shard,
    )
}

/// [`local_shard_key`] against a router, for callers with no publish context.
///
/// A standalone broker has a key only for a shard a Raft group or a memory
/// group runs, which is written through the group.
pub(crate) fn shard_key_at(
    ingress: Option<&IngressRouter>,
    engine: Option<&StreamEngine>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
) -> Option<ShardKey> {
    let key = ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard,
        kind: ShardKind::Stream,
    };
    (ingress.is_some()
        || engine.is_some_and(|engine| engine.on_raft(&key) || engine.serves_in_memory(&key)))
    .then_some(key)
}
