//! Redirecting a request for a shard this broker does not own.

use felix_wire::Message;

use crate::serving::quic::client_error::ClientError;

/// What to answer a subscribe with, when this broker should not serve it.
///
/// `None` means serve it here: either this broker owns the shard, or it has no
/// cluster to resolve against and everything is local.
///
/// A shard this broker owns but whose lease has lapsed is refused like a
/// write: another broker may be leading it, and a reader here would follow a
/// log that one has moved past. The refusal is retryable.
///
/// A Raft shard is served on its leader once the term is open there, and on
/// a follower that knows its leader, from the log up to what it committed.
/// A member that knows no leader refuses retryably. A broker with no member
/// redirects to the leader placement names, and so does one whose leaderless
/// member placement has moved off it.
///
/// This is checked before a reader registers, so it cannot see an ending that
/// lands between it and the registration. [`stopped_serving`] is the check
/// that can, made once the reader is registered.
///
/// A redirect needs the owner's *client-facing* address, which is a different
/// listener from the one brokers forward to each other on and is known only
/// from the control plane's catalog. When the cluster has not been told one,
/// the redirect still names the owner and omits the address: "not here, and
/// here is who has it" is more use than "not here", and a client that already
/// knows that broker from discovery can act on the name alone.
// An ownership question is seven fields plus the peer's capabilities; bundling
// them would move the argument list rather than shorten it, as the publish
// handlers' allows already note.
#[allow(clippy::too_many_arguments)]
pub(crate) fn redirect_for(
    ingress: Option<&crate::shards::routing::IngressRouter>,
    client_endpoints: Option<&crate::cluster::client_endpoints::ClientEndpoints>,
    tenant_id: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    // The kind travels with every ownership question. A cache and a stream may
    // share a name, and answering for the wrong one redirects a watch to a
    // broker that does not own the key.
    kind: crate::shards::ShardKind,
    peer_features: u32,
) -> Option<Message> {
    let key = crate::shards::ShardKey {
        tenant_id: tenant_id.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard,
        kind,
    };

    // An in-memory shard the engine serves here takes a new reader only
    // while its group does: refused with the lease's reason once it lapsed.
    if let Some(reads) = ingress.and_then(|ingress| ingress.engine_memory_reads(&key)) {
        return memory_read_refusal(reads, &key);
    }
    // A member that follows its group's leader serves readers from its log.
    // Test for #3907 only: send a stream's reader to the leader instead, when
    // there is an address to give it.
    if ingress.is_some_and(|ingress| ingress.engine_serves_reads(&key)) {
        return match to_leader_from_follower(ingress, client_endpoints, &key, peer_features) {
            Some(answer @ Message::NotLeader { .. }) => Some(answer),
            _ => None,
        };
    }
    let dispatched = match ingress.map_or(
        crate::shards::routing::Dispatch::Local { generation: 0 },
        |ingress| ingress.dispatch(&key),
    ) {
        // Like a cut-off follower, a leader nobody answers serves no reader.
        crate::shards::routing::Dispatch::Local { .. }
            if ingress.is_some_and(|ingress| ingress.engine_leads_unheard(&key)) =>
        {
            crate::shards::routing::Dispatch::Unavailable(crate::shards::routing::Reason::NotReady)
        }
        // The engine's hint may name a dead leader. A reader needs the heard
        // one, so a member that has not heard it answers retryably instead,
        // unless placement has moved the shard off this broker: then the
        // forward names the placed leader, as with no member here.
        crate::shards::routing::Dispatch::Forward { .. }
            if ingress.is_some_and(|ingress| {
                ingress.engine_holds(&key)
                    && !ingress.engine_placed_elsewhere(&key)
                    && ingress.engine_dispatch(&key).is_some()
            }) =>
        {
            crate::shards::routing::Dispatch::Unavailable(crate::shards::routing::Reason::NotReady)
        }
        // With no member here the redirect names the broker placement made
        // leader, as the hybrid's does, and refuses one the cluster reports
        // down rather than send the client to it.
        crate::shards::routing::Dispatch::Forward { node_id, .. }
            if ingress.is_some_and(|ingress| ingress.node_live(&node_id) == Some(false)) =>
        {
            crate::shards::routing::Dispatch::Unavailable(
                crate::shards::routing::Reason::OwnerUnavailable(
                    felix_router::Unavailable::LeaderNotLive { node_id }.to_string(),
                ),
            )
        }
        dispatched => dispatched,
    };
    // A shard another engine runs is held by that engine's term. This
    // broker's lease says nothing about it.
    if let crate::shards::routing::Dispatch::Local { .. } = dispatched
        && let Some(ingress) = ingress
        && ingress.engine_dispatch(&key).is_none()
        && let Some(refusal) = read_refusal(ingress)
    {
        return Some(refusal);
    }
    redirect_from(dispatched, client_endpoints, stream, peer_features)
}

/// The redirect to `key`'s leader, when this broker serves the shard's
/// readers as a follower. For a reader this broker's log is too far behind
/// to serve.
pub(crate) fn to_leader_from_follower(
    ingress: Option<&crate::shards::routing::IngressRouter>,
    client_endpoints: Option<&crate::cluster::client_endpoints::ClientEndpoints>,
    key: &crate::shards::ShardKey,
    peer_features: u32,
) -> Option<Message> {
    let ingress = ingress?;
    if !ingress.engine_serves_reads(key) {
        return None;
    }
    match ingress.engine_dispatch(key)? {
        crate::shards::routing::Dispatch::Local { .. } => None,
        dispatched => redirect_from(dispatched, client_endpoints, &key.stream, peer_features),
    }
}

/// Whether a reader that has just registered on `key` must be let go, and the
/// refusal to send it instead.
///
/// A lease lapse, a deposal or a release ends a shard's readers once, at the
/// moment it happens. A reader admitted by [`redirect_for`] but registered
/// after that ending would never be ended: it would wait, told nothing, on a
/// shard this broker no longer serves. Each of those endings changes what this
/// checks before it ends any reader (the fence closes, the lease clock runs
/// out, the gate records the deposal), so a reader that passes here was
/// registered in time to be ended with the rest.
pub(crate) fn stopped_serving(
    ingress: Option<&crate::shards::routing::IngressRouter>,
    key: &crate::shards::ShardKey,
) -> Option<Message> {
    let ingress = ingress?;
    if let Some(reads) = ingress.engine_memory_reads(key) {
        return memory_read_refusal(reads, key);
    }
    // Another engine's shard is served here only while its route is local.
    // A reader registered before the term ended was ended with it; one that
    // registered after sees the route already gone.
    if let Some(dispatched) = ingress.engine_dispatch(key) {
        return match dispatched {
            crate::shards::routing::Dispatch::Local { .. } if ingress.engine_leads_unheard(key) => {
                Some(moved_away(key))
            }
            crate::shards::routing::Dispatch::Local { .. } => None,
            _ if ingress.engine_serves_reads(key) => None,
            _ => Some(moved_away(key)),
        };
    }
    match ingress.dispatch(key) {
        crate::shards::routing::Dispatch::Local { .. } => read_refusal(ingress),
        // The routes trail the fence, which already answered for a release.
        _ => None,
    }
}

/// Why a new reader of an in-memory shard the engine serves here is
/// refused, if it is: the answers a fenced shard gives, so a client sees no
/// difference.
fn memory_read_refusal(
    reads: Result<u64, felix_replication::raft::MemoryRefusal>,
    key: &crate::shards::ShardKey,
) -> Option<Message> {
    match reads {
        Ok(_) => None,
        Err(felix_replication::raft::MemoryRefusal::LeaseLapsed) => {
            use crate::cluster::lease::metrics;
            metrics::record_refusal(metrics::BOUNDARY_READ);
            Some(
                ClientError::from(crate::shards::lifecycle::fence::Fenced::LeaseLapsed)
                    .into_message(),
            )
        }
        Err(_) => Some(moved_away(key)),
    }
}

/// Why reads of a shard served here must be refused, if they must.
fn read_refusal(ingress: &crate::shards::routing::IngressRouter) -> Option<Message> {
    if !ingress.lease_valid() {
        use crate::cluster::lease::metrics;
        metrics::record_refusal(metrics::BOUNDARY_READ);
        return Some(
            ClientError::from(crate::shards::lifecycle::fence::Fenced::LeaseLapsed).into_message(),
        );
    }
    None
}

fn moved_away(key: &crate::shards::ShardKey) -> Message {
    let kind = match key.kind {
        crate::shards::ShardKind::Stream => "stream",
        crate::shards::ShardKind::Cache => "cache",
    };
    let reason = crate::shards::routing::Reason::Moving;
    ClientError::unavailable(
        &reason,
        format!("{kind} {} stopped being served here", key.stream),
    )
    .into_message()
}

/// [`redirect_for`], for a request already dispatched.
pub(crate) fn redirect_from(
    dispatched: crate::shards::routing::Dispatch,
    client_endpoints: Option<&crate::cluster::client_endpoints::ClientEndpoints>,
    stream: &str,
    peer_features: u32,
) -> Option<Message> {
    use crate::shards::routing::Dispatch;

    match dispatched {
        Dispatch::Local { .. } => None,
        Dispatch::Forward {
            node_id,
            generation,
            ..
        } => {
            if !felix_wire::supports_feature(peer_features, felix_wire::FEATURE_REDIRECT) {
                // A client that cannot decode `NotLeader` would lose the
                // connection to a message meant to help it. An error says the
                // same thing in a shape every client has always understood.
                return Some(
                    ClientError::new(
                        felix_wire::ErrorCode::NotLeader,
                        format!(
                            "stream {stream} is served by {node_id}; this broker does not own it"
                        ),
                    )
                    .into_message(),
                );
            }
            let addr = client_endpoints.and_then(|endpoints| endpoints.redirect_addr(&node_id));
            Some(Message::NotLeader {
                node_id,
                addr,
                generation,
            })
        }
        Dispatch::Unavailable(reason) => Some(
            ClientError::unavailable(
                &reason,
                format!("stream {stream} cannot be subscribed to right now: {reason}"),
            )
            .into_message(),
        ),
    }
}
