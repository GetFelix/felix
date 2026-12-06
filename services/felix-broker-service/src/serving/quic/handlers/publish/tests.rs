//! Unit tests for the publish path: admission, scheduling, enqueue policy, depth
//! accounting, ack handling, and the control/uni handler entry points.

mod ack;
mod admission;
mod answer_lease;
mod commit_ack;
mod control_batch;
mod control_binary;
mod declared_width;
mod direct;
mod durable_default_ack;
mod explicit_shard;
mod group_commit;
mod idempotent_acks;
mod ingress;
mod lanes;
mod lease_headroom;
#[cfg(feature = "raft")]
mod memory_engine;
#[cfg(feature = "raft")]
mod memory_group;
#[cfg(feature = "raft")]
mod on_raft;
mod ownership_gate;
mod routing;
mod stream_cache;
mod tenant_quota;
mod uni;

use felix_common::random::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use felix_authz::PermissionMatcher;
use felix_broker::Broker;
use felix_storage::EphemeralCache;
use felix_wire::{Frame, Message};
use tokio::sync::Semaphore;
use tokio::sync::{mpsc, watch};

use super::ingress::enqueue_publish;
use super::route::{PublishRoute, publish_target, resolve_route};
use super::scheduler::{PublishScheduler, TestReceiver, TestSender};
use super::stream_cache::{push_decimal, push_stream_cache_key};
use super::*;
use crate::serving::auth::AuthContext;
use crate::serving::forward::ForwardTarget;
use crate::serving::quic::errors::AckEnqueueError;
use crate::serving::quic::{
    ACK_HI_WATER, ACK_TIMEOUT_THRESHOLD, ACK_TIMEOUT_WINDOW, GLOBAL_ACK_DEPTH,
};
use crate::shards::routing::IngressRouter;

// These publish-path tests don't exercise subscription delivery; this just gives
// `PublishContext::lane_manager` a real (if unused) instance to satisfy the type.
fn test_lane_manager() -> Arc<WriterLaneManager> {
    WriterLaneManager::new(&crate::config::BrokerConfig::default())
}

fn reset_global_ack_depth() {
    GLOBAL_ACK_DEPTH.store(0, Ordering::Relaxed);
}

/// A context whose queue holds `buffer` jobs and has no executors: the
/// receiver takes what was queued, and the sender fills it.
fn make_publish_context(buffer: usize) -> (PublishContext, TestReceiver, TestSender) {
    let (scheduler, tx, rx) = test_channel(buffer);
    (context_with(scheduler), rx, tx)
}

/// A context with no cluster and no budgets, feeding `scheduler`.
pub(super) fn context_with(scheduler: Arc<PublishScheduler>) -> PublishContext {
    PublishContext {
        ingress: None,
        client_endpoints: None,
        peers: None,
        lease: None,
        lease_headroom: Duration::ZERO,
        engine: Default::default(),
        quorum_timeout: Duration::from_secs(1),
        scheduler,
        wait_timeout: Duration::from_millis(100),
        admission: Arc::new(PublishAdmission::unlimited()),
        conn_admission: Arc::new(PublishAdmission::unlimited()),
        identity: IdentityLimits::unlimited(),
        lane_manager: test_lane_manager(),
        ingress_wait: false,
        preauth: std::sync::Arc::new(crate::serving::quic::preauth::PreAuthGate::new(
            &crate::config::BrokerConfig::default(),
        )),
        tenant_rates: std::sync::Arc::new(crate::serving::limits::TenantRates::unlimited()),
        publish_window: 0,
        ack_durable_on_commit: false,
        parked: None,
    }
}

fn make_job() -> PublishJob {
    PublishJob {
        headers: None,
        target: PublishTarget::Named {
            tenant_id: "tenant".to_string(),
            namespace: "ns".to_string(),
            stream: "stream".to_string(),
        },
        payloads: vec![Bytes::from_static(b"payload")],
        response: None,
        acked_on_enqueue: false,
        admission_permit: None,
        publisher: None,
    }
}

fn make_auth_ctx(tenant_id: &str, perms: &[&str]) -> AuthContext {
    let patterns = perms.iter().map(|p| (*p).to_string()).collect::<Vec<_>>();
    let matcher = PermissionMatcher::from_strings(&patterns).expect("parse perms");
    AuthContext {
        subject: "test-principal".to_string(),
        actor: None,
        publisher: Some(bytes::Bytes::from_static(b"test-principal")),
        scope: crate::serving::auth::Scope::new(tenant_id.to_string(), matcher),
        token: "test-token".into(),
        issued_at: 0,
        expires_at: i64::MAX,
        lease_token: false,
        revocable: crate::serving::revocation::Revocable::new(
            Default::default(),
            tenant_id.to_string(),
            "test-principal".to_string(),
            None,
            0,
        ),
        client_chain: None,
    }
}

fn make_binary_publish_frame(tenant_id: &str, namespace: &str, stream: &str) -> Frame {
    let payloads = vec![b"payload".to_vec()];
    felix_wire::binary::encode_publish_batch(tenant_id, namespace, stream, &payloads)
        .expect("encode publish batch")
}

/// A broker with the stream registered, so only the ownership gate can
/// refuse anything below.
async fn broker_with_stream() -> Broker {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant("t1").await.expect("tenant");
    broker
        .register_namespace("t1", "ns")
        .await
        .expect("namespace");
    broker
        .register_stream(
            "t1",
            "ns",
            "stream",
            felix_broker::StreamMetadata::default(),
        )
        .await
        .expect("stream");
    broker
}

fn watch_key() -> crate::shards::ShardKey {
    crate::shards::ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "stream".to_string(),
        shard: 0,
        kind: crate::shards::ShardKind::Stream,
    }
}

fn ingress_for(leader: &str) -> IngressRouter {
    ingress_with_replicas(leader, Vec::new())
}

fn ingress_with_replicas(leader: &str, replicas: Vec<String>) -> IngressRouter {
    IngressRouter::new(router_with_replicas(leader, replicas))
}

/// [`ingress_for`] with an engine serving the shards the routes name this
/// broker the leader of.
fn served_ingress_for(leader: &str) -> IngressRouter {
    crate::test_support::served_engine::serving_every_stream(router_with_replicas(
        leader,
        Vec::new(),
    ))
}

fn router_with_replicas(leader: &str, replicas: Vec<String>) -> Arc<felix_router::ShardRouter> {
    let router = Arc::new(felix_router::ShardRouter::new(
        "broker-a",
        "us-west-2",
        felix_router::RegionRouter::new("us-west-2".to_string()),
    ));
    let assignment = crate::shards::watch::ShardAssignment {
        key: watch_key(),
        leader: leader.to_string(),
        replicas,
        generation: 1,
        state: "active".to_string(),
        successor: None,
        routing: Default::default(),
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        target: None,
        targets_withheld: false,
        raft_formed: None,
        raft_voters: None,
        raft_bases: None,
        raft_seed: None,
        raft_floor: None,
        move_reason: None,
        placed: None,
    };
    let assignments: HashMap<crate::shards::ShardKey, crate::shards::watch::ShardAssignment> =
        [(watch_key(), assignment)].into_iter().collect();
    // A catalog with both brokers in it, because a route is only usable when
    // the owner's id has an address behind it. An empty catalog would make
    // every remote shard look unavailable rather than forwardable, which is
    // the wrong thing for these tests to be asserting against.
    let nodes: HashMap<String, felix_router::NodeRef> = ["broker-a", "broker-b"]
        .into_iter()
        .enumerate()
        .map(|(index, node_id)| {
            (
                node_id.to_string(),
                felix_router::NodeRef {
                    node_id: node_id.to_string(),
                    advertise_addr: std::net::SocketAddr::from((
                        [127, 0, 0, 1],
                        7000 + index as u16,
                    )),
                    region: "us-west-2".to_string(),
                    live: true,
                },
            )
        })
        .collect();
    router.publish(
        crate::shards::routing::routing_table_from(&assignments, &nodes),
        &nodes,
    );

    router
}
