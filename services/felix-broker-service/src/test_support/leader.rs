//! A broker with one shard of each kind registered, and an ingress router
//! whose routes name it the leader of all of them.
//!
//! A stand-in engine serves each of them, as the Raft engine does for a shard
//! it leads. Without an engine the router answers `NotReady`: a cluster
//! member serves a shard only through an engine.

use felix_common::random::HashMap;
use std::sync::Arc;
use std::time::Duration;

use felix_broker::{Broker, CacheMetadata, StreamMetadata};
use felix_router::{NodeRef, RegionRouter, ShardRouter};
use felix_storage::LogCache;
use felix_storage::log::{FsyncMode, LogConfig};
use tempfile::TempDir;

use crate::shards::routing::hold::MoveHold;
use crate::shards::routing::{EngineShards, IngressRouter, routing_table_from};
use crate::shards::watch::ShardAssignment;
use crate::shards::{ShardKey, ShardKind};
use crate::test_support::served_engine::ServedEngine;

pub(crate) const TENANT: &str = "t1";
pub(crate) const NAMESPACE: &str = "ns";
/// A durable stream, whose publishes take the split claim-then-complete path.
pub(crate) const DURABLE: &str = "orders";
/// An ephemeral stream, whose publishes complete inline.
pub(crate) const EPHEMERAL: &str = "events";
/// A durable `Quorum` stream placed with a follower ([`SUCCESSOR`]), so its
/// commit point is the quorum mark rather than the local tail.
pub(crate) const QUORUM: &str = "ledger";
pub(crate) const CACHE: &str = "sessions";
/// A `Quorum` cache placed with a follower ([`SUCCESSOR`]), so its writes and
/// reads wait on the quorum marks.
pub(crate) const QUORUM_CACHE: &str = "sessions-quorum";
pub(crate) const GENERATION: u64 = crate::test_support::served_engine::GENERATION;
const NODE: &str = "broker-a";
/// Where [`Leader::cut_over`] moves a shard.
pub(crate) const SUCCESSOR: &str = "broker-b";

pub(crate) struct Leader {
    pub(crate) broker: Arc<Broker>,
    pub(crate) ingress: Arc<IngressRouter>,
    engine: Arc<ServedEngine>,
    _dir: TempDir,
}

impl Leader {
    pub(crate) async fn start() -> Self {
        Self::start_holding(MoveHold::disabled()).await
    }

    /// [`Self::start`], holding writes to a moving shard under `hold`.
    pub(crate) async fn start_holding(hold: MoveHold) -> Self {
        Self::start_serving(hold, ServedEngine::in_memory([stream_key(EPHEMERAL)])).await
    }

    /// [`Self::start`] with every shard admitted by the fence, durable
    /// streams and caches too. A Raft cluster admits only in-memory shards
    /// there, so this is only for the fence's own lease checks on the
    /// hybrid path; a test of a shard's lease or leadership uses the Raft
    /// fixtures.
    pub(crate) async fn start_admitting_every_shard() -> Self {
        Self::start_serving(MoveHold::disabled(), ServedEngine::default()).await
    }

    async fn start_serving(hold: MoveHold, engine: ServedEngine) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let config = LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..LogConfig::default()
        };
        let root = dir.path();
        let broker = Broker::new(Box::new(
            LogCache::open(root.join("caches"), config.clone()).expect("cache"),
        ))
        .with_durable_storage(
            felix_broker::DurableStorage::open(root.join("streams"), config.clone())
                .expect("streams"),
        )
        .with_consumer_groups(
            Arc::new(
                felix_broker::ConsumerGroups::open(root.join("groups"), config.clone())
                    .expect("groups"),
            ),
            Arc::new(
                felix_broker::DeadLetters::open(root.join("dead-letters"), config.clone())
                    .expect("dead letters"),
            ),
            Duration::from_secs(30),
            3,
        )
        .with_counters(Arc::new(
            felix_storage::CounterStore::open(root.join("counters"), config).expect("counters"),
        ));
        broker.register_tenant(TENANT).await.expect("tenant");
        broker
            .register_namespace(TENANT, NAMESPACE)
            .await
            .expect("namespace");
        for (stream, durable, consistency) in [
            (DURABLE, true, felix_broker::ConsistencyLevel::Leader),
            (EPHEMERAL, false, felix_broker::ConsistencyLevel::Leader),
            (QUORUM, true, felix_broker::ConsistencyLevel::Quorum),
        ] {
            broker
                .register_stream(
                    TENANT,
                    NAMESPACE,
                    stream,
                    StreamMetadata {
                        durable,
                        consistency,
                        ..Default::default()
                    },
                )
                .await
                .expect("stream");
        }
        broker
            .register_cache(TENANT, NAMESPACE, CACHE, CacheMetadata::default())
            .await
            .expect("cache");
        broker
            .register_cache(
                TENANT,
                NAMESPACE,
                QUORUM_CACHE,
                CacheMetadata {
                    consistency: felix_broker::ConsistencyLevel::Quorum,
                    ..Default::default()
                },
            )
            .await
            .expect("quorum cache");

        let keys = [
            stream_key(DURABLE),
            stream_key(EPHEMERAL),
            stream_key(QUORUM),
            cache_key(),
            quorum_cache_key(),
        ];
        let assignments: HashMap<ShardKey, ShardAssignment> = keys
            .iter()
            .map(|key| {
                let mut placed = assignment(key, "active");
                if key.stream == QUORUM || key.stream == QUORUM_CACHE {
                    placed.replicas = vec![SUCCESSOR.to_string()];
                }
                (key.clone(), placed)
            })
            .collect();
        let nodes: HashMap<String, NodeRef> = [(NODE, 7001), (SUCCESSOR, 7002)]
            .into_iter()
            .map(|(node_id, port)| {
                (
                    node_id.to_string(),
                    NodeRef {
                        node_id: node_id.to_string(),
                        advertise_addr: std::net::SocketAddr::from(([127, 0, 0, 1], port)),
                        region: "us-west-2".to_string(),
                        live: true,
                    },
                )
            })
            .collect();
        let router = Arc::new(ShardRouter::new(
            NODE,
            "us-west-2",
            RegionRouter::new("us-west-2".to_string()),
        ));
        router.publish(routing_table_from(&assignments, &nodes), &nodes);

        let engine = Arc::new(engine);
        let ingress = Arc::new(IngressRouter::new(Arc::clone(&router)).with_move_hold(hold));
        ingress.set_engine_shards(Arc::clone(&engine) as Arc<dyn EngineShards>);

        Self {
            broker: Arc::new(broker),
            ingress,
            engine,
            _dir: dir,
        }
    }

    /// Where `stream`'s shard 0 would write next: how many records it holds.
    pub(crate) async fn tail(&self, stream: &str) -> u64 {
        self.broker
            .cursor_tail(TENANT, NAMESPACE, stream, 0)
            .await
            .expect("tail")
            .next_seq()
    }

    /// Answer reads of an in-memory shard as a memory group that is not
    /// ready does.
    pub(crate) fn refuse_memory(&self, refusal: felix_replication::raft::MemoryRefusal) {
        self.engine.refuse(refusal);
    }

    /// Hold writes and reads to `lease`, as a running broker does.
    pub(crate) fn bind_lease(&self, lease: Arc<crate::cluster::lease::LeaseState>) {
        self.ingress.bind_lease(Arc::clone(&lease));
        self.engine.follow(lease);
    }

    /// Bind a freshly renewed lease to the fence, as a running broker does,
    /// and hand it back so a test can let it lapse.
    pub(crate) fn hold_lease(&self) -> Arc<crate::cluster::lease::LeaseState> {
        let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            3600,
        )));
        lease.renew();
        self.bind_lease(Arc::clone(&lease));
        lease
    }
}

pub(crate) fn stream_key(stream: &str) -> ShardKey {
    ShardKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: stream.to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    }
}

pub(crate) fn cache_key() -> ShardKey {
    ShardKey {
        kind: ShardKind::Cache,
        ..stream_key(CACHE)
    }
}

pub(crate) fn quorum_cache_key() -> ShardKey {
    ShardKey {
        kind: ShardKind::Cache,
        ..stream_key(QUORUM_CACHE)
    }
}

fn assignment(key: &ShardKey, state: &str) -> ShardAssignment {
    ShardAssignment {
        key: key.clone(),
        leader: NODE.to_string(),
        replicas: Vec::new(),
        generation: GENERATION,
        state: state.to_string(),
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
    }
}
