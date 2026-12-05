//! A cluster member leading one shard of each kind, with its write fence open
//! and the shards in the servable set, as the old shard lifecycle left them.
//!
//! [`Leader::fence_move`] closes it the way a move does, and leaves the
//! servable set the ingress router reads untouched. That is the window every
//! write-fence test is about: admission still says the shard is served here,
//! and only the fence can refuse the write.

use felix_common::random::HashMap;
use std::sync::Arc;
use std::time::Duration;

use felix_broker::{Broker, CacheMetadata, StreamMetadata};
use felix_router::{NodeRef, RegionRouter, ShardRouter};
use felix_storage::LogCache;
use felix_storage::log::{FsyncMode, LogConfig};
use tempfile::TempDir;

use crate::shards::lifecycle::fence::ShardFence;
use crate::shards::routing::hold::MoveHold;
use crate::shards::routing::{IngressRouter, ServableShards, routing_table_from};
use crate::shards::watch::ShardAssignment;
use crate::shards::{ShardKey, ShardKind};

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
pub(crate) const GENERATION: u64 = 1;
const NODE: &str = "broker-a";
/// Where [`Leader::cut_over`] moves a shard.
pub(crate) const SUCCESSOR: &str = "broker-b";

pub(crate) struct Leader {
    pub(crate) broker: Arc<Broker>,
    pub(crate) ingress: Arc<IngressRouter>,
    pub(crate) router: Arc<ShardRouter>,
    fence: Arc<ShardFence>,
    servable: ServableShards,
    assignments: HashMap<ShardKey, ShardAssignment>,
    nodes: HashMap<String, NodeRef>,
    _dir: TempDir,
}

impl Leader {
    pub(crate) async fn start() -> Self {
        Self::start_holding(MoveHold::disabled()).await
    }

    /// [`Self::start`], holding writes to a moving shard under `hold`.
    pub(crate) async fn start_holding(hold: MoveHold) -> Self {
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

        let fence = Arc::new(ShardFence::default());
        let servable: ServableShards = assignments
            .keys()
            .map(|key| {
                fence.open(key, GENERATION);
                (key.clone(), GENERATION)
            })
            .collect();
        let ingress = Arc::new(
            IngressRouter::new(Arc::clone(&router), Arc::clone(&fence)).with_move_hold(hold),
        );
        ingress.publish_servable(servable.clone());

        Self {
            broker: Arc::new(broker),
            ingress,
            router,
            fence,
            servable,
            assignments,
            nodes,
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

    /// Bind a freshly renewed lease to the fence, as a running broker does,
    /// and hand it back so a test can let it lapse.
    pub(crate) fn hold_lease(&self) -> Arc<crate::cluster::lease::LeaseState> {
        let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
            3600,
        )));
        lease.renew();
        self.ingress.bind_lease(Arc::clone(&lease));
        lease
    }

    /// What a move does to the old leader: the same generation, now draining.
    pub(crate) fn fence_move(&mut self, key: &ShardKey) {
        self.fence.close(key);
    }

    /// What the rest of a move does here: the view catches up with the
    /// fence, then names [`SUCCESSOR`] the leader at the next generation.
    pub(crate) fn cut_over(&mut self, key: &ShardKey) {
        let moved = ShardAssignment {
            leader: SUCCESSOR.to_string(),
            generation: GENERATION + 1,
            ..assignment(key, "active")
        };
        self.servable.remove(key);
        self.assignments.insert(key.clone(), moved);
        self.ingress.publish(
            routing_table_from(&self.assignments, &self.nodes),
            &self.nodes,
            self.servable.clone(),
        );
    }
}

/// An ingress router over `router` with every one of `assignments` open in its
/// fence and in the servable set, at the generation each names.
pub(crate) fn serving<'a>(
    router: Arc<ShardRouter>,
    assignments: impl IntoIterator<Item = &'a ShardAssignment>,
) -> IngressRouter {
    let fence = Arc::new(ShardFence::default());
    let servable: ServableShards = assignments
        .into_iter()
        .map(|assignment| {
            fence.open(&assignment.key, assignment.generation);
            (assignment.key.clone(), assignment.generation)
        })
        .collect();
    let ingress = IngressRouter::new(router, fence);
    ingress.publish_servable(servable);
    ingress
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
