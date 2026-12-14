//! A cluster engine running on Raft whose runtime holds no memory group, so
//! every write to an in-memory shard that the fence admits is still refused.

use std::sync::Arc;

use felix_broker::Broker;
use felix_replication::raft::GroupRuntime;

use crate::shards::raft::RaftShards;
use crate::shards::raft::standalone::NoPeers;
use crate::shards::routing::StreamEngine;

/// Set Raft on `engine` over a fresh runtime with no groups. The runtime is
/// handed back so the caller can keep it alive.
pub(crate) fn set_raft_without_groups(engine: &StreamEngine, broker: &Arc<Broker>) -> GroupRuntime {
    let runtime =
        GroupRuntime::start("broker-a", Default::default(), Arc::new(NoPeers)).expect("runtime");
    engine.set_raft(RaftShards::new(
        Arc::clone(broker),
        runtime.clone(),
        "broker-a".to_string(),
        Arc::new(felix_common::fleet::FleetGate::new(Vec::<String>::new())),
    ));
    runtime
}

/// A cluster broker whose Raft engine serves in-memory stream shards: the
/// lease holds, and stream `ticks` of tenant `t1` is registered in memory.
/// Its fleet gate has finalized nothing, as before the registration's
/// answer arrives.
pub(crate) struct EngineServed {
    pub(crate) broker: Arc<Broker>,
    pub(crate) shards: Arc<RaftShards>,
    pub(crate) runtime: GroupRuntime,
    pub(crate) lease: Arc<crate::cluster::lease::LeaseState>,
    pub(crate) ingress: Arc<crate::shards::routing::IngressRouter>,
    pub(crate) engine: Arc<StreamEngine>,
    pub(crate) fleet: Arc<felix_common::fleet::FleetGate>,
    _root: tempfile::TempDir,
}

pub(crate) const LOCAL: &str = "broker-a";

pub(crate) async fn engine_served() -> EngineServed {
    engine_served_as(LOCAL).await
}

/// [`engine_served`] for the broker named `local`.
pub(crate) async fn engine_served_as(local: &str) -> EngineServed {
    engine_served_on(local, false).await
}

/// [`engine_served`] on a broker configured to serve consumer groups, as a
/// broker with durable storage is.
pub(crate) async fn engine_served_with_groups() -> EngineServed {
    engine_served_on(LOCAL, true).await
}

async fn engine_served_on(local: &str, groups: bool) -> EngineServed {
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let config = felix_storage::log::LogConfig {
        fsync_mode: felix_storage::log::FsyncMode::None,
        preallocate_segments: false,
        ..Default::default()
    };
    let streams = match groups {
        true => root.path().join("streams"),
        false => root.path().to_path_buf(),
    };
    let storage = felix_broker::DurableStorage::open(&streams, config.clone()).expect("storage");
    let mut broker =
        Broker::new(felix_storage::EphemeralCache::new().into()).with_durable_storage(storage);
    if groups {
        broker = broker.with_consumer_groups(
            Arc::new(
                felix_broker::ConsumerGroups::open(root.path().join("groups"), config.clone())
                    .expect("groups"),
            ),
            Arc::new(
                felix_broker::DeadLetters::open(root.path().join("dead-letters"), config)
                    .expect("dead letters"),
            ),
            std::time::Duration::from_secs(30),
            3,
        );
    }
    broker.register_tenant("t1").await.expect("tenant");
    broker.register_namespace("t1", "ns").await.expect("ns");
    broker
        .register_stream(
            "t1",
            "ns",
            "ticks",
            felix_broker::StreamMetadata {
                durable: false,
                shards: 1,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    let broker = Arc::new(broker);
    let feature = felix_common::fleet::RAFT_MEMORY_SHARDS.name();
    let fleet = Arc::new(felix_common::fleet::FleetGate::new([feature]));
    let runtime =
        GroupRuntime::start(local, Default::default(), Arc::new(NoPeers)).expect("runtime");
    let shards = RaftShards::new(
        Arc::clone(&broker),
        runtime.clone(),
        local.to_string(),
        Arc::clone(&fleet),
    );
    let lease = Arc::new(crate::cluster::lease::LeaseState::on_tokio_clock(
        std::time::Duration::from_secs(4),
    ));
    lease.renew();
    shards.follow_lease(Arc::clone(&lease));
    let router = Arc::new(felix_router::ShardRouter::new(
        local,
        "us-west-2",
        felix_router::RegionRouter::new("us-west-2".to_string()),
    ));
    let ingress = Arc::new(crate::shards::routing::IngressRouter::new(router));
    ingress.bind_lease(Arc::clone(&lease));
    ingress.set_engine_shards(Arc::clone(&shards) as Arc<dyn EngineShards>);
    let engine = Arc::new(StreamEngine::new(Some(Arc::clone(&ingress))));
    engine.set_raft(Arc::clone(&shards));
    EngineServed {
        broker,
        shards,
        runtime,
        lease,
        ingress,
        engine,
        fleet,
        _root: root,
    }
}

/// Shard 0 of `ticks`.
pub(crate) fn ticks() -> crate::shards::ShardKey {
    crate::shards::ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "ticks".to_string(),
        shard: 0,
        kind: crate::shards::ShardKind::Stream,
    }
}

/// An assignment of `ticks` to `leader` at `generation`.
pub(crate) fn ticks_on(leader: &str, generation: u64) -> crate::shards::watch::ShardAssignment {
    crate::shards::watch::ShardAssignment {
        key: ticks(),
        leader: leader.to_string(),
        replicas: Vec::new(),
        generation,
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
    }
}

impl EngineServed {
    /// One feed pass's in-memory shards, as the feed hands them over.
    pub(crate) async fn feed(&self, of: &[crate::shards::watch::ShardAssignment]) {
        use crate::shards::routing::EngineShards;
        let fed: felix_common::random::HashMap<_, _> =
            of.iter().map(|a| (a.key.clone(), a.clone())).collect();
        self.shards.serve_memory(&fed).await;
    }
}

/// A standalone broker's memory-only engine over a broker, as
/// [`crate::node::start_memory_only_engine`] starts it: each in-memory stream
/// shard is a memory group of one. Its groups stop when this is dropped.
pub(crate) struct MemoryOnly {
    pub(crate) engine: Arc<StreamEngine>,
    _stop: tokio_util::sync::DropGuard,
}

impl MemoryOnly {
    pub(crate) fn start(broker: &Arc<Broker>) -> Self {
        let stop = tokio_util::sync::CancellationToken::new();
        let started = crate::node::start_memory_only_engine(
            broker,
            &stop,
            &tokio_util::task::TaskTracker::new(),
        )
        .expect("memory-only engine");
        Self {
            engine: Arc::clone(&started.engine),
            _stop: stop.drop_guard(),
        }
    }

    /// Shard `shard` of an in-memory stream, with its memory group open: the
    /// shard and generation a local publish to it names.
    pub(crate) async fn shard(
        &self,
        tenant: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> (crate::shards::ShardKey, u64) {
        let key = crate::shards::ShardKey {
            tenant_id: tenant.to_string(),
            namespace: namespace.to_string(),
            stream: stream.to_string(),
            shard,
            kind: crate::shards::ShardKind::Stream,
        };
        match self.engine.standalone_dispatch_write(&key).await {
            Some(crate::shards::routing::Dispatch::Local { generation }) => (key, generation),
            other => panic!("no memory group serves {key:?}: {other:?}"),
        }
    }
}
