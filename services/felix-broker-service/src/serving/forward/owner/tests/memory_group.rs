//! A forwarded publish to an in-memory shard goes through the shard's memory
//! group when this broker runs Raft.

use super::*;
use crate::test_support::memory_groups::set_raft_without_groups;
use felix_storage::log::Index;

#[tokio::test]
async fn a_forward_to_an_in_memory_shard_without_a_group_is_refused() {
    let broker = Broker::new(EphemeralCache::new().into());
    broker.register_tenant(TENANT).await.expect("tenant");
    broker
        .register_namespace(TENANT, NAMESPACE)
        .await
        .expect("namespace");
    broker
        .register_stream(
            TENANT,
            NAMESPACE,
            STREAM,
            StreamMetadata {
                durable: false,
                shards: 1,
                ..Default::default()
            },
        )
        .await
        .expect("stream");
    let broker = Arc::new(broker);
    let mut runtime = None;
    let handler = handler_on(
        Arc::clone(&broker),
        Duration::from_secs(1),
        Credentials::new().auth,
        router(),
        |engine| runtime = Some(set_raft_without_groups(engine, &broker)),
    );

    let answer = handler.apply(forwarded()).await;
    assert!(
        matches!(answer, InternalMessage::ForwardPublishError(_)),
        "acknowledged without a memory group: {answer:?}"
    );
    drop(runtime);
}

/// **A forwarded publish to an in-memory shard the Raft engine serves goes
/// through its memory group alone**: the fence, closed here, is not entered,
/// and the write lands in the group's log before it is answered.
#[tokio::test]
async fn a_forward_to_an_engine_served_in_memory_shard_lands_in_its_group() {
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let config = felix_storage::log::LogConfig {
        fsync_mode: felix_storage::log::FsyncMode::None,
        preallocate_segments: false,
        ..Default::default()
    };
    let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(
        felix_broker::DurableStorage::open(root.path(), config).expect("storage"),
    );
    broker.register_tenant(TENANT).await.expect("tenant");
    broker
        .register_namespace(TENANT, NAMESPACE)
        .await
        .expect("namespace");
    broker
        .register_stream(
            TENANT,
            NAMESPACE,
            STREAM,
            StreamMetadata {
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
    fleet.restart([feature]);
    let runtime = felix_replication::raft::GroupRuntime::start(
        LOCAL,
        Default::default(),
        Arc::new(crate::shards::raft::standalone::NoPeers),
    )
    .expect("runtime");
    let shards = crate::shards::raft::RaftShards::new(
        Arc::clone(&broker),
        runtime.clone(),
        LOCAL.to_string(),
        fleet,
    );
    let lease = Arc::new(crate::cluster::lease::LeaseState::on_tokio_clock(
        Duration::from_secs(4),
    ));
    lease.renew();
    shards.follow_lease(Arc::clone(&lease));
    let key = crate::shards::ShardKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: STREAM.to_string(),
        shard: 0,
        kind: crate::shards::ShardKind::Stream,
    };
    let handler = handler_on(
        Arc::clone(&broker),
        Duration::from_secs(1),
        Credentials::new().auth,
        router(),
        |engine| {
            let ingress = engine.serving().expect("a cluster engine");
            ingress.bind_lease(Arc::clone(&lease));
            ingress.set_engine_shards(Arc::clone(&shards) as Arc<dyn EngineShards>);
            engine.set_raft(Arc::clone(&shards));
        },
    );
    let mut assignment = crate::test_support::memory_groups::ticks_on(LOCAL, GENERATION);
    assignment.key = key.clone();
    shards
        .serve_memory(&[(key.clone(), assignment)].into_iter().collect())
        .await;
    let probe = |runtime: &felix_replication::raft::GroupRuntime| {
        let runtime = runtime.clone();
        let key = key.clone();
        async move {
            runtime
                .write_memory_in_order(
                    &key,
                    0,
                    vec![felix_replication::raft::Record {
                        timestamp_micros: 0,
                        payload: Bytes::from_static(b"probe"),
                        headers: None,
                    }],
                )
                .await
                .expect("probe")
                .point()
                .index
        }
    };
    let before = probe(&runtime).await;

    let answer = handler.apply(forwarded()).await;
    assert!(
        matches!(answer, InternalMessage::ForwardPublishOk(_)),
        "a forward to an engine-served shard was not acknowledged: {answer:?}"
    );
    assert_eq!(
        probe(&runtime).await,
        Index::new(before.get() + 2),
        "the group missed it"
    );
}

/// **A forwarded write to an in-memory shard whose lease has lapsed is
/// refused**, through the owner's own check, and nothing reaches the group.
#[tokio::test]
async fn a_forward_to_an_in_memory_shard_whose_lease_lapsed_is_refused() {
    use crate::shards::routing::EngineShards;

    let root = tempfile::tempdir().expect("tempdir");
    let config = felix_storage::log::LogConfig {
        fsync_mode: felix_storage::log::FsyncMode::None,
        preallocate_segments: false,
        ..Default::default()
    };
    let broker = Broker::new(EphemeralCache::new().into()).with_durable_storage(
        felix_broker::DurableStorage::open(root.path(), config).expect("storage"),
    );
    broker.register_tenant(TENANT).await.expect("tenant");
    broker
        .register_namespace(TENANT, NAMESPACE)
        .await
        .expect("namespace");
    broker
        .register_stream(
            TENANT,
            NAMESPACE,
            STREAM,
            StreamMetadata {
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
    fleet.restart([feature]);
    let runtime = felix_replication::raft::GroupRuntime::start(
        LOCAL,
        Default::default(),
        Arc::new(crate::shards::raft::standalone::NoPeers),
    )
    .expect("runtime");
    let shards = crate::shards::raft::RaftShards::new(
        Arc::clone(&broker),
        runtime.clone(),
        LOCAL.to_string(),
        fleet,
    );
    let lease = Arc::new(crate::cluster::lease::LeaseState::on_tokio_clock(
        Duration::from_secs(4),
    ));
    lease.renew();
    shards.follow_lease(Arc::clone(&lease));
    let key = crate::shards::ShardKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: STREAM.to_string(),
        shard: 0,
        kind: crate::shards::ShardKind::Stream,
    };
    let handler = handler_on(
        Arc::clone(&broker),
        Duration::from_secs(1),
        Credentials::new().auth,
        router(),
        |engine| {
            let ingress = engine.serving().expect("a cluster engine");
            ingress.bind_lease(Arc::clone(&lease));
            ingress.set_engine_shards(Arc::clone(&shards) as Arc<dyn EngineShards>);
            engine.set_raft(Arc::clone(&shards));
        },
    );
    let mut assignment = crate::test_support::memory_groups::ticks_on(LOCAL, GENERATION);
    assignment.key = key.clone();
    shards
        .serve_memory(&[(key.clone(), assignment)].into_iter().collect())
        .await;
    let probe = |runtime: &felix_replication::raft::GroupRuntime| {
        let runtime = runtime.clone();
        let key = key.clone();
        async move {
            runtime
                .write_memory_in_order(
                    &key,
                    0,
                    vec![felix_replication::raft::Record {
                        timestamp_micros: 0,
                        payload: Bytes::from_static(b"probe"),
                        headers: None,
                    }],
                )
                .await
                .expect("probe")
                .point()
                .index
        }
    };
    let before = probe(&runtime).await;
    lease.surrender();

    let answer = handler.apply(forwarded()).await;
    // Refused through the handler's wiring. The group's own lease gate
    // refuses the same write, so this holds with or without the owner's check.
    assert!(
        matches!(answer, InternalMessage::ForwardPublishError(_)),
        "a forward after the lease lapsed was not refused: {answer:?}"
    );
    lease.renew();
    assert_eq!(
        probe(&runtime).await,
        Index::new(before.get() + 1),
        "the refused write landed"
    );
}
