//! A forwarded publish to an in-memory shard goes through the shard's memory
//! group when this broker runs Raft.

use super::*;
use crate::shards::routing::EngineShards;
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

/// An owner whose Raft engine serves the in-memory shard of [`STREAM`] at
/// [`GENERATION`] through a memory group, with its lease held.
struct Served {
    broker: Arc<Broker>,
    runtime: felix_replication::raft::GroupRuntime,
    lease: Arc<crate::cluster::lease::LeaseState>,
    shards: Arc<crate::shards::raft::RaftShards>,
    key: crate::shards::ShardKey,
    handler: ForwardingHandler,
    _root: TempDir,
}

async fn served() -> Served {
    served_at(0, 0, 0).await
}

/// [`served`], with the stream registered at incarnation `registered`, its
/// group at `group`, and the owner's routes at `routed`.
async fn served_at(registered: u64, group: u64, routed: u64) -> Served {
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
                incarnation: group,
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
        router_at(routed),
        |engine| {
            let ingress = engine.serving().expect("a cluster engine");
            ingress.bind_lease(Arc::clone(&lease));
            ingress.set_engine_shards(Arc::clone(&shards) as Arc<dyn EngineShards>);
            engine.set_raft(Arc::clone(&shards));
        },
    );
    let mut assignment = crate::test_support::memory_groups::ticks_on(LOCAL, GENERATION);
    assignment.key = key.clone();
    assignment.incarnation = group;
    shards
        .serve_memory(&[(key.clone(), assignment)].into_iter().collect())
        .await;
    if registered != group {
        // A group opens only for the registered stream, so the catalog moves
        // on once it is serving.
        broker
            .register_stream(
                TENANT,
                NAMESPACE,
                STREAM,
                StreamMetadata {
                    durable: false,
                    shards: 1,
                    incarnation: registered,
                    ..Default::default()
                },
            )
            .await
            .expect("created again");
        let engine = shards.memory();
        assert_eq!(engine.incarnation(&key), Some(group), "the group is gone");
    }
    Served {
        broker,
        runtime,
        lease,
        shards,
        key,
        handler,
        _root: root,
    }
}

impl Served {
    /// The index the group's next write lands at, taken by writing one.
    async fn probe(&self) -> Index {
        self.runtime
            .write_memory_in_order(
                &self.key,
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
}

/// **A forwarded publish to an in-memory shard the Raft engine serves goes
/// through its memory group alone**: the fence, closed here, is not entered,
/// and the write lands in the group's log before it is answered, with no
/// offsets.
#[tokio::test]
async fn a_forward_to_an_engine_served_in_memory_shard_lands_in_its_group() {
    let served = served().await;
    let before = served.probe().await;

    match served.handler.apply(forwarded()).await {
        // A stream with no log has no offsets: an empty range, not `0..=0`,
        // which a requester would take for a real one.
        InternalMessage::ForwardPublishOk(ok) => {
            assert_eq!((ok.first_offset, ok.last_offset), (1, 0));
            assert_eq!(ok.offsets(), None);
        }
        other => panic!("a forward to an engine-served shard was not acknowledged: {other:?}"),
    }
    assert_eq!(
        served.probe().await,
        Index::new(before.get() + 2),
        "the group missed it"
    );
}

/// **A publish sent to a non-owner is written by the owner and acknowledged
/// back over the internal transport**, through the owner's memory group, and
/// reaches the owner's subscribers.
#[tokio::test]
async fn a_forwarded_publish_is_written_by_the_owner() {
    use crate::serving::forward::{ForwardKey, ForwardTarget, forward_publish};
    use felix_replication::peer::{PeerPool, PeerServer, PeerTransportConfig};
    use tokio_util::sync::CancellationToken;

    let Served {
        broker,
        handler,
        runtime: _runtime,
        _root,
        ..
    } = served().await;
    // Subscribed before the forward, so a delivery proves the owner applied it
    // rather than merely answering.
    let mut subscription = broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let config = PeerTransportConfig {
        bind: "127.0.0.1:0".parse().expect("addr"),
        request_timeout: Duration::from_millis(500),
        handshake_timeout: Duration::from_millis(500),
        reconnect_base: Duration::from_millis(10),
        reconnect_max: Duration::from_millis(20),
        ..Default::default()
    };
    let server = PeerServer::bind(LOCAL.to_string(), &config, Arc::new(handler)).expect("bind");
    let addr = server.local_addr().expect("addr");
    let stop = CancellationToken::new();
    let listening = tokio::spawn(server.serve(stop.clone()));
    let pool =
        PeerPool::new("broker-b".to_string(), config, CancellationToken::new()).expect("pool");

    let offsets = forward_publish(
        &pool,
        &ForwardTarget {
            node_id: LOCAL.to_string(),
            advertise_addr: addr,
            generation: GENERATION,
            incarnation: 0,
        },
        &ForwardKey {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            stream: STREAM.to_string(),
            shard: 0,
        },
        AckMode::OnCommit,
        &Credentials::new().publisher(),
        vec![Bytes::from_static(b"hello")],
        None,
        None,
        Duration::from_secs(30),
    )
    .await
    .expect("the owner must accept a publish for a shard it owns");
    // An in-memory stream: no log, so no offsets, rather than a made-up 0.
    assert_eq!(offsets, None);
    let delivered = tokio::time::timeout(Duration::from_secs(2), subscription.recv())
        .await
        .expect("the owner never delivered the forwarded record")
        .expect("subscription closed");
    assert_eq!(delivered, Bytes::from_static(b"hello"));

    pool.shutdown().await;
    stop.cancel();
    let _ = tokio::time::timeout(Duration::from_secs(2), listening).await;
}

/// **A forwarded write to an in-memory shard whose lease has lapsed is
/// refused**, through the owner's own check, and nothing reaches the group.
#[tokio::test]
async fn a_forward_to_an_in_memory_shard_whose_lease_lapsed_is_refused() {
    let served = served().await;
    let before = served.probe().await;
    served.lease.surrender();

    let answer = served.handler.apply(forwarded()).await;
    // Refused through the handler's wiring. The group's own lease gate
    // refuses the same write, so this holds with or without the owner's check.
    assert!(
        matches!(answer, InternalMessage::ForwardPublishError(_)),
        "a forward after the lease lapsed was not refused: {answer:?}"
    );
    served.lease.renew();
    assert_eq!(
        served.probe().await,
        Index::new(before.get() + 1),
        "the refused write landed"
    );
}

/// **A forward that reaches an owner that has released the shard is refused
/// and writes nothing**: the release closed the group to new writes, so the
/// sender's retry finds the successor rather than a copy of the batch landing
/// on the old owner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forward_to_a_released_in_memory_shard_is_refused_unwritten() {
    let served = served().await;
    let mut subscription = served
        .broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut release = crate::test_support::memory_groups::ticks_on(LOCAL, GENERATION + 1);
    release.key = served.key.clone();
    release.state = "draining".to_string();
    release.successor = Some("broker-b".to_string());
    release.replicas = vec!["broker-b".to_string()];
    let fed = [(served.key.clone(), release)].into_iter().collect();
    served.shards.serve_memory(&fed).await;
    assert_eq!(
        served.shards.released_memory(),
        vec![(served.key.clone(), GENERATION + 1)]
    );

    let answer = served.handler.apply(forwarded()).await;
    assert!(
        matches!(
            &answer,
            InternalMessage::ForwardPublishError(err)
                if err.code == ErrorCode::Unavailable && err.detail.contains("stopped serving it")
        ),
        "a forward to a released shard was not refused as unavailable: {answer:?}"
    );
    let heard = tokio::time::timeout(Duration::from_millis(200), subscription.recv()).await;
    assert!(
        !matches!(heard, Ok(Some(_))),
        "the refused forward reached a subscriber: {heard:?}"
    );
}

/// **A forward for a deleted in-memory stream is not written to the group of
/// the one created again**, though the owner's routes have not caught up with
/// its groups and the generations are equal.
#[tokio::test]
async fn a_forward_for_another_incarnation_does_not_reach_a_memory_group() {
    let served = served_at(6, 6, 5).await;
    let mut subscription = served
        .broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    let mut stale = forwarded();
    stale.shard.incarnation = Some(5);
    match served.handler.apply(stale).await {
        InternalMessage::ForwardPublishError(err) => {
            assert_eq!(err.code, ErrorCode::StaleRoute, "{}", err.detail);
        }
        other => panic!("written to the new stream: {other:?}"),
    }
    let delivered = tokio::time::timeout(Duration::from_millis(200), subscription.recv()).await;
    assert!(delivered.is_err(), "delivered: {delivered:?}");
}

/// **A forward for a deleted in-memory stream does not reach the subscribers
/// of the one created again** when only the catalog has caught up: the
/// owner's routes and its memory group still belong to the deleted one.
#[tokio::test]
async fn a_forward_does_not_reach_subscribers_of_a_later_registration() {
    let served = served_at(6, 5, 5).await;
    let mut subscription = served
        .broker
        .subscribe(TENANT, NAMESPACE, STREAM, 0)
        .await
        .expect("subscribe");
    for producer in [
        None,
        Some(ForwardProducer {
            producer_id: 41,
            sequence: 0,
            per_record: false,
        }),
    ] {
        let mut stale = forwarded();
        stale.shard.incarnation = Some(5);
        stale.producer = producer;
        match served.handler.apply(stale).await {
            InternalMessage::ForwardPublishError(err) => {
                assert_eq!(err.code, ErrorCode::StaleRoute, "{}", err.detail);
            }
            other => panic!("delivered to the new stream: {other:?}"),
        }
    }
    let delivered = tokio::time::timeout(Duration::from_millis(200), subscription.recv()).await;
    assert!(delivered.is_err(), "delivered: {delivered:?}");
}

/// **A forward for the stream created again is not written in the deleted
/// one's group**, which is still open here after the catalog and the routes
/// have moved on.
#[tokio::test]
async fn a_forward_for_the_new_stream_is_not_written_in_the_old_group() {
    let served = served_at(6, 5, 6).await;
    let mut current = forwarded();
    current.shard.incarnation = Some(6);
    match served.handler.apply(current).await {
        InternalMessage::ForwardPublishError(err) => {
            assert_eq!(err.code, ErrorCode::StaleRoute, "{}", err.detail);
            assert!(err.detail.contains("incarnation 5"), "{}", err.detail);
        }
        other => panic!("acknowledged through the old group: {other:?}"),
    }
}
