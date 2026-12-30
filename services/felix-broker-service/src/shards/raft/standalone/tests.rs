use std::sync::Arc;
use std::time::Duration;

use felix_broker::{Broker, ConsistencyLevel};
use felix_replication::raft::GroupRuntime;
use felix_storage::log::FsyncMode;
use tokio_util::sync::CancellationToken;

use super::super::tests::{
    INCARNATION, broker, broker_at, cache_broker, key, open_root, plain, until,
};
use super::*;
use crate::serving::quic::handlers::publish::{
    Authority, PublishRoute, StreamHandleCache, resolve_route, shard_key_at,
};
use crate::shards::routing::{Dispatch, StreamEngine, dispatch};
use crate::shards::write::WriteAt;

/// A standalone broker's shards and the engine its serving paths ask, fed
/// by [`run`] until the returned token is cancelled.
pub(crate) fn standalone(
    broker: &Arc<Broker>,
) -> (Arc<RaftShards>, Arc<StreamEngine>, CancellationToken) {
    let (shards, engine) = members(broker, Arc::new(fleet_of_one()));
    let stop = CancellationToken::new();
    tokio::spawn(run(
        Arc::clone(&shards),
        Arc::clone(broker),
        Disk::Root,
        stop.clone(),
    ));
    (shards, engine, stop)
}

/// [`standalone`]'s shards on `fleet`, fed by nobody: the caller hands
/// them assignments, as a cluster's watch does.
pub(in crate::shards::raft) fn members(
    broker: &Arc<Broker>,
    fleet: Arc<felix_common::fleet::FleetGate>,
) -> (Arc<RaftShards>, Arc<StreamEngine>) {
    let runtime =
        GroupRuntime::start(LOCAL_MEMBER, Default::default(), Arc::new(NoPeers)).expect("runtime");
    let shards = RaftShards::new(Arc::clone(broker), runtime, LOCAL_MEMBER.to_string(), fleet);
    let engine = Arc::new(StreamEngine::default());
    engine.set_raft(Arc::clone(&shards));
    broker.set_read_bounds(Arc::new(crate::shards::routing::CommittedReads::new(
        Arc::clone(&engine),
    )));
    open_root(broker, &shards);
    (shards, engine)
}

/// Publish `payloads` to `orders` shard 0 the way the publish path does:
/// routed by `resolve_route` with no ingress router, then proposed to the
/// group at the term routing answered.
pub(in crate::shards::raft) async fn publish(
    broker: &Broker,
    engine: &StreamEngine,
    payloads: &[&'static [u8]],
) -> u64 {
    let route = resolve_route(
        broker,
        Authority {
            ingress: None,
            lease: None,
            engine: Some(engine),
        },
        &mut StreamHandleCache::default(),
        &mut String::new(),
        "t1",
        "ns",
        "orders",
        0,
    )
    .await;
    let PublishRoute::Local {
        handle, generation, ..
    } = route
    else {
        panic!("not routed here: {route:?}");
    };
    let shard = shard_key_at(None, Some(engine), "t1", "ns", "orders", 0).expect("a Raft key");
    let proposed = engine
        .write(
            &shard,
            WriteAt {
                broker,
                handle: &handle,
                term: generation,
                timeout: Duration::from_secs(10),
            },
            plain(payloads),
        )
        .expect("proposed");
    let mut offset = None;
    proposed
        .complete_then(|answered| offset = answered.expect("committed").first())
        .await;
    offset.expect("an offset")
}

pub(in crate::shards::raft) async fn led(shards: &Arc<RaftShards>) -> u64 {
    let orders = key("orders", 0);
    until("the standalone group to be led", || {
        shards.leading(&orders).is_some()
    })
    .await;
    shards.leading(&orders).expect("term")
}

/// **A standalone broker runs a durable stream shard as a Raft group of
/// one**, with no peer and no control plane: the feed opens, forms and
/// leads it off the broker's own registration. The hybrid never opens its
/// log.
#[tokio::test]
async fn a_standalone_durable_shard_is_a_group_of_one() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let (shards, engine, stop) = standalone(&broker);
    let orders = key("orders", 0);
    let term = led(&shards).await;

    assert!(engine.on_raft(&orders));
    assert!(!engine.on_raft(&key("scratch", 0)));
    assert_eq!(
        dispatch(None, &engine, &orders),
        Dispatch::Local { generation: term }
    );
    let storage = broker.durable_storage().expect("storage");
    assert!(
        storage
            .open_stream_for(
                "t1",
                "ns",
                "orders",
                0,
                None,
                super::super::tests::INCARNATION
            )
            .is_err(),
        "the hybrid opened the Raft member's log"
    );

    let first = publish(&broker, &engine, &[b"one", b"two"]).await;
    until("the batch commits", || {
        engine.committed_bound(&orders) == felix_broker::ReadBound::Committed(first + 2)
    })
    .await;
    stop.cancel();
    EngineShards::shutdown(&*shards).await;
}

/// **What a standalone broker wrote is there after a restart**, and the
/// group it reopens is led again with no control plane to vouch for it.
#[tokio::test]
async fn a_standalone_group_keeps_its_records_across_a_restart() {
    let root = tempfile::tempdir().expect("tempdir");
    let orders = key("orders", 0);
    let end = {
        let broker = broker(root.path()).await;
        let (shards, engine, stop) = standalone(&broker);
        led(&shards).await;
        let first = publish(&broker, &engine, &[b"one", b"two", b"three"]).await;
        until("the batch commits", || {
            engine.committed_bound(&orders) == felix_broker::ReadBound::Committed(first + 3)
        })
        .await;
        stop.cancel();
        assert!(EngineShards::shutdown(&*shards).await);
        first + 3
    };

    let broker = broker(root.path()).await;
    let (shards, engine, stop) = standalone(&broker);
    led(&shards).await;
    until("the records are readable again", || {
        matches!(
            engine.committed_bound(&orders),
            felix_broker::ReadBound::Committed(bound) if bound >= end
        )
    })
    .await;
    let next = publish(&broker, &engine, &[b"four"]).await;
    assert!(next >= end, "offset {next} reused below {end}");
    stop.cancel();
    EngineShards::shutdown(&*shards).await;
}

/// Write `payloads` to the in-memory stream `scratch` the way the publish
/// path does: routed by `resolve_route` with no ingress router, then passed
/// to the shard's memory group at the generation routing answered. True if
/// the group took it.
async fn write_scratch(broker: &Broker, engine: &StreamEngine, payloads: &[&'static [u8]]) -> bool {
    let route = resolve_route(
        broker,
        Authority {
            ingress: None,
            lease: None,
            engine: Some(engine),
        },
        &mut StreamHandleCache::default(),
        &mut String::new(),
        "t1",
        "ns",
        "scratch",
        0,
    )
    .await;
    let PublishRoute::Local { generation, .. } = route else {
        panic!("not routed here: {route:?}");
    };
    let shard = shard_key_at(None, Some(engine), "t1", "ns", "scratch", 0);
    let payloads: Vec<_> = payloads
        .iter()
        .map(|p| bytes::Bytes::from_static(p))
        .collect();
    engine
        .write_in_memory(shard.as_ref(), generation, None, &payloads, None)
        .await
        .is_ok()
}

/// **A standalone broker runs an in-memory stream shard as a memory
/// group**, as a cluster member does: the feed opens it off the broker's
/// own registration, and a write passes through it in the group's order.
#[tokio::test]
async fn a_standalone_in_memory_shard_runs_as_a_memory_group() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    let (shards, engine, stop) = standalone(&broker);
    let scratch = key("scratch", 0);
    until("the feed serves the in-memory shard", || {
        shards.memory().serves(&scratch)
    })
    .await;

    assert!(!engine.on_raft(&scratch), "a memory group has no log");
    assert_eq!(
        dispatch(None, &engine, &scratch),
        Dispatch::Local {
            generation: alone_memory_generation(0)
        }
    );
    assert!(
        write_scratch(&broker, &engine, &[b"one", b"two"]).await,
        "the write bypassed the memory group"
    );
    stop.cancel();
    EngineShards::shutdown(&*shards).await;
}

/// **The first write to an in-memory stream opens its memory group** when
/// the feed has not got to it yet, rather than being refused or written
/// beside the group.
#[tokio::test]
async fn the_first_write_to_an_in_memory_stream_opens_its_group() {
    let root = tempfile::tempdir().expect("tempdir");
    let broker = broker(root.path()).await;
    // No feed runs: only the write can open the group.
    let (shards, engine) = members(&broker, Arc::new(fleet_of_one()));
    shards.memory.follow_lease(Arc::new(AlwaysHeld));
    let scratch = key("scratch", 0);
    assert!(!shards.memory().serves(&scratch));

    assert!(
        write_scratch(&broker, &engine, &[b"first"]).await,
        "the first write bypassed the memory group"
    );
    assert!(shards.memory().serves(&scratch));
    EngineShards::shutdown(&*shards).await;
}

/// **A broker without a disk runs its in-memory streams as memory groups**
/// on the memory-only runtime.
#[tokio::test]
async fn a_broker_without_a_disk_runs_only_memory_groups() {
    let broker = Arc::new(Broker::new(felix_storage::EphemeralCache::new().into()));
    broker.register_tenant("t1").await.expect("tenant");
    broker.register_namespace("t1", "ns").await.expect("ns");
    broker
        .register_stream("t1", "ns", "scratch", Default::default())
        .await
        .expect("scratch");
    let runtime =
        GroupRuntime::start(LOCAL_MEMBER, Default::default(), Arc::new(NoPeers)).expect("runtime");
    let shards = RaftShards::new(
        Arc::clone(&broker),
        runtime,
        LOCAL_MEMBER.to_string(),
        Arc::new(fleet_of_one()),
    );
    let engine = Arc::new(StreamEngine::default());
    engine.set_raft(Arc::clone(&shards));
    let stop = CancellationToken::new();
    tokio::spawn(run(
        Arc::clone(&shards),
        Arc::clone(&broker),
        Disk::None,
        stop.clone(),
    ));
    let scratch = key("scratch", 0);
    until("the feed serves the in-memory shard", || {
        shards.memory().serves(&scratch)
    })
    .await;
    assert!(
        write_scratch(&broker, &engine, &[b"one"]).await,
        "the write bypassed the memory group"
    );
    stop.cancel();
    EngineShards::shutdown(&*shards).await;
}

/// A standalone broker without a disk, with `scratch` registered in memory
/// at `incarnation`, set up as [`run`] sets it up but with no feed running:
/// the test runs each pass with [`RaftShards::feed_memory_alone`].
async fn alone_in_memory(incarnation: u64) -> (Arc<Broker>, Arc<RaftShards>, Arc<StreamEngine>) {
    let broker = Arc::new(Broker::new(felix_storage::EphemeralCache::new().into()));
    broker.register_tenant("t1").await.expect("tenant");
    broker.register_namespace("t1", "ns").await.expect("ns");
    register_scratch(&broker, incarnation).await;
    let runtime =
        GroupRuntime::start(LOCAL_MEMBER, Default::default(), Arc::new(NoPeers)).expect("runtime");
    let shards = RaftShards::new(
        Arc::clone(&broker),
        runtime,
        LOCAL_MEMBER.to_string(),
        Arc::new(fleet_of_one()),
    );
    shards.alone.store(true, Ordering::Release);
    shards.memory.follow_lease(Arc::new(AlwaysHeld));
    let engine = Arc::new(StreamEngine::default());
    engine.set_raft(Arc::clone(&shards));
    (broker, shards, engine)
}

async fn register_scratch(broker: &Broker, incarnation: u64) {
    broker
        .register_stream(
            "t1",
            "ns",
            "scratch",
            felix_broker::StreamMetadata {
                durable: false,
                incarnation,
                ..Default::default()
            },
        )
        .await
        .expect("scratch");
}

/// Publish `payloads` to `scratch` as an in-process client does, and wait
/// for the acknowledgement.
async fn publish_scratch(broker: &Broker, engine: &StreamEngine, payloads: &[&'static [u8]]) {
    use crate::serving::direct_publish::{Resolution, publish_direct, resolve_publish};
    let Ok(Resolution::Local(target)) = resolve_publish(
        broker,
        None,
        None,
        Some(engine),
        "t1",
        "ns",
        "scratch",
        None,
        None,
    )
    .await
    else {
        panic!("scratch is served here");
    };
    assert!(target.shard.is_some(), "written beside the memory group");
    let payloads: Vec<_> = payloads
        .iter()
        .map(|p| bytes::Bytes::from_static(p))
        .collect();
    publish_direct(
        broker,
        None,
        engine,
        target,
        &payloads,
        None,
        Duration::from_secs(1),
    )
    .await
    .expect("acknowledged");
}

/// What `scratch`'s ring holds: each record's offset and payload.
async fn scratch_ring(broker: &Broker) -> Vec<(u64, bytes::Bytes)> {
    broker
        .subscribe_from(
            "t1",
            "ns",
            "scratch",
            0,
            felix_broker::StartPosition::Earliest,
        )
        .await
        .expect("subscribed")
        .backlog
        .into_iter()
        .map(|record| (record.offset, record.payload))
        .collect()
}

/// **A stream deleted and created again between two feed passes keeps
/// every record acknowledged to the new incarnation**, at offsets that only
/// grow. The delete closes the old incarnation's group at once, so the next
/// pass has nothing of the old one left to close, and a write to the new
/// one opens its own group.
#[tokio::test]
async fn a_recreated_stream_keeps_what_it_acknowledged_before_the_next_pass() {
    let (broker, shards, engine) = alone_in_memory(1).await;
    assert!(shards.feed_memory_alone().await);
    let scratch = key("scratch", 0);
    publish_scratch(&broker, &engine, &[b"old"]).await;

    // Deleted and created again inside one pass.
    assert!(
        broker
            .delete_stream_through("t1", "ns", "scratch", 1)
            .await
            .expect("deleted")
    );
    register_scratch(&broker, 2).await;
    publish_scratch(&broker, &engine, &[b"a", b"b"]).await;
    let mut live = broker
        .subscribe_from(
            "t1",
            "ns",
            "scratch",
            0,
            felix_broker::StartPosition::Latest,
        )
        .await
        .expect("subscribed")
        .subscription;

    assert!(shards.feed_memory_alone().await);
    assert_eq!(
        engine.standalone_dispatch(&scratch),
        Some(Dispatch::Local {
            generation: alone_memory_generation(2)
        })
    );
    publish_scratch(&broker, &engine, &[b"c"]).await;
    let delivered = tokio::time::timeout(Duration::from_secs(5), live.recv())
        .await
        .expect("delivered");
    assert_eq!(
        delivered.as_deref(),
        Some(&b"c"[..]),
        "the subscriber was ended"
    );
    let b = |payload: &'static [u8]| bytes::Bytes::from_static(payload);
    assert_eq!(
        scratch_ring(&broker).await,
        vec![(0, b(b"a")), (1, b(b"b")), (2, b(b"c"))],
        "a record acknowledged to the new incarnation was lost, or its offset used again"
    );
    EngineShards::shutdown(&*shards).await;
}

/// A cache operation on key `k` of `sessions`, routed and applied as a
/// client's is.
async fn sessions(
    engine: &StreamEngine,
    request: crate::serving::forward::CacheRequest,
) -> anyhow::Result<Option<bytes::Bytes>> {
    let answer = crate::serving::cache_routing::apply_cache_request(
        (engine, Duration::from_secs(10)),
        None,
        None,
        &crate::serving::forward::ForwardCredential::from(""),
        "t1",
        "ns",
        "sessions",
        "k",
        request,
        None,
    )
    .await?;
    Ok(answer.value)
}

/// **A durable cache deleted and created again between two feed passes never
/// answers from the deleted cache.** The delete closes the old member at
/// once, so a put before the next pass is refused and can be sent again. The
/// old group would have acknowledged it, and lost it at the next pass.
#[tokio::test]
async fn a_recreated_durable_cache_keeps_what_it_acknowledged_before_the_next_pass() {
    use crate::serving::cache_routing::put_request;
    use crate::serving::forward::CacheRequest;

    let root = tempfile::tempdir().expect("tempdir");
    let broker = cache_broker(root.path(), "sessions").await;
    // Fed by hand, so the delete and the create fall between two passes.
    let (shards, engine) = members(&broker, Arc::new(fleet_of_one()));
    begin(&shards);
    let cache = ShardKey {
        kind: ShardKind::Cache,
        ..key("sessions", 0)
    };
    let feed_until_led = async || {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            let mut placed = shards.standalone_assignments().await;
            shards.take(&mut placed).await;
            shards.answered(Some(tokio::time::Instant::now()), None);
            if shards.leading(&cache).is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out: the cache to be led"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let put = |value: &'static [u8]| put_request(bytes::Bytes::from_static(value), None);
    feed_until_led().await;
    sessions(&engine, put(b"old")).await.expect("put");
    let log = shards.log_of(&cache).await.expect("open member");

    assert!(
        broker
            .remove_cache_from_catalog("t1", "ns", "sessions", Some(INCARNATION))
            .await
            .expect("deleted")
    );
    let closed_with_the_delete = log.is_closed();
    broker
        .register_cache(
            "t1",
            "ns",
            "sessions",
            felix_broker::CacheMetadata {
                incarnation: INCARNATION + 1,
                replication_factor: Some(1),
                ..Default::default()
            },
        )
        .await
        .expect("created again");

    let read = sessions(&engine, CacheRequest::Get).await;
    let written = sessions(&engine, put(b"new")).await;
    feed_until_led().await;
    let kept = sessions(&engine, CacheRequest::Get).await.expect("read");

    let expected = written.is_ok().then(|| bytes::Bytes::from_static(b"new"));
    assert_eq!(kept, expected, "an acknowledged put was lost");
    if let Err(err) = &written {
        let refusal = crate::serving::quic::client_error::ClientError::from_anyhow(err);
        assert_eq!(refusal.retry(), felix_wire::RetryClass::Retry, "{err}");
    }
    assert!(
        !matches!(&read, Ok(Some(value)) if value == "old"),
        "read the deleted cache's value"
    );
    assert!(
        closed_with_the_delete,
        "the member's log outlived its directory"
    );
    sessions(&engine, put(b"again")).await.expect("served");
    EngineShards::shutdown(&*shards).await;
}

/// **A write routed to a deleted incarnation's group is refused by the
/// next one's**, rather than landing in the new stream.
#[tokio::test]
async fn a_write_routed_before_a_recreate_is_refused_after_it() {
    let (broker, shards, engine) = alone_in_memory(1).await;
    assert!(shards.feed_memory_alone().await);
    let scratch = key("scratch", 0);
    let Some(Dispatch::Local { generation: stale }) = engine.standalone_dispatch(&scratch) else {
        panic!("scratch is served here");
    };
    broker
        .delete_stream_through("t1", "ns", "scratch", 1)
        .await
        .expect("deleted");
    register_scratch(&broker, 2).await;
    publish_scratch(&broker, &engine, &[b"new"]).await;

    let written = engine
        .write_in_memory(
            Some(&scratch),
            stale,
            None,
            &[bytes::Bytes::from_static(b"stale")],
            None,
        )
        .await;
    assert!(written.is_err(), "a stale route was written");
    EngineShards::shutdown(&*shards).await;
}

/// **Every front-end's standalone write opens the memory group of a new
/// in-memory stream**: the shared write dispatch answers at the group's
/// generation instead of the groupless default.
#[tokio::test]
async fn a_standalone_write_dispatch_opens_the_group() {
    let (_broker, shards, engine) = alone_in_memory(3).await;
    let scratch = key("scratch", 0);
    assert!(!shards.memory().serves(&scratch));
    assert_eq!(
        crate::shards::routing::dispatch_write(None, &engine, &scratch).await,
        Dispatch::Local {
            generation: alone_memory_generation(3)
        }
    );
    assert!(shards.memory().serves(&scratch));
    EngineShards::shutdown(&*shards).await;
}

/// **A conditional write, commit or trim to an in-memory stream is refused
/// before it is dispatched**, so it never reaches the stream's memory group:
/// on a standalone broker the write dispatch alone would open the group. A
/// state read is not here: its dispatch opens nothing, so it was refused the
/// same way before.
#[tokio::test]
async fn an_offset_bearing_request_to_an_in_memory_stream_never_reaches_its_group() {
    let (broker, shards, engine) = alone_in_memory(3).await;
    let ctx = crate::serving::quic::handlers::publish::build_publish_context(
        Arc::clone(&broker),
        &crate::config::BrokerConfig::default(),
        crate::serving::quic::ClusterContext {
            engine: Arc::clone(&engine),
            ..Default::default()
        },
    );
    let scratch = key("scratch", 0);

    let published = crate::serving::commit_ops::publish_at(
        &broker,
        &ctx,
        "t1",
        "ns",
        "scratch",
        None,
        Some(0),
        vec![bytes::Bytes::from_static(b"tick")],
        0,
        None,
    )
    .await;
    let committed = crate::serving::commit_ops::commit(
        &broker,
        &ctx,
        "t1",
        "ns",
        "scratch",
        b"entity",
        Some(0),
        bytes::Bytes::from_static(b"event"),
        Vec::new(),
        Some(0),
        None,
    )
    .await;
    let trimmed = crate::serving::commit_ops::trim_at(
        &broker,
        &ctx,
        "t1",
        "ns",
        "scratch",
        0,
        1,
        0,
        bytes::Bytes::new(),
    )
    .await;
    for (what, refused) in [
        ("conditional publish", format!("{published:?}")),
        ("commit", format!("{committed:?}")),
        ("trim", format!("{:?}", trimmed.map(|_| ()))),
    ] {
        assert!(
            refused.contains("InvalidRequest") && refused.contains("Fatal"),
            "the {what} was not refused as needing a durable stream: {refused}",
        );
    }
    assert!(
        !shards.memory().serves(&scratch),
        "a refused write opened the memory group"
    );
    EngineShards::shutdown(&*shards).await;
}

/// A broker without a disk cannot register a durable stream, but a durable
/// shard that reached its feed anyway is dropped rather than left waiting
/// for a data root, and logged once.
#[test]
fn a_feed_without_a_disk_drops_durable_shards() {
    let orders = key("orders", 0);
    let mut assignments = HashMap::default();
    assignments.insert(orders.clone(), alone(orders.clone(), 1, None));
    let mut refused = BTreeSet::new();
    refuse_without_disk(&mut assignments, &mut refused);
    assert!(assignments.is_empty());
    assert_eq!(refused, BTreeSet::from([orders]));
}

/// A standalone broker is its whole fleet, so no Raft feature waits for a
/// fleet to finalize it.
#[test]
fn a_fleet_of_one_has_every_raft_feature() {
    let gate = fleet_of_one();
    for feature in fleet::IMPLEMENTED {
        let raft = feature.name().starts_with("raft_");
        assert_eq!(gate.supports(*feature), raft, "{feature}");
    }
    assert!(gate.supports(fleet::RAFT_CONDITIONAL_BATCHES));
}

pub(in crate::shards::raft) mod reform;
mod serving;

/// Packing cache writes needs `raft_batch_entries` as well: a control plane
/// that predates the cache feature lets it be finalized alone.
#[test]
fn cache_writes_pack_only_with_both_features_finalized() {
    let with = |names: &[&str]| {
        let gate = FleetGate::new(fleet::IMPLEMENTED.iter().map(|f| f.name()));
        gate.restart(names.iter().copied());
        super::super::packs_cache_writes(&gate)
    };
    assert!(!with(&[]));
    assert!(!with(&["raft_batch_entries"]));
    assert!(!with(&["raft_cache_batch_entries"]));
    assert!(with(&["raft_batch_entries", "raft_cache_batch_entries"]));
}

/// **`Quorum` is acknowledged by a standalone broker**: the one copy is the majority, for a
/// durable stream and for one kept in memory.
#[tokio::test]
async fn a_standalone_quorum_stream_is_acknowledged() {
    for fsync in [FsyncMode::None, FsyncMode::OnCommit] {
        let root = tempfile::tempdir().expect("tempdir");
        let broker = broker_at(root.path(), 1, INCARNATION, ConsistencyLevel::Quorum, fsync).await;
        broker
            .register_stream(
                "t1",
                "ns",
                "scratch",
                felix_broker::StreamMetadata {
                    durable: false,
                    consistency: ConsistencyLevel::Quorum,
                    ..Default::default()
                },
            )
            .await
            .expect("scratch");
        let (shards, engine, stop) = standalone(&broker);
        led(&shards).await;
        publish(&broker, &engine, &[b"durable"]).await;
        let scratch = key("scratch", 0);
        until("the feed serves the in-memory shard", || {
            shards.memory().serves(&scratch)
        })
        .await;
        publish_scratch(&broker, &engine, &[b"in-memory"]).await;
        stop.cancel();
        EngineShards::shutdown(&*shards).await;
    }
}

/// **A local in-memory publish refuses an older memory group incarnation (#4021).**
/// When the broker's catalog already holds the recreated stream (incarnation 2)
/// while the memory group is still serving incarnation 1, a local publish
/// (direct or via `write_in_memory`) is refused as retryable and writes nothing
/// to the old group or to the new stream's subscribers.
#[tokio::test]
async fn a_local_in_memory_publish_refuses_an_older_memory_group_incarnation() {
    use crate::serving::quic::handlers::publish::direct::{
        DirectPublishError, LocalTarget, publish_direct,
    };

    let (broker, shards, engine) = alone_in_memory(1).await;
    assert!(shards.feed_memory_alone().await);
    let scratch = key("scratch", 0);
    let Some(Dispatch::Local { generation }) = engine.standalone_dispatch(&scratch) else {
        panic!("scratch is served at incarnation 1");
    };
    assert_eq!(engine.memory_incarnation(&scratch), Some(1));

    // Simulate catalog already holding incarnation 2 while the memory group
    // remains open at incarnation 1 (e.g., before the routing feed closes 1).
    let broker_v2 = Arc::new(Broker::new(felix_storage::EphemeralCache::new().into()));
    broker_v2.register_tenant("t1").await.expect("tenant");
    broker_v2.register_namespace("t1", "ns").await.expect("ns");
    register_scratch(&broker_v2, 2).await;
    assert_eq!(
        engine.memory_incarnation(&scratch),
        Some(1),
        "memory group is still at incarnation 1"
    );

    let handle = broker_v2
        .resolve_stream_handle("t1", "ns", "scratch", 0)
        .await
        .expect("new handle at incarnation 2");
    assert_eq!(handle.incarnation(), 2);

    let mut sub = broker_v2
        .subscribe_from(
            "t1",
            "ns",
            "scratch",
            0,
            felix_broker::StartPosition::Latest,
        )
        .await
        .expect("subscribe new stream")
        .subscription;

    let refused = publish_direct(
        &broker_v2,
        None,
        &engine,
        LocalTarget {
            handle,
            shard: Some(scratch.clone()),
            generation,
        },
        &[bytes::Bytes::from_static(b"must-not-land")],
        None,
        Duration::from_secs(5),
    )
    .await;
    match refused {
        Err(DirectPublishError::NotWritten(err)) => {
            let ce = crate::serving::quic::client_error::ClientError::from_anyhow(&err);
            assert_eq!(ce.retry(), felix_wire::RetryClass::Retry, "{err}");
        }
        other => panic!("expected retryable NotWritten refusal, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(100), sub.recv())
            .await
            .is_err(),
        "a refused publish was delivered to the new stream's subscriber"
    );
    assert!(
        scratch_ring(&broker_v2).await.is_empty(),
        "a refused publish landed in the new stream's ring"
    );
    assert!(
        scratch_ring(&broker).await.is_empty(),
        "a refused publish landed in the old stream's ring"
    );
    EngineShards::shutdown(&*shards).await;
}

/// **A local cache operation refuses an older open group incarnation (#4021).**
/// When the catalog holds incarnation 2 while the open durable cache group is
/// still at incarnation 1, `apply_cache_local_at` refuses as retryable and
/// writes nothing to the old group.
#[tokio::test]
async fn a_local_cache_op_refuses_an_older_group_incarnation() {
    use crate::serving::cache_routing::{apply_cache_local_at, put_request};

    let root = tempfile::tempdir().expect("tempdir");
    let broker = cache_broker(root.path(), "sessions").await;
    let (shards, engine) = members(&broker, Arc::new(fleet_of_one()));
    begin(&shards);
    let cache = ShardKey {
        kind: ShardKind::Cache,
        ..key("sessions", 0)
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let term = loop {
        let mut placed = shards.standalone_assignments().await;
        shards.take(&mut placed).await;
        shards.answered(Some(tokio::time::Instant::now()), None);
        if let Some(term) = shards.leading(&cache) {
            break term;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let err = apply_cache_local_at(
        (&engine, Duration::from_secs(5)),
        "t1",
        "ns",
        "sessions",
        "k",
        put_request(bytes::Bytes::from_static(b"stale-inc"), None),
        None,
        0,
        term,
        Some(INCARNATION + 1),
    )
    .await
    .expect_err("mismatched incarnation must be refused");
    let ce = crate::serving::quic::client_error::ClientError::from_anyhow(&err);
    assert_eq!(ce.retry(), felix_wire::RetryClass::Retry, "{err}");

    let old = apply_cache_local_at(
        (&engine, Duration::from_secs(5)),
        "t1",
        "ns",
        "sessions",
        "k",
        crate::serving::forward::CacheRequest::Get,
        None,
        0,
        term,
        Some(INCARNATION),
    )
    .await
    .expect("read old incarnation");
    assert_eq!(
        old.value, None,
        "refused put must not have written old group"
    );
    EngineShards::shutdown(&*shards).await;
}
