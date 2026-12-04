use std::time::Duration;

use felix_replication::raft::{MemoryRefusal, Record};

use crate::shards::lifecycle::fence::{self, Fenced};
use crate::shards::routing::{Dispatch, EngineShards};
use crate::test_support::memory_groups::{LOCAL, engine_served, ticks, ticks_on};

fn record() -> Vec<Record> {
    vec![Record {
        timestamp_micros: 0,
        payload: bytes::Bytes::from_static(b"tick"),
        headers: None,
    }]
}

/// **Once the fleet has finalized `raft_memory_shards`, an in-memory shard
/// runs as a Raft member of this engine**: the engine answers its dispatch
/// at the assigned generation, and a write to it enters no fence.
#[tokio::test]
async fn an_in_memory_shard_runs_as_a_raft_member() {
    let served = engine_served(true).await;
    assert!(served.feed(&[ticks_on(LOCAL, 5)]).await);
    assert_eq!(served.runtime.memory_generation(&ticks()), Some(5));
    assert_eq!(
        served.ingress.engine_dispatch(&ticks()),
        Some(Dispatch::Local { generation: 5 }),
    );
    assert_eq!(served.ingress.engine_memory_reads(&ticks()), Some(Ok(5)));
    // No fence entry: the group is the gate.
    let entered = fence::enter(Some(&served.ingress), Some(&ticks()), 5);
    assert!(
        matches!(entered, Ok(None)),
        "a write to an engine-served shard was sent through the fence: {entered:?}",
    );
}

/// **Until the fleet finalizes it, the engine serves no in-memory shard**,
/// so a broker that predates the switch never serves beside one that made
/// it.
#[tokio::test]
async fn a_fleet_that_has_not_finalized_keeps_in_memory_shards_off_the_engine() {
    let served = engine_served(false).await;
    assert!(!served.feed(&[ticks_on(LOCAL, 5)]).await);
    assert_eq!(served.runtime.memory_generation(&ticks()), None);
    assert_eq!(served.ingress.engine_dispatch(&ticks()), None);
    assert_eq!(served.ingress.engine_memory_reads(&ticks()), None);
}

/// **A release stops the group admitting at once, waits for a write still
/// fanning out, and is reported only after**, so the control plane never
/// names the successor while this group can answer a write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_memory_group_stops_admitting_before_it_reports() {
    let served = engine_served(true).await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let in_flight = served
        .engine
        .write_in_memory(
            Some(&ticks()),
            5,
            &[bytes::Bytes::from_static(b"tick")],
            None,
        )
        .await
        .expect("written");
    assert!(in_flight.on_engine());

    let mut release = ticks_on(LOCAL, 6);
    release.state = "draining".to_string();
    release.successor = Some("broker-b".to_string());
    release.replicas = vec!["broker-b".to_string()];
    let fed: felix_common::random::HashMap<_, _> = [(ticks(), release)].into_iter().collect();
    let closing = tokio::spawn({
        let shards = std::sync::Arc::clone(&served.shards);
        async move { shards.serve_memory(&fed).await }
    });
    tokio::time::sleep(Duration::from_millis(50)).await;
    let answered = in_flight.answer_lease(Some(&served.ingress));
    assert!(
        answered.is_err(),
        "a write was answerable once its shard's release began",
    );
    assert!(
        served.shards.released_memory().is_empty() && !closing.is_finished(),
        "a release was reported while a write was still fanning out",
    );
    drop(in_flight);
    closing.await.expect("joined");
    assert_eq!(served.shards.released_memory(), vec![(ticks(), 6)]);
    assert_eq!(served.ingress.released_memory_shards(), vec![(ticks(), 6)]);
    assert_eq!(served.ingress.engine_dispatch(&ticks()), None);
    assert!(
        served
            .runtime
            .write_memory_in_order(&ticks(), 0, record())
            .await
            .is_err(),
        "a released shard's group still took a write",
    );
}

/// **A lapsed lease refuses a write and a new reader with the lease's
/// reason**, the answers the fence gave, so a client sees no difference.
#[tokio::test]
async fn a_lapsed_lease_refuses_writes_and_new_readers_with_its_reason() {
    let served = engine_served(true).await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    served.lease.surrender();
    assert_eq!(
        served.ingress.engine_memory_reads(&ticks()),
        Some(Err(MemoryRefusal::LeaseLapsed)),
    );
    assert_eq!(
        fence::enter(Some(&served.ingress), Some(&ticks()), 5).map(|_| ()),
        Err(Fenced::LeaseLapsed),
    );
    assert!(
        crate::serving::quic::handlers::redirect::stopped_serving(Some(&served.ingress), &ticks())
            .is_some(),
        "a reader of a lapsed memory group was kept",
    );
}

/// **The next generation on the same owner keeps the group; a move closes
/// it**, and a reader learns where the shard went.
#[tokio::test]
async fn the_same_owner_carries_on_and_a_move_closes_the_group() {
    let served = engine_served(true).await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let first = served
        .runtime
        .write_memory_in_order(&ticks(), 5, record())
        .await
        .expect("served")
        .point();
    served.feed(&[ticks_on(LOCAL, 6)]).await;
    let carried = served
        .runtime
        .write_memory_in_order(&ticks(), 6, record())
        .await
        .expect("served at the next generation")
        .point();
    assert_eq!(carried.index, first.index + 1, "the group did not carry on");

    served.feed(&[ticks_on("broker-b", 7)]).await;
    assert_eq!(served.runtime.memory_generation(&ticks()), None);
    assert_eq!(served.shards.memory_servable(), Vec::new());
}

/// **A write that reaches a shard the engine has just stopped serving is
/// refused, not written to the closing group outside its order.** Between
/// the shard leaving the served set and its group stopping, the group is
/// still open; a plain write there would be answered after the release was
/// reported.
#[tokio::test]
async fn a_write_between_unserving_and_the_close_is_refused() {
    let served = engine_served(true).await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    served.shards.memory().unserve_for_test(&ticks());
    assert_eq!(served.runtime.memory_generation(&ticks()), Some(5));
    let written = served
        .engine
        .write_in_memory(
            Some(&ticks()),
            5,
            &[bytes::Bytes::from_static(b"tick")],
            None,
        )
        .await;
    assert!(
        matches!(
            written,
            Err(felix_replication::engine::CommitError::NotAppended { .. })
        ),
        "a write went into a closing group outside its order: {:?}",
        written.map(|turn| turn.on_engine()),
    );
}

type Ownership = std::sync::Arc<tokio::sync::RwLock<crate::shards::watch::ShardOwnership>>;

/// The routing feed over `served`'s engine and a `shards::memory` on the
/// same runtime, as a Raft broker runs them, with `ticks` assigned here at
/// generation 5. The ownership is the feed's, to assign it again.
fn spawn_feed_over(
    served: &crate::test_support::memory_groups::EngineServed,
    shutdown: &tokio_util::sync::CancellationToken,
) -> (
    std::sync::Arc<crate::shards::memory::MemoryShards>,
    Ownership,
) {
    use std::sync::Arc;
    let lifecycle = crate::shards::lifecycle::ShardLifecycle::new(LOCAL);
    let memory = Arc::new(
        crate::shards::memory::MemoryShards::new(
            LOCAL,
            Arc::clone(&served.broker),
            Arc::clone(served.ingress.fence()),
            crate::shards::lifecycle::ShardReaders::new(Arc::clone(&served.broker)),
        )
        .with_groups(crate::shards::memory::MemoryGroups {
            runtime: served.runtime.clone(),
            lease: Arc::clone(&served.lease) as Arc<dyn felix_replication::raft::BrokerLease>,
        }),
    );
    served.ingress.set_memory(Arc::clone(&memory));
    let ownership: Ownership = Arc::new(tokio::sync::RwLock::new({
        let mut ownership = crate::shards::watch::ShardOwnership::default();
        ownership.reset(vec![ticks_on(LOCAL, 5)]);
        ownership
    }));
    let _feed = crate::shards::routing::spawn_feed(
        crate::shards::routing::FeedState {
            client_endpoints: None,
            ownership: Arc::clone(&ownership),
            lifecycle: Arc::new(tokio::sync::Mutex::new(lifecycle)),
            store: Arc::new(crate::shards::lifecycle::EphemeralShardStore::default()),
            ingress: Arc::clone(&served.ingress),
            assignments_changed: Arc::default(),
            routes_changed: Arc::default(),
            joint_fence: None,
            nodes: felix_common::random::HashMap::default(),
            engine_shards: Some(Arc::clone(&served.shards) as Arc<dyn EngineShards>),
            memory: Some(Arc::clone(&memory)),
        },
        None::<
            crate::shards::routing::CatalogSource<
                felix_replication::controlplane_link::HttpControlPlaneLink,
            >,
        >,
        Duration::from_millis(20),
        shutdown.clone(),
    );
    (memory, ownership)
}

/// Wait up to two seconds for `done`.
async fn until(mut done: impl FnMut() -> bool) -> bool {
    for _ in 0..100 {
        if done() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    done()
}

/// **The routing feed hands the in-memory shards to the engine when the
/// fleet finalizes `raft_memory_shards`, and back to `shards::memory` if it
/// is ever turned off again.** Each side closes what it held before the
/// other opens, so the shard is never served by both. The engine's group
/// starts empty, so it waits for a generation the old path never served,
/// and reports the shard until the control plane names one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_feed_hands_in_memory_shards_over_both_ways() {
    let served = engine_served(false).await;
    // Registered on a fleet that has not finalized it.
    served.fleet.restart(std::iter::empty::<&str>());
    let shutdown = tokio_util::sync::CancellationToken::new();
    let (memory, ownership) = spawn_feed_over(&served, &shutdown);
    let by_memory = || memory.servable().contains_key(&ticks());
    let by_engine = || served.ingress.engine_memory_reads(&ticks()).is_some();

    assert!(until(by_memory).await, "shards::memory never served it");
    assert!(!by_engine());

    let feature = felix_common::fleet::RAFT_MEMORY_SHARDS.name();
    served.fleet.restart([feature]);
    assert!(
        until(|| served.ingress.released_memory_shards() == vec![(ticks(), 5)]).await,
        "the handed-over shard was not reported for a new generation: {:?}",
        served.ingress.released_memory_shards(),
    );
    assert!(!by_memory(), "the old path kept the shard");
    assert_eq!(
        served.ingress.engine_memory_reads(&ticks()),
        None,
        "the engine opened an empty group at the generation the old path served",
    );

    ownership.write().await.reset(vec![ticks_on(LOCAL, 6)]);
    assert!(
        until(|| served.ingress.engine_memory_reads(&ticks()) == Some(Ok(6))).await,
        "the engine never took it over at the new generation: {:?}",
        served.ingress.engine_memory_reads(&ticks()),
    );
    assert!(!by_memory(), "both paths serve the shard");
    assert!(served.ingress.released_memory_shards().is_empty());

    served.fleet.restart(std::iter::empty::<&str>());
    assert!(
        until(|| by_memory() && !by_engine()).await,
        "turned off again, the engine kept its group: engine {:?}, memory {}",
        served.ingress.engine_memory_reads(&ticks()),
        by_memory(),
    );
    shutdown.cancel();
}

/// **A broker that has not heard its registration's answer serves an
/// in-memory shard on neither path.** A new cluster finalizes
/// `raft_memory_shards` at its first registration, and the assignment can
/// arrive before the answer does; served on the old path meanwhile, the
/// shard would switch a moment later and lose what it acknowledged. Once
/// the answer arrives the engine opens it, at the assigned generation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_clusters_first_serve_of_an_in_memory_shard_is_on_the_engine() {
    let served = engine_served(false).await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    let (memory, _ownership) = spawn_feed_over(&served, &shutdown);

    // Several passes at 20 ms each.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        memory.servable().is_empty(),
        "the old path served it before the registration answered",
    );
    assert_eq!(served.ingress.engine_memory_reads(&ticks()), None);

    let feature = felix_common::fleet::RAFT_MEMORY_SHARDS.name();
    served.fleet.restart([feature]);
    assert!(
        until(|| served.ingress.engine_memory_reads(&ticks()) == Some(Ok(5))).await,
        "the engine never served it: {:?}, reported {:?}",
        served.ingress.engine_memory_reads(&ticks()),
        served.ingress.released_memory_shards(),
    );
    assert!(served.ingress.released_memory_shards().is_empty());
    shutdown.cancel();
}

/// **While the feature turns off, a write to a shard the engine has just
/// unserved is still refused**: the old path's plain write is allowed only
/// once the pass has closed every group the engine served.
#[tokio::test]
async fn a_write_during_the_off_transition_close_is_refused() {
    let served = engine_served(true).await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    served.fleet.restart(std::iter::empty::<&str>());
    assert_eq!(
        served.shards.runs_memory(),
        Some(false),
        "the feature is off now"
    );
    // The off pass has unserved the shard and not yet stopped its group.
    served.shards.memory().unserve_for_test(&ticks());
    let written = served
        .engine
        .write_in_memory(
            Some(&ticks()),
            5,
            &[bytes::Bytes::from_static(b"tick")],
            None,
        )
        .await;
    assert!(
        matches!(
            written,
            Err(felix_replication::engine::CommitError::NotAppended { .. })
        ),
        "a write went into a closing group outside its order: {:?}",
        written.map(|turn| turn.on_engine()),
    );
    served.runtime.close(&ticks()).await;
    served
        .shards
        .serve_memory(&felix_common::random::HashMap::default())
        .await;
    assert!(
        !served.shards.memory().runs(),
        "the old path stayed refused after every group closed",
    );
}
