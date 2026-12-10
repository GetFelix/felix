use felix_storage::log::Index;
use std::time::Duration;

use felix_replication::raft::{MemoryRefusal, Record};

use crate::shards::lifecycle::fence::{self, Fenced};
use crate::shards::routing::{Dispatch, EngineShards, Reason};
use crate::test_support::memory_groups::{LOCAL, engine_served, ticks, ticks_on};

fn record() -> Vec<Record> {
    vec![Record {
        timestamp_micros: 0,
        payload: bytes::Bytes::from_static(b"tick"),
        headers: None,
    }]
}

/// **An in-memory shard runs as a Raft member of this engine**: the engine
/// answers its dispatch at the assigned generation, and a write to it enters
/// no fence.
#[tokio::test]
async fn an_in_memory_shard_runs_as_a_raft_member() {
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    assert_eq!(served.runtime.memory_generation(&ticks()), Some(5));
    assert_eq!(
        served.ingress.engine_dispatch(&ticks()),
        Some(Dispatch::Local { generation: 5 }),
    );
    assert_eq!(served.ingress.engine_memory_reads(&ticks()), Some(Ok(5)));
    // The group is the gate.
    assert_eq!(fence::enter(Some(&served.ingress), Some(&ticks())), Ok(()));
}

/// **A release stops the group admitting at once, waits for a write still
/// fanning out, and is reported only after**, so the control plane never
/// names the successor while this group can answer a write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_memory_group_stops_admitting_before_it_reports() {
    let served = engine_served().await;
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
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    served.lease.surrender();
    assert_eq!(
        served.ingress.engine_memory_reads(&ticks()),
        Some(Err(MemoryRefusal::LeaseLapsed)),
    );
    assert_eq!(
        fence::enter(Some(&served.ingress), Some(&ticks())),
        Err(Fenced::LeaseLapsed),
    );
    assert!(
        crate::serving::quic::handlers::redirect::stopped_serving(Some(&served.ingress), &ticks())
            .is_some(),
        "a reader of a lapsed memory group was kept",
    );
}

/// **A shard served here with no group open is not ready: a new reader and a
/// write are refused as not serving, and routing says not ready.** The group
/// is what admits, so nothing is answered while it is missing or stopped.
#[tokio::test]
async fn a_served_shard_with_no_group_is_not_ready() {
    let served = engine_served().await;
    served
        .shards
        .memory()
        .serve_without_group_for_test(&ticks(), 5);
    assert_eq!(served.runtime.memory_generation(&ticks()), None);
    assert_eq!(
        served.ingress.engine_memory_reads(&ticks()),
        Some(Err(MemoryRefusal::NoGroup)),
    );
    assert_eq!(
        served.ingress.engine_dispatch(&ticks()),
        Some(Dispatch::Unavailable(Reason::NotReady)),
    );
    assert_eq!(
        fence::enter(Some(&served.ingress), Some(&ticks())),
        Err(Fenced::NotServing),
    );
    assert!(
        crate::serving::quic::handlers::redirect::stopped_serving(Some(&served.ingress), &ticks())
            .is_some(),
        "a reader of a shard with no group was kept",
    );
}

/// The stand-in engine refuses as a memory group that is not ready does, for
/// the tests that cannot run a group.
#[tokio::test]
async fn the_stand_in_refuses_as_a_group_that_is_not_ready_does() {
    use crate::test_support::leader::{self, Leader};

    let leader = Leader::start().await;
    let key = leader::stream_key(leader::EPHEMERAL);
    assert_eq!(fence::enter(Some(&leader.ingress), Some(&key)), Ok(()));
    for refusal in [MemoryRefusal::NoGroup, MemoryRefusal::Stopped] {
        leader.refuse_memory(refusal);
        assert_eq!(leader.ingress.engine_memory_reads(&key), Some(Err(refusal)));
        assert_eq!(
            fence::enter(Some(&leader.ingress), Some(&key)),
            Err(Fenced::NotServing),
            "{refusal:?}"
        );
    }
    // A durable stream is no memory group's: the stand-in does not answer.
    let durable = leader::stream_key(leader::DURABLE);
    assert_eq!(leader.ingress.engine_memory_reads(&durable), None);
}

/// **The next generation on the same owner keeps the group; a move closes
/// it**, and a reader learns where the shard went.
#[tokio::test]
async fn the_same_owner_carries_on_and_a_move_closes_the_group() {
    let served = engine_served().await;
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
    assert_eq!(
        carried.index,
        Index::new(first.index.get() + 1),
        "the group did not carry on"
    );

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
    let served = engine_served().await;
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

/// The routing feed over `served`'s engine, as a Raft broker runs it, with
/// `ticks` assigned here at generation 5. The ownership is the feed's, to
/// assign it again.
fn spawn_feed_over(
    served: &crate::test_support::memory_groups::EngineServed,
    shutdown: &tokio_util::sync::CancellationToken,
) -> Ownership {
    use std::sync::Arc;
    let ownership: Ownership = Arc::new(tokio::sync::RwLock::new({
        let mut ownership = crate::shards::watch::ShardOwnership::default();
        ownership.reset(vec![ticks_on(LOCAL, 5)]);
        ownership
    }));
    let _feed = crate::shards::routing::spawn_feed(
        crate::shards::routing::FeedState {
            client_endpoints: None,
            ownership: Arc::clone(&ownership),
            ingress: Arc::clone(&served.ingress),
            assignments_changed: Arc::default(),
            routes_changed: Arc::default(),
            joint_fence: None,
            nodes: felix_common::random::HashMap::default(),
            engine_shards: Some(Arc::clone(&served.shards) as Arc<dyn EngineShards>),
        },
        None::<
            crate::shards::routing::CatalogSource<
                felix_replication::controlplane_link::HttpControlPlaneLink,
            >,
        >,
        Duration::from_millis(20),
        shutdown.clone(),
    );
    ownership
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

/// **The routing feed serves an in-memory shard on the engine whatever the
/// fleet has finalized**, before the registration's answer and on a fleet
/// that never finalized `raft_memory_shards` alike: there is no other path
/// to serve it on. Opened at the assigned generation, and nothing is
/// reported for the control plane to place again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_feed_serves_in_memory_shards_on_the_engine_whatever_the_fleet_finalized() {
    let served = engine_served().await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    let ownership = spawn_feed_over(&served, &shutdown);
    assert!(
        until(|| served.ingress.engine_memory_reads(&ticks()) == Some(Ok(5))).await,
        "the engine never served it before the registration answered: {:?}",
        served.ingress.engine_memory_reads(&ticks()),
    );

    // Registered on a fleet that has not finalized it.
    served.fleet.restart(std::iter::empty::<&str>());
    ownership.write().await.reset(vec![ticks_on(LOCAL, 6)]);
    assert!(
        until(|| served.ingress.engine_memory_reads(&ticks()) == Some(Ok(6))).await,
        "the engine stopped serving it on a fleet without the feature: {:?}",
        served.ingress.engine_memory_reads(&ticks()),
    );
    assert!(served.ingress.released_memory_shards().is_empty());
    shutdown.cancel();
}

/// **A lapse ends the readers of a shard the engine serves in memory,
/// naming no owner and the generation it served.**
#[tokio::test]
async fn a_lapse_ends_the_readers_of_an_engine_served_shard() {
    use std::sync::Arc;
    let served = engine_served().await;
    served.feed(&[ticks_on(LOCAL, 5)]).await;
    let (mut receiver, _guard) = served
        .broker
        .subscribe("t1", "ns", "ticks", 0)
        .await
        .expect("subscribe")
        .into_parts();
    let shutdown = tokio_util::sync::CancellationToken::new();
    tokio::spawn(
        crate::shards::lifecycle::ShardReaders::new(Arc::clone(&served.broker)).watch_leadership(
            served.ingress.lease().cloned(),
            Some(Arc::clone(&served.shards) as Arc<dyn EngineShards>),
            shutdown.clone(),
        ),
    );
    tokio::task::yield_now().await;

    served.lease.surrender();
    let next = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
        .await
        .expect("the subscriber ended in time");
    assert!(next.is_none(), "the reader outlived the lease");
    let moved = receiver.moved().expect("told the shard left");
    assert_eq!(moved.to.node_id, None);
    assert_eq!(moved.to.generation, 5);
    shutdown.cancel();
}

/// **Only a shard of a stream registered in memory at the assignment's
/// incarnation is served.** A stream recreated durable, or not registered at
/// that incarnation yet, opens no memory group.
#[tokio::test]
async fn serves_only_a_registered_in_memory_incarnation() {
    let served = engine_served().await;
    let at = |incarnation| crate::shards::watch::ShardAssignment {
        incarnation,
        ..ticks_on(LOCAL, 5)
    };
    // The catalog still has incarnation 0.
    served.feed(&[at(3)]).await;
    assert_eq!(served.runtime.memory_generation(&ticks()), None);

    served
        .broker
        .register_stream(
            "t1",
            "ns",
            "ticks",
            felix_broker::StreamMetadata {
                durable: true,
                shards: 1,
                incarnation: 3,
                ..Default::default()
            },
        )
        .await
        .expect("recreated durable");
    served.feed(&[at(3)]).await;
    assert_eq!(
        served.runtime.memory_generation(&ticks()),
        None,
        "served a durable stream's shard in memory",
    );
}

mod release;
