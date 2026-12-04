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
