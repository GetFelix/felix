//! End-to-end against a real store: a three-node cluster with a three-shard
//! stream.
use super::*;
use crate::model::{Namespace, NodeCapacity as Cap, Tenant};
use crate::store::memory::InMemoryStore;
use crate::store::{ControlPlaneStore, StoreConfig};

pub(super) async fn cluster(node_ids: &[&str]) -> InMemoryStore {
    let store = InMemoryStore::new(StoreConfig {
        changes_limit: 1000,
        change_retention_max_rows: Some(1000),
    });
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "T".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "NS".to_string(),
        })
        .await
        .expect("namespace");
    store
        .create_stream(stream("orders", 3))
        .await
        .expect("stream");

    for (i, id) in node_ids.iter().enumerate() {
        let mut n = node(id, NodeLifecycle::Live, None);
        n.spec.advertise_addr = format!("10.0.0.4:{}", 7600 + i);
        n.spec.capacity = Cap::default();
        store.register_node(n).await.expect("node");
    }
    store
}

#[tokio::test]
async fn three_nodes_and_three_shards_each_get_one_owner() {
    let store = cluster(&["broker-a", "broker-b", "broker-c"]).await;

    let outcome = reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    assert_eq!(outcome.placed, 3);
    assert_eq!(outcome.unplaceable, 0);
    assert_eq!(outcome.failed, 0);

    let assignments = store.list_shard_assignments().await.expect("list");
    assert_eq!(assignments.len(), 3);
    assert!(assignments.iter().all(|a| a.state == ShardState::Assigning));
    // Each first generation is the seq of the change that wrote it.
    let mut generations: Vec<u64> = assignments.iter().map(|a| a.generation).collect();
    generations.sort_unstable();
    generations.dedup();
    assert_eq!(generations.len(), 3);
}

/// A pass over an already-placed cluster must write nothing, or a timer
/// would churn the rows and flood the changefeed.
#[tokio::test]
async fn a_second_pass_writes_nothing() {
    let store = cluster(&["broker-a", "broker-b", "broker-c"]).await;
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    let after_first = store
        .shard_assignment_snapshot()
        .await
        .expect("snap")
        .next_seq;

    for _ in 0..5 {
        let outcome = reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
        assert_eq!(outcome.placed, 0);
        assert_eq!(outcome.kept, 3);
    }

    assert_eq!(
        store
            .shard_assignment_snapshot()
            .await
            .expect("snap")
            .next_seq,
        after_first,
        "no change should have been published",
    );
}

/// Losing a broker re-places only its ephemeral shards, and the generation
/// moves so a stale report from the old leader can be rejected.
#[tokio::test]
async fn a_lost_node_has_its_ephemeral_shards_replaced() {
    let store = cluster(&["broker-a", "broker-b", "broker-c"]).await;
    store
        .patch_stream(
            &crate::model::StreamKey {
                tenant_id: "t1".to_string(),
                namespace: "ns".to_string(),
                stream: "orders".to_string(),
            },
            crate::model::StreamPatchRequest {
                retention: None,
                consistency: None,
                delivery: None,
                durable: Some(false),
                mount: None,
            },
        )
        .await
        .expect("make the stream ephemeral");
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;

    let before = store.list_shard_assignments().await.expect("list");
    let victim = before[0].leader.clone();
    let lost = before.iter().filter(|a| a.leader == victim).count();
    store
        .set_node_lifecycle(&victim, NodeLifecycle::Down)
        .await
        .expect("down");

    let outcome = reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    assert_eq!(outcome.placed, lost);
    assert_eq!(outcome.kept, 3 - lost);

    let after = store.list_shard_assignments().await.expect("list");
    assert!(
        after.iter().all(|a| a.leader != victim),
        "nothing may remain on a node that is down",
    );
    for moved in after
        .iter()
        .filter(|a| before.iter().any(|b| b.key == a.key && b.leader == victim))
    {
        assert_eq!(moved.generation, 1, "a re-placement moves the generation");
    }
}

/// After an outage the first broker back is the only eligible node. It must
/// not be handed every orphaned shard in one pass: the rest go over later
/// passes, by which time the other brokers are usually back to share them.
#[tokio::test]
async fn failovers_to_an_empty_node_are_spread_over_passes() {
    let store = cluster(&["broker-a"]).await;
    let shards = FAILOVERS_PER_PASS as u32 + 10;
    // Not durable, so a lost leader is replaced outright rather than waiting
    // for a replica that holds the log.
    store
        .create_stream(Stream {
            durable: false,
            ..stream("burst", shards)
        })
        .await
        .expect("stream");
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;

    store
        .set_node_lifecycle("broker-a", NodeLifecycle::Down)
        .await
        .expect("down");
    let mut back = node("broker-b", NodeLifecycle::Live, None);
    back.spec.advertise_addr = "10.0.0.5:7600".to_string();
    store.register_node(back).await.expect("node");

    let first = reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    assert_eq!(first.placed, FAILOVERS_PER_PASS, "{first:?}");
    assert!(first.deferred >= 10, "{first:?}");

    // Nothing is lost by deferring: the next passes place the rest.
    for _ in 0..3 {
        reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    }
    let burst: Vec<_> = store
        .list_shard_assignments()
        .await
        .expect("list")
        .into_iter()
        .filter(|a| a.key.stream == "burst")
        .collect();
    assert_eq!(burst.len(), shards as usize);
    assert!(burst.iter().all(|a| a.leader == "broker-b"));
}

/// A switched shard takes no placement, so a pass that tried to fail one over
/// would spend the failover budget on writes the store refuses, and a hybrid
/// shard behind it would wait.
#[tokio::test]
async fn switched_shards_do_not_spend_the_failover_budget() {
    const COPY: &str = "000102030405060708090a0b0c0d0e0f";
    let store = cluster(&["broker-a"]).await;
    // Named so the switched shards come first in the pass.
    store
        .create_stream(ephemeral_stream("a-switched", FAILOVERS_PER_PASS as u32))
        .await
        .expect("stream");
    store
        .create_stream(ephemeral_stream("z-hybrid", 1))
        .await
        .expect("stream");
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;

    for placed in store.list_shard_assignments().await.expect("list") {
        if placed.key.stream != "a-switched" {
            continue;
        }
        let active = store
            .put_shard_assignment(ShardAssignment {
                state: ShardState::Active,
                member_storage_ids: BTreeMap::from([("broker-a".to_string(), COPY.to_string())]),
                ..placed
            })
            .await
            .expect("activate");
        let order = match store
            .seal_shard(&active.key, active.generation)
            .await
            .expect("seal")
        {
            crate::store::AssignmentWrite::Written(order) => order,
            other => panic!("expected a seal, got {other:?}"),
        };
        let side = crate::model::SealedSideLog {
            start: 0,
            end: 0,
            digest: "cd".repeat(32),
        };
        let report = crate::model::SealReport {
            generation: order.generation,
            offset: 0,
            start: 0,
            digest: "ab".repeat(32),
            dead_letters: side.clone(),
            cursors: side,
            voters: BTreeMap::from([("broker-a".to_string(), COPY.to_string())]),
        };
        store
            .accept_seal_report(&order.key, report, "broker-a")
            .await
            .expect("report");
    }

    store
        .set_node_lifecycle("broker-a", NodeLifecycle::Down)
        .await
        .expect("down");
    let mut back = node("broker-b", NodeLifecycle::Live, None);
    back.spec.advertise_addr = "10.0.0.5:7600".to_string();
    store.register_node(back).await.expect("node");

    let pass = reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    assert_eq!(pass.deferred, 0, "{pass:?}");
    assert_eq!(pass.failed, 0, "{pass:?}");
    let assignments = store.list_shard_assignments().await.expect("list");
    let hybrid = assignments
        .iter()
        .find(|a| a.key.stream == "z-hybrid")
        .expect("hybrid shard");
    assert_eq!(hybrid.leader, "broker-b");
    assert!(
        assignments
            .iter()
            .filter(|a| a.key.stream == "a-switched")
            .all(|a| a.leader == "broker-a" && a.switched())
    );
}

#[tokio::test]
async fn an_empty_cluster_places_nothing_and_says_so() {
    let store = cluster(&[]).await;
    let outcome = reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    assert_eq!(outcome.placed, 0);
    assert_eq!(outcome.unplaceable, 3);
    assert!(
        store
            .list_shard_assignments()
            .await
            .expect("list")
            .is_empty()
    );
}

pub(super) fn shard_zero() -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    }
}

/// Two instances placing the same new shard: the second finds it placed.
#[tokio::test]
async fn a_placement_planned_against_no_assignment_does_not_overwrite_one() {
    let store = cluster(&["broker-a", "broker-b", "broker-c"]).await;
    let liveness = Default::default();
    let first = super::super::reconciler::plan_pass(&store, &liveness, MovePolicy::default())
        .await
        .expect("plan");
    let second = super::super::reconciler::plan_pass(&store, &liveness, MovePolicy::default())
        .await
        .expect("plan");

    assert_eq!(
        super::super::reconciler::apply_pass(&store, &first, &mut Default::default())
            .await
            .placed,
        3
    );
    let placed = store.list_shard_assignments().await.expect("list");
    // At the current token, so it is the generation that stops it.
    let second = second.at_token(store.placement_token().await.expect("token"));
    let late = super::super::reconciler::apply_pass(&store, &second, &mut Default::default()).await;
    assert_eq!(late.placed, 0);
    assert_eq!(late.conflicts, 3);
    assert_eq!(store.list_shard_assignments().await.expect("list"), placed);
}

#[tokio::test]
async fn an_initial_placement_carries_no_storage_ids() {
    let store = cluster(&["broker-a", "broker-b", "broker-c"]).await;
    reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    let assignments = store.list_shard_assignments().await.expect("list");
    assert_eq!(assignments.len(), 3);
    assert!(assignments.iter().all(|a| a.fence_storage_ids.is_empty()));
}

#[tokio::test]
async fn a_cluster_with_no_registered_node_is_not_a_warning() {
    let store = cluster(&[]).await;
    let planned =
        super::super::reconciler::plan_pass(&store, &Default::default(), MovePolicy::default())
            .await
            .expect("plan");
    assert!(planned.no_nodes());
    assert_eq!(planned.plan().unplaceable().count(), 3);

    let store = cluster(&["broker-a"]).await;
    let planned =
        super::super::reconciler::plan_pass(&store, &Default::default(), MovePolicy::default())
            .await
            .expect("plan");
    assert!(!planned.no_nodes());
}
