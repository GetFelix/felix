//! A cluster started all at once: new shards wait briefly for enough brokers
//! to hold every copy.
use super::reconciler::cluster;
use super::*;
use crate::config::NodeLivenessConfig;
use crate::model::StreamKey;
use crate::store::ControlPlaneStore;

/// When the first broker registered.
const T0: u64 = 10_000_000_000;

/// A live broker that first registered at `at`.
fn registered(id: &str, at: u64) -> Node {
    let mut node = node(id, NodeLifecycle::Live, None);
    node.status.registered_at_millis = at;
    node.status.last_heartbeat_at_millis = at;
    node
}

fn copies(plan: &Plan) -> Vec<usize> {
    plan.to_place()
        .map(|(_, _, replicas)| replicas.len() + 1)
        .collect()
}

/// **Started together.** Two of three brokers have registered when the first
/// pass runs: the new shards wait rather than go on two. The third registers
/// 120 ms in, and the next pass places every shard on all three, with no
/// restore left to run.
#[test]
fn brokers_registering_in_sequence_get_every_copy_at_first_placement() {
    let streams = [replicated_stream("orders", 11, 3)];
    let early = [registered("broker-a", T0), registered("broker-b", T0 + 50)];

    let held_plan = plan(&streams, &[], &early, &[], &AsOf(T0 + 100));
    assert_eq!(
        held_plan.to_place().count(),
        0,
        "placed before the third broker"
    );
    let held: Vec<_> = held_plan.settling().collect();
    assert_eq!(held.len(), 11);
    assert!(
        held.iter()
            .all(|(_, live, until)| *live == 2 && *until == T0 + DEFAULT_PLACEMENT_SETTLE_MILLIS)
    );

    let all = [
        registered("broker-a", T0),
        registered("broker-b", T0 + 50),
        registered("broker-c", T0 + 120),
    ];
    let placed = plan(&streams, &[], &all, &[], &AsOf(T0 + 150));
    assert_eq!(copies(&placed), vec![3; 11]);
}

/// **Bounded.** A third broker that never comes does not hold the shards up
/// past the window: at its end they are placed on the two that are live.
#[test]
fn a_missing_broker_holds_new_shards_only_for_the_window() {
    let streams = [replicated_stream("orders", 2, 3)];
    let nodes = [registered("broker-a", T0), registered("broker-b", T0 + 50)];

    let just_before = T0 + DEFAULT_PLACEMENT_SETTLE_MILLIS - 1;
    let plan_before = plan(&streams, &[], &nodes, &[], &AsOf(just_before));
    assert_eq!(plan_before.settling().count(), 2);

    let at_end = T0 + DEFAULT_PLACEMENT_SETTLE_MILLIS;
    let plan_after = plan(&streams, &[], &nodes, &[], &AsOf(at_end));
    assert_eq!(copies(&plan_after), [2, 2]);
}

/// **Enough brokers.** A single broker and a stream of one copy, or as many
/// live brokers as the factor, place at once however young the cluster is.
#[test]
fn a_young_cluster_with_enough_brokers_places_at_once() {
    let one = [registered("broker-a", T0)];
    let plan_one = plan(
        &[replicated_stream("orders", 2, 1)],
        &[],
        &one,
        &[],
        &AsOf(T0 + 10),
    );
    assert_eq!(copies(&plan_one), [1, 1]);

    let two = [registered("broker-a", T0), registered("broker-b", T0)];
    let plan_two = plan(
        &[replicated_stream("orders", 1, 2)],
        &[],
        &two,
        &[],
        &AsOf(T0 + 10),
    );
    assert_eq!(copies(&plan_two), [2]);
}

/// **An established cluster.** A broker down for good does not delay a
/// stream created later: the cluster's first broker registered long before,
/// so the new shards go on the brokers that are live.
#[test]
fn a_stream_created_while_a_broker_is_down_places_on_the_rest() {
    let mut down = registered("broker-c", T0);
    down.status.lifecycle = NodeLifecycle::Down;
    let nodes = [registered("broker-a", T0), registered("broker-b", T0), down];
    let plan = plan(
        &[replicated_stream("orders", 2, 3)],
        &[],
        &nodes,
        &[],
        &AsOf(T0 + 60 * 60 * 1_000),
    );
    assert_eq!(copies(&plan), [2, 2]);
}

/// **Off.** With no window, new shards go on whatever is live, as before.
#[test]
fn no_window_places_new_shards_on_what_is_live() {
    let nodes = [registered("broker-a", T0), registered("broker-b", T0)];
    let plan = plan_with(
        &[replicated_stream("orders", 2, 3)],
        &[],
        &nodes,
        &[],
        &AsOf(T0 + 10),
        MovePolicy {
            settle_millis: None,
            ..MovePolicy::default()
        },
    );
    assert_eq!(copies(&plan), [2, 2]);
}

/// **Through the store.** Two brokers registered just now and a stream of
/// eleven shards at three copies: a pass places nothing. The third broker
/// registers and the next pass places every shard on all three.
#[tokio::test]
async fn a_pass_after_the_last_broker_registers_places_every_copy() {
    let store = cluster(&[]).await;
    store
        .delete_stream(&StreamKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
        })
        .await
        .expect("drop the default stream");
    store.forget_deleted_names().await;
    store
        .create_stream(replicated_stream("orders", 11, 3))
        .await
        .expect("stream");
    let register = |id: &'static str, port: u16| {
        let store = &store;
        async move {
            let now = store.now_millis().await.expect("clock");
            let mut node = registered(id, now);
            node.spec.advertise_addr = format!("10.0.0.6:{port}");
            store.register_node(node).await.expect("register");
        }
    };
    register("broker-a", 7600).await;
    register("broker-b", 7601).await;
    let liveness = NodeLivenessConfig::default();

    let outcome = reconcile_once(&store, &liveness, MovePolicy::default()).await;
    assert_eq!((outcome.placed, outcome.settling), (0, 11));

    register("broker-c", 7602).await;
    let outcome = reconcile_once(&store, &liveness, MovePolicy::default()).await;
    assert_eq!((outcome.placed, outcome.settling), (11, 0));
    let assignments = store.list_shard_assignments().await.expect("list");
    assert_eq!(assignments.len(), 11);
    assert!(
        assignments
            .iter()
            .all(|assignment| assignment.replicas.len() == 2),
        "{assignments:?}"
    );
}
