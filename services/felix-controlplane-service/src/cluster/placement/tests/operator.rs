//! What an operator can do to moves: pause placement's own, and start or
//! cancel one.
use super::*;
use crate::store::ControlPlaneStore;

fn shard(stream: &str, leader: &str, replicas: &[&str]) -> ShardAssignment {
    let mut assignment = pinned(stream, 0, leader);
    assignment.replicas = replicas.iter().map(|r| r.to_string()).collect();
    assignment
}

fn catalog<'a>(
    streams: &'a [Stream],
    nodes: &'a [Node],
    existing: &'a [ShardAssignment],
    caught_up: &'a dyn CaughtUp,
    policy: MovePolicy,
) -> Catalog<'a> {
    Catalog {
        streams,
        caches: &[],
        nodes,
        existing,
        caught_up,
        policy,
    }
}

fn key(stream: &str) -> ShardKey {
    pinned(stream, 0, "any").key
}

/// Refused where placement itself would not move the shard.
#[test]
fn an_operator_move_is_refused_where_placement_would_not_make_it() {
    let streams = vec![stream("s1", 1), stream("s2", 1)];
    let mut nodes = live(&["broker-a", "broker-b"]);
    nodes.push(node("broker-d", NodeLifecycle::Draining, None));
    nodes.push(node("broker-down", NodeLifecycle::Down, None));
    nodes.push(node("broker-full", NodeLifecycle::Live, Some(1)));
    let existing = vec![
        shard("s1", "broker-a", &[]),
        shard("s2", "broker-down", &[]),
        shard("elsewhere", "broker-full", &[]),
    ];
    let caught_up = AsOf(NOW);
    let catalog = catalog(
        &streams,
        &nodes,
        &existing,
        &caught_up,
        MovePolicy {
            max_concurrent: 10,
            ..MovePolicy::default()
        },
    );
    let refused = |stream: &str, to: &str| start_move(&catalog, &key(stream), to).unwrap_err();

    assert_eq!(refused("nope", "broker-b"), Refused::UnknownShard);
    assert_eq!(
        refused("s1", "broker-z"),
        Refused::UnknownNode("broker-z".to_string())
    );
    assert!(matches!(refused("s1", "broker-d"), Refused::NotLive { .. }));
    assert!(matches!(
        refused("s1", "broker-down"),
        Refused::NotLive { .. }
    ));
    assert_eq!(
        refused("s1", "broker-a"),
        Refused::AlreadyLeads("broker-a".to_string())
    );
    assert_eq!(
        refused("s1", "broker-full"),
        Refused::AtCapacity("broker-full".to_string())
    );
    // A Raft shard's set step waits for its down member.
    assert!(matches!(refused("s2", "broker-b"), Refused::MemberDown(..)));
}

/// Nothing to cancel on a shard that is not moving, which is also what a
/// move that has cut over looks like.
#[test]
fn nothing_to_cancel_on_a_shard_that_is_not_moving() {
    let streams = vec![stream("s1", 1)];
    let nodes = live(&["broker-a", "broker-b"]);
    let existing = vec![shard("s1", "broker-b", &[])];
    assert_eq!(
        cancel_move(
            &catalog(
                &streams,
                &nodes,
                &existing,
                &AsOf(NOW),
                MovePolicy::default()
            ),
            &key("s1"),
        ),
        Err(Refused::NotMoving),
    );
}

/// Placement reads the pause from the store on every pass.
#[tokio::test]
async fn a_pause_in_the_store_holds_every_instance_placement() {
    use super::reconciler::{cluster, shard_zero};
    let store = cluster(&["broker-x", "broker-y"]).await;
    let liveness = Default::default();
    reconcile_once(&store, &liveness, MovePolicy::default()).await;
    let before = store
        .get_shard_assignment(&shard_zero())
        .await
        .expect("get");
    store
        .patch_node(
            &before.leader,
            crate::model::NodePatchRequest {
                lifecycle: Some(NodeLifecycle::Draining),
                ..Default::default()
            },
        )
        .await
        .expect("drain");

    store.set_moves_paused(true).await.expect("pause");
    let held = reconcile_once(&store, &liveness, MovePolicy::default()).await;
    assert_eq!(held.moved, 0, "{held:?}");
    assert!(held.waiting > 0, "{held:?}");
    // What a resumed pass then moves depends on the shard's group, which no
    // broker forms here; `raft_drain.rs` covers the drain itself.
}

fn unsettled() -> MovePolicy {
    MovePolicy {
        settle_millis: None,
        ..MovePolicy::default()
    }
}

/// Register every node of `store` again with a storage identity of its own.
async fn register_storage_ids(store: &crate::store::memory::InMemoryStore) {
    for mut node in store.list_nodes().await.expect("nodes") {
        node.status.storage_id = Some(storage_of(&node.node_id));
        store.register_node(node).await.expect("register");
    }
}

fn storage_of(node: &str) -> String {
    format!(
        "{:0>32}",
        node.bytes().map(|b| format!("{b:02x}")).collect::<String>()
    )
}

/// Every member of `assignment`, and only those, named by its registered id.
fn assert_names_members(assignment: &ShardAssignment, what: &str) {
    let expected: std::collections::BTreeMap<String, String> = assignment
        .named_nodes()
        .chain(assignment.successor.iter())
        .map(|node| (node.clone(), storage_of(node)))
        .collect();
    assert!(!expected.is_empty());
    assert_eq!(assignment.member_storage_ids, expected, "{what}");
}

#[tokio::test]
async fn a_creation_names_the_members_registered_storage_ids() {
    use super::reconciler::cluster;
    let store = cluster(&["broker-x", "broker-y", "broker-z"]).await;
    register_storage_ids(&store).await;
    reconcile_once(&store, &Default::default(), unsettled()).await;
    let assignments = store.list_shard_assignments().await.expect("list");
    assert!(!assignments.is_empty());
    for assignment in &assignments {
        assert_names_members(assignment, "creation write");
        assert!(assignment.fence_storage_ids.is_empty());
    }
}
