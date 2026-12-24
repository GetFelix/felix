//! A broker without an encryption root key opens no shard of a tenant that
//! encrypts, so placement gives it none: a Raft group with such a member
//! never forms.
use super::caches::{cache, replicated_cache};
use super::raft_leaders::{ABC, member_of, set_of};
use super::*;
use crate::model::{PlacedInEpoch, RaftTarget};

fn keyed(id: &str) -> Node {
    let mut node = node(id, NodeLifecycle::Live, None);
    node.status
        .features
        .insert(felix_common::fleet::ENCRYPTION_ROOT_KEY.name().to_string());
    node
}

/// `with_key` hold a root key, `without` do not.
fn nodes(with_key: &[&str], without: &[&str]) -> Vec<Node> {
    with_key
        .iter()
        .map(|id| keyed(id))
        .chain(live(without))
        .collect()
}

/// The tenant of every stream and cache here has a key.
fn encrypting() -> MovePolicy {
    MovePolicy {
        encrypting: std::sync::Arc::new(BTreeSet::from(["t1".to_string()])),
        ..MovePolicy::default()
    }
}

fn planned(streams: &[Stream], nodes: &[Node], existing: &[ShardAssignment]) -> Plan {
    plan_with(
        streams,
        &[],
        nodes,
        existing,
        &NothingCaughtUp,
        encrypting(),
    )
}

/// `orders` shard 0 as placement first wrote it, before any broker reported
/// a copy.
fn just_placed(leader: &str, followers: &[&str]) -> ShardAssignment {
    let mut assignment = assigned("orders", leader, followers);
    assignment.placed = Some(PlacedInEpoch {
        epoch: 0,
        brokers: set_of(&assignment),
    });
    assignment
}

fn holders(plan: &Plan, name: &str) -> BTreeSet<String> {
    plan.to_place()
        .filter(|(key, _, _)| key.stream == name)
        .flat_map(|(_, leader, replicas)| {
            std::iter::once(leader.to_string()).chain(replicas.iter().cloned())
        })
        .collect()
}

fn names(ids: &[&str]) -> BTreeSet<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

/// **New durable shards of a tenant that encrypts go only to brokers with a
/// root key**, streams and caches alike. An in-memory stream, and a tenant
/// without a key, use every broker.
#[test]
fn an_encrypting_tenants_shards_are_placed_only_on_brokers_with_the_root_key() {
    let nodes = nodes(&["a", "b", "c"], &["bare"]);
    let streams = vec![
        replicated_stream("orders", 12, 3),
        ephemeral_stream("ticks", 12),
    ];
    let caches = vec![cache("sessions", 12), replicated_cache("carts", 12, 3)];
    let plan = plan_with(
        &streams,
        &caches,
        &nodes,
        &[],
        &NothingCaughtUp,
        encrypting(),
    );
    assert_eq!(plan.to_place().count(), 48);
    for durable in ["orders", "sessions", "carts"] {
        assert_eq!(holders(&plan, durable), names(&["a", "b", "c"]));
    }
    assert!(holders(&plan, "ticks").contains("bare"), "{plan:?}");

    let clear = plan_with(
        &streams,
        &caches,
        &nodes,
        &[],
        &NothingCaughtUp,
        MovePolicy::default(),
    );
    assert!(holders(&clear, "orders").contains("bare"), "{clear:?}");
}

/// **With no root key in the cluster the shard is not placed, and says why.**
#[test]
fn a_shard_no_broker_can_open_reports_the_missing_root_key() {
    let plan = planned(&[stream("orders", 1)], &live(&["a", "b"]), &[]);
    assert_eq!(
        plan.shards[0].decision,
        Decision::Unplaceable(Unplaceable::NoRootKey)
    );
    let said = Unplaceable::NoRootKey.to_string();
    assert!(said.contains("encryption root key"), "{said}");
}

/// **Too few brokers with a root key: the group waits, says why, and is
/// filled once one more brings the key.**
#[test]
fn a_shard_short_of_brokers_with_the_root_key_waits_for_one() {
    let streams = vec![replicated_stream("orders", 1, 3)];
    let existing = just_placed("a", &["b"]);

    let held = planned(
        &streams,
        &nodes(&["a", "b"], &["bare"]),
        std::slice::from_ref(&existing),
    );
    assert_eq!(held.moves().count(), 0, "{held:?}");
    let why = Blocked::Unfilled {
        held: Box::new(Blocked::TooFewBrokers {
            eligible: 2,
            needed: 3,
        }),
    };
    assert_eq!(held.waiting().next().map(|(_, why)| why), Some(&why));
    assert!(why.to_string().contains("encryption root key"), "{why}");

    let joined = planned(&streams, &nodes(&["a", "b", "bare"], &[]), &[existing]);
    let (_, _, written) = joined.moves().next().expect("a fill");
    assert_eq!(set_of(written), names(&["a", "b", "bare"]));
}

/// **A set placed before the tenant's first key is placed again if its group
/// has not started**: with a broker that opens nothing the control plane
/// would never store a target for it. Also when that broker leads, and when
/// it is marked internal.
#[test]
fn an_unstarted_set_gives_away_the_seat_of_a_broker_without_the_root_key() {
    let streams = vec![replicated_stream("orders", 1, 3)];
    let mut internal = nodes(&["a", "b", "c"], &["bare"]);
    internal[3].spec.labels.insert(
        felix_common::membership::NODE_ROLE_LABEL.to_string(),
        felix_common::membership::NODE_ROLE_INTERNAL.to_string(),
    );
    for nodes in [nodes(&["a", "b", "c"], &["bare"]), internal] {
        for existing in [
            just_placed("a", &["b", "bare"]),
            just_placed("bare", &["a", "b"]),
        ] {
            let plan = planned(&streams, &nodes, &[existing]);
            let moves: Vec<_> = plan.moves().collect();
            assert_eq!(moves.len(), 1, "{plan:?}");
            let (_, step, written) = moves[0];
            assert!(
                matches!(step, MoveStep::RaftFill { to } if to == &["c".to_string()]),
                "{step:?}"
            );
            assert_eq!(set_of(written), names(&["a", "b", "c"]));
            assert_eq!(written.leader, "a");
        }
    }
}

/// **A group that may have formed keeps its members**, with or without the
/// root key: from its first stored target on, a set changes only through the
/// group.
#[test]
fn a_started_group_keeps_a_member_without_the_root_key() {
    let streams = vec![replicated_stream("orders", 1, 3)];
    let nodes = nodes(&["broker-a", "broker-b", "broker-d"], &["broker-c"]);
    let mut targeted = just_placed("broker-a", &["broker-b", "broker-c"]);
    targeted.raft.set_target(Some(RaftTarget {
        counter: 1,
        members: ABC.iter().map(|node| (node.to_string(), 7)).collect(),
    }));
    for existing in [member_of(0, "broker-a"), targeted] {
        let plan = planned(&streams, &nodes, &[existing]);
        assert_eq!(plan.moves().count(), 0, "{plan:?}");
        assert_eq!(plan.waiting().count(), 0, "{plan:?}");
    }
}

/// A formed group's lost member is replaced only by a broker with a root key.
#[test]
fn a_lost_member_is_replaced_by_a_broker_with_the_root_key() {
    let streams = vec![replicated_stream("orders", 1, 3)];
    let existing = [member_of(0, "broker-a")];
    let cluster = |spare: &str, with_key: bool| {
        let mut nodes = nodes(&["broker-a", "broker-b", "broker-c"], &[]);
        nodes[2].status.lifecycle = NodeLifecycle::Draining;
        nodes.push(if with_key {
            keyed(spare)
        } else {
            node(spare, NodeLifecycle::Live, None)
        });
        nodes
    };

    let none = planned(&streams, &cluster("broker-d", false), &existing);
    assert_eq!(none.moves().count(), 0, "{none:?}");
    let some = planned(&streams, &cluster("broker-d", true), &existing);
    let (_, step, _) = some.moves().next().expect("a replacement");
    assert!(
        matches!(step, MoveStep::RaftReplace { from, to } if from == "broker-c" && to == "broker-d"),
        "{step:?}"
    );
}

/// An operator's move of a durable shard onto a broker without the key is
/// refused by name; an in-memory one is not.
#[test]
fn an_operator_moves_no_encrypted_shard_onto_a_broker_without_the_root_key() {
    let nodes = nodes(&["a", "b"], &["bare"]);
    let streams = vec![stream("orders", 1), ephemeral_stream("ticks", 1)];
    let existing = vec![
        formed(assigned("orders", "a", &[])),
        formed(assigned("ticks", "a", &[])),
    ];
    let catalog = Catalog {
        streams: &streams,
        caches: &[],
        nodes: &nodes,
        existing: &existing,
        caught_up: &NothingCaughtUp,
        policy: encrypting(),
    };
    let refused = Refused::NoRootKey("bare".to_string());
    assert_eq!(refused.code(), "no_encryption_root_key");
    assert_eq!(start_move(&catalog, &existing[0].key, "bare"), Err(refused));
    assert!(start_move(&catalog, &existing[0].key, "b").is_ok());
    assert!(start_move(&catalog, &existing[1].key, "bare").is_ok());
}

/// **The reconciler reads which tenants have a key from the store**, so a key
/// added between two passes changes where the next shard goes.
#[tokio::test]
async fn a_pass_reads_the_tenants_with_a_key_from_the_store() {
    let store = super::reconciler::cluster(&["bare-1", "bare-2"]).await;
    let mut with_key = keyed("keyed");
    with_key.spec.advertise_addr = "10.0.0.4:7700".to_string();
    store.register_node(with_key).await.expect("node");
    store
        .add_tenant_encryption_key(
            "t1",
            crate::model::TenantEncryptionKey {
                superseded_seq: 0,
                kid: "k1".to_string(),
                sealed: "sealed".to_string(),
                created_at_secs: 1,
            },
        )
        .await
        .expect("key");

    let outcome = reconcile_once(&store, &Default::default(), MovePolicy::default()).await;
    assert_eq!(outcome.placed, 3);
    let placed = store.list_shard_assignments().await.expect("list");
    assert!(
        placed.iter().all(|shard| shard.leader == "keyed"),
        "{placed:?}"
    );
}
