//! Node store behaviour every backend must satisfy.
use crate::store::MetadataStore;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::model::{Node, NodeCapacity, NodeLifecycle, NodePatchRequest, NodeSpec, NodeStatus};
use crate::store::StoreError;

pub(crate) fn node(node_id: &str, port: u16) -> Node {
    Node {
        node_id: node_id.to_string(),
        spec: NodeSpec {
            advertise_addr: format!("10.0.0.4:{port}"),
            client_addr: None,
            kafka_addr: None,
            region: "us-west-2".to_string(),
            zone: None,
            labels: BTreeMap::from([("rack".to_string(), "a1".to_string())]),
            capacity: NodeCapacity {
                max_shards: Some(64),
                weight: 2,
            },
        },
        status: NodeStatus {
            lifecycle: NodeLifecycle::Live,
            last_heartbeat_at_millis: 1_700_000_000_000,
            registered_at_millis: 1_699_000_000_000,
            incarnation: 0,
            features: Default::default(),
            storage_id: None,
        },
    }
}

pub(crate) fn with_features(mut node: Node, features: &[&str]) -> Node {
    node.status.features = features.iter().map(|name| name.to_string()).collect();
    node
}

fn names(features: &[&str]) -> std::collections::BTreeSet<String> {
    features.iter().map(|name| name.to_string()).collect()
}

/// Run every node contract case, each on a store of its own from `fresh`.
/// A node record goes only once its node is declared dead, which keeps its
/// node id from registering again without a new data directory, so cases
/// that reuse node ids cannot share a store.
pub(crate) async fn run_node_contract<F, Fut>(fresh: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Arc<MetadataStore>>,
{
    register_is_readable(&*fresh().await).await;
    optional_addresses_survive_a_round_trip(&*fresh().await).await;
    the_storage_id_belongs_to_the_registration_that_sent_it(&*fresh().await).await;
    register_rejects_an_address_another_node_holds(&*fresh().await).await;
    reregistering_preserves_identity_and_bumps_incarnation(&*fresh().await).await;
    an_invalid_node_is_rejected(&*fresh().await).await;
    the_internal_role_survives_label_edits_and_reregistration(&*fresh().await).await;
    patch_updates_the_spec_and_leaves_observed_status_alone(&*fresh().await).await;
    patch_rejects_an_unsupported_transition(&*fresh().await).await;
    a_heartbeat_never_moves_backwards(&*fresh().await).await;
    a_heartbeat_publishes_no_change(&*fresh().await).await;
    a_heartbeat_from_a_superseded_incarnation_is_rejected(&*fresh().await).await;
    a_heartbeat_does_not_revive_a_down_node(&*fresh().await).await;
    a_heartbeat_does_not_extend_a_departed_node(&*fresh().await).await;
    expiry_moves_only_stale_serving_nodes(&*fresh().await).await;
    expiry_is_idempotent_across_instances(&*fresh().await).await;
    a_clamp_only_ever_pulls_future_stamps_back_to_now(&*fresh().await).await;
    set_lifecycle_is_idempotent(&*fresh().await).await;
    missing_nodes_report_not_found(&*fresh().await).await;
    delete_removes_and_publishes(&*fresh().await).await;
    a_snapshot_and_the_changes_after_it_lose_nothing(&*fresh().await).await;
    changes_are_ordered_and_monotonic(&*fresh().await).await;
    a_heartbeat_and_the_sweep_read_one_clock(&*fresh().await).await;
}

/// Run the fleet feature cases, each on a store of its own from `fresh`: a
/// finalized feature stays enabled and refuses any later node that lacks it.
pub(crate) async fn run_fleet_contract<F, Fut>(fresh: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Arc<MetadataStore>>,
{
    supported_counts_only_serving_nodes(&*fresh().await).await;
    finalize_is_refused_while_a_serving_node_lacks_the_feature(&*fresh().await).await;
    a_rollback_before_finalize_is_admitted(&*fresh().await).await;
    after_finalize_a_node_without_the_feature_is_refused(&*fresh().await).await;
}

/// Run the cases that need to share the store across tasks.
///
/// Separate from [`run_node_contract`] only because these need an owned handle.
pub(crate) async fn run_node_concurrency_contract<F, Fut>(fresh: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Arc<MetadataStore>>,
{
    a_snapshot_taken_under_concurrent_writes_loses_nothing(fresh().await).await;
    concurrent_sweeps_expire_a_node_exactly_once(fresh().await).await;
}

/// The multi-instance case for real: several sweeps racing on one store, as
/// several control-plane replicas would. Exactly one may claim each node, and
/// the changefeed must show one event per node, not one per sweep.
async fn concurrent_sweeps_expire_a_node_exactly_once(store: Arc<MetadataStore>) {
    const NODES: u16 = 12;
    const SWEEPERS: usize = 6;

    let mut cutoff = past_every_window(store.as_ref()).await;
    for i in 0..NODES {
        let registered = store
            .register_node(node(&format!("broker-{i:03}"), 7400 + i))
            .await
            .expect("register");
        cutoff = cutoff.max(registered.status.last_heartbeat_at_millis + 1);
    }
    let since = store.node_snapshot().await.expect("snapshot").next_seq;

    let sweepers: Vec<_> = (0..SWEEPERS)
        .map(|_| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store
                    .expire_stale_nodes(cutoff)
                    .await
                    .expect("expire")
                    .len()
            })
        })
        .collect();

    let mut claimed = 0;
    for sweeper in sweepers {
        claimed += sweeper.await.expect("sweeper");
    }
    assert_eq!(
        claimed, NODES as usize,
        "every node must be claimed exactly once across all sweeps",
    );

    let changes = store.node_changes(since).await.expect("changes");
    assert_eq!(
        changes.items.len(),
        NODES as usize,
        "one change per node, not one per sweep",
    );
}

/// The reason `node_changes.seq` is allocated from a locked row rather than a
/// sequence.
///
/// A sequence hands out numbers in request order, not commit order, so a
/// snapshot taken while writer 4 is still in flight and writer 5 has committed
/// reads `next_seq = 6` and never sees 4. Reconstructing from that snapshot
/// then comes up short, which is what this asserts cannot happen.
async fn a_snapshot_taken_under_concurrent_writes_loses_nothing(store: Arc<MetadataStore>) {
    const WRITERS: u16 = 24;

    let writers: Vec<_> = (0..WRITERS)
        .map(|i| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store
                    .register_node(node(&format!("broker-{i:03}"), 7200 + i))
                    .await
                    .expect("register");
            })
        })
        .collect();

    // Taken while the writers are still going, which is the whole point.
    let mut snapshots = Vec::new();
    for _ in 0..WRITERS {
        snapshots.push(store.node_snapshot().await.expect("snapshot"));
        tokio::task::yield_now().await;
    }

    for writer in writers {
        writer.await.expect("writer");
    }

    let final_state: BTreeMap<String, Node> = store
        .list_nodes()
        .await
        .expect("list")
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect();
    assert_eq!(final_state.len(), WRITERS as usize);

    for snapshot in snapshots {
        let since = snapshot.next_seq;
        let mut reconstructed: BTreeMap<String, Node> = snapshot
            .items
            .into_iter()
            .map(|n| (n.node_id.clone(), n))
            .collect();
        for change in store.node_changes(since).await.expect("changes").items {
            match change.node {
                Some(node) => {
                    reconstructed.insert(change.node_id, node);
                }
                None => {
                    reconstructed.remove(&change.node_id);
                }
            }
        }
        assert_eq!(
            reconstructed.keys().collect::<Vec<_>>(),
            final_state.keys().collect::<Vec<_>>(),
            "a snapshot at next_seq={since} plus the changes after it lost a node",
        );
    }
}

/// Stop `node_id` and declare it dead, which a delete of its record needs.
pub(crate) async fn declare_dead(store: &MetadataStore, node_id: &str) {
    let node = store.get_node(node_id).await.expect("node");
    if node.status.lifecycle.is_serving() {
        store
            .set_node_lifecycle(node_id, NodeLifecycle::Down)
            .await
            .expect("down");
    }
    store
        .declare_node_dead(node_id)
        .await
        .expect("declare dead");
}

/// `node` on a data directory no other call names, so it may register
/// again after an earlier one under its node id was declared dead.
pub(crate) fn on_new_disk(mut node: Node) -> Node {
    static DISKS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let disk = DISKS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    node.status.storage_id = Some(format!("{disk:032x}"));
    node
}

/// [`declare_dead`], then delete the record.
pub(crate) async fn forget(store: &MetadataStore, node_id: &str) {
    declare_dead(store, node_id).await;
    store.delete_node(node_id).await.expect("delete node");
}

/// A cutoff no node can be fresh by: a minute past the store's clock.
///
/// Not just past the stored heartbeats. The Raft leader counts the moment it
/// began leading as a heartbeat from every node, so a cutoff that only clears
/// the fixture's timestamps would expire nothing there.
async fn past_every_window(store: &MetadataStore) -> u64 {
    store.now_millis().await.expect("store clock") + 60_000
}

async fn register_is_readable(store: &MetadataStore) {
    let stored = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    assert_eq!(stored.node_id, "broker-a");
    assert_eq!(stored.status.incarnation, 0);

    let fetched = store.get_node("broker-a").await.expect("get");
    assert_eq!(fetched, stored);
    assert_eq!(store.list_nodes().await.expect("list"), vec![stored]);
}

/// The optional listener addresses and zone are separate fields, so every
/// backend has to be shown to keep them.
async fn optional_addresses_survive_a_round_trip(store: &MetadataStore) {
    let mut with_addrs = node("broker-a", 7001);
    with_addrs.spec.client_addr = Some("10.0.0.4:5001".to_string());
    with_addrs.spec.kafka_addr = Some("host.docker.internal:9092".to_string());
    with_addrs.spec.zone = Some("us-west-2b".to_string());
    let stored = store.register_node(with_addrs).await.expect("register");
    assert_eq!(
        stored.spec.kafka_addr.as_deref(),
        Some("host.docker.internal:9092")
    );
    assert_eq!(stored.spec.zone.as_deref(), Some("us-west-2b"));
    assert_eq!(store.get_node("broker-a").await.expect("get"), stored);

    // A restart without the Kafka listener has to clear the address, or Kafka
    // clients would keep being sent to a port nothing listens on.
    let stored = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("re-register");
    assert_eq!(stored.spec.kafka_addr, None);
    // Likewise a broker restarted without a zone is placed as having none.
    assert_eq!(stored.spec.zone, None);
    assert_eq!(store.get_node("broker-a").await.expect("get"), stored);
}

/// **The storage identity is the current registration's.** Placement checks
/// a report against it, so a restart that sends none must not leave the
/// previous process's identity behind to match on.
async fn the_storage_id_belongs_to_the_registration_that_sent_it(store: &MetadataStore) {
    let with_id = |id: &str| {
        let mut node = node("broker-a", 7001);
        node.status.storage_id = Some(id.to_string());
        node
    };
    let first = "0123456789abcdef0123456789abcdef";
    let stored = store.register_node(with_id(first)).await.expect("register");
    assert_eq!(stored.status.storage_id.as_deref(), Some(first));
    assert_eq!(store.get_node("broker-a").await.expect("get"), stored);

    let wiped = "fedcba9876543210fedcba9876543210";
    let stored = store
        .register_node(with_id(wiped))
        .await
        .expect("re-register");
    assert_eq!(stored.status.storage_id.as_deref(), Some(wiped));

    let stored = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("re-register without one");
    assert_eq!(stored.status.storage_id, None);
    assert_eq!(store.get_node("broker-a").await.expect("get"), stored);
    let listed = store.list_nodes().await.expect("list");
    assert_eq!(listed[0].status.storage_id, None);
}

async fn register_rejects_an_address_another_node_holds(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");

    let mut clash = node("broker-b", 7001);
    clash.spec.advertise_addr = node("broker-a", 7001).spec.advertise_addr;
    let err = store
        .register_node(clash)
        .await
        .expect_err("should conflict");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");

    // The clash must not have half-registered the second node.
    assert!(store.get_node("broker-b").await.is_err());
}

async fn reregistering_preserves_identity_and_bumps_incarnation(store: &MetadataStore) {
    let first = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");

    let mut restarted = node("broker-a", 7001);
    restarted.spec.region = "eu-central-1".to_string();
    // A restarting broker does not know when its identity was first seen.
    restarted.status.registered_at_millis = 0;
    restarted.status.last_heartbeat_at_millis = first.status.last_heartbeat_at_millis + 5_000;

    let second = store.register_node(restarted).await.expect("re-register");
    assert_eq!(second.status.incarnation, 1);
    assert_eq!(
        second.status.registered_at_millis, first.status.registered_at_millis,
        "the identity keeps its original registration time",
    );
    assert_eq!(second.spec.region, "eu-central-1");
}

async fn an_invalid_node_is_rejected(store: &MetadataStore) {
    let mut bad = node("broker-a", 7001);
    bad.spec.advertise_addr = "not-an-address".to_string();
    let err = store.register_node(bad).await.expect_err("should reject");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");
    assert!(store.list_nodes().await.expect("list").is_empty());
}

/// The role is cleared only by an explicit operator patch: not by a label
/// edit, and not by the broker registering again without it.
async fn the_internal_role_survives_label_edits_and_reregistration(store: &MetadataStore) {
    let mut internal = node("core-a", 7001);
    internal.spec.labels.insert(
        felix_common::membership::NODE_ROLE_LABEL.to_string(),
        felix_common::membership::NODE_ROLE_INTERNAL.to_string(),
    );
    store
        .register_node(internal.clone())
        .await
        .expect("register");

    let patched = store
        .patch_node(
            "core-a",
            NodePatchRequest {
                labels: Some(BTreeMap::new()),
                ..NodePatchRequest::default()
            },
        )
        .await
        .expect("patch");
    assert!(patched.spec.is_internal());

    let err = store
        .register_node(node("core-a", 7001))
        .await
        .expect_err("a registration without the role is refused");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");
    assert!(
        store
            .get_node("core-a")
            .await
            .expect("get")
            .spec
            .is_internal()
    );
    store
        .register_node(internal.clone())
        .await
        .expect("with the role");

    store
        .patch_node(
            "core-a",
            NodePatchRequest {
                internal: Some(false),
                ..NodePatchRequest::default()
            },
        )
        .await
        .expect("cleared");
    store
        .register_node(node("core-a", 7001))
        .await
        .expect("an ordinary node may register again");
}

async fn patch_updates_the_spec_and_leaves_observed_status_alone(store: &MetadataStore) {
    let before = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");

    let after = store
        .patch_node(
            "broker-a",
            NodePatchRequest {
                region: Some("eu-central-1".to_string()),
                ..NodePatchRequest::default()
            },
        )
        .await
        .expect("patch");

    assert_eq!(after.spec.region, "eu-central-1");
    assert_eq!(after.status, before.status);
}

async fn patch_rejects_an_unsupported_transition(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    store
        .set_node_lifecycle("broker-a", NodeLifecycle::Down)
        .await
        .expect("set down");

    let err = store
        .patch_node(
            "broker-a",
            NodePatchRequest {
                lifecycle: Some(NodeLifecycle::Draining),
                ..NodePatchRequest::default()
            },
        )
        .await
        .expect_err("should reject");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");

    let unchanged = store.get_node("broker-a").await.expect("get");
    assert_eq!(unchanged.status.lifecycle, NodeLifecycle::Down);
}

async fn a_heartbeat_never_moves_backwards(store: &MetadataStore) {
    let registered = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    let at = registered.status.last_heartbeat_at_millis;

    let beat = store
        .record_node_heartbeat("broker-a", 0, at + 1_000)
        .await
        .expect("beat");
    store
        .record_node_heartbeat("broker-a", 0, at - 1_000)
        .await
        .expect("late beat");

    // The property, not the exact value: the Raft backend ignores the caller's
    // `at_millis` and stamps the leader's clock, so asserting the number that
    // went in would be asserting which backend this is.
    let seen = store.get_node("broker-a").await.expect("get");
    assert!(
        seen.status.last_heartbeat_at_millis >= beat.status.last_heartbeat_at_millis,
        "a late heartbeat moved the recorded time backwards",
    );
}

async fn a_heartbeat_publishes_no_change(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    let before = store.node_snapshot().await.expect("snapshot").next_seq;

    store
        .record_node_heartbeat("broker-a", 0, 1_800_000_000_000)
        .await
        .expect("beat");

    let after = store.node_snapshot().await.expect("snapshot").next_seq;
    assert_eq!(
        before, after,
        "a heartbeat would evict real membership changes from the window",
    );
}

async fn set_lifecycle_is_idempotent(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");

    let moved = store
        .set_node_lifecycle("broker-a", NodeLifecycle::Down)
        .await
        .expect("set down");
    assert!(moved.is_some());
    let after_first = store.node_snapshot().await.expect("snapshot").next_seq;

    let repeat = store
        .set_node_lifecycle("broker-a", NodeLifecycle::Down)
        .await
        .expect("set down again");
    assert!(repeat.is_none(), "a repeated sweep should publish nothing");
    assert_eq!(
        after_first,
        store.node_snapshot().await.expect("snapshot").next_seq
    );
}

async fn missing_nodes_report_not_found(store: &MetadataStore) {
    assert!(matches!(
        store.get_node("absent").await.expect_err("get"),
        StoreError::NotFound(_)
    ));
    assert!(matches!(
        store.delete_node("absent").await.expect_err("delete"),
        StoreError::NotFound(_)
    ));
    assert!(matches!(
        store
            .record_node_heartbeat("absent", 0, 1)
            .await
            .expect_err("beat"),
        StoreError::NotFound(_)
    ));
    assert!(matches!(
        store
            .patch_node("absent", NodePatchRequest::default())
            .await
            .expect_err("patch"),
        StoreError::NotFound(_)
    ));
    assert!(matches!(
        store
            .set_node_lifecycle("absent", NodeLifecycle::Down)
            .await
            .expect_err("lifecycle"),
        StoreError::NotFound(_)
    ));
}

async fn delete_removes_and_publishes(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    declare_dead(store, "broker-a").await;
    let since = store.node_snapshot().await.expect("snapshot").next_seq;

    store.delete_node("broker-a").await.expect("delete");

    assert!(store.get_node("broker-a").await.is_err());
    let changes = store.node_changes(since).await.expect("changes");
    assert_eq!(changes.items.len(), 1);
    assert_eq!(changes.items[0].node_id, "broker-a");
    assert!(
        changes.items[0].node.is_none(),
        "a deregistration carries no body",
    );
}

/// The bootstrap contract: take a snapshot, poll from its `next_seq`, and the
/// two together describe every node exactly once.
async fn a_snapshot_and_the_changes_after_it_lose_nothing(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");

    let snapshot = store.node_snapshot().await.expect("snapshot");
    assert_eq!(snapshot.items.len(), 1);

    store
        .register_node(node("broker-b", 7002))
        .await
        .expect("register");
    store
        .set_node_lifecycle("broker-b", NodeLifecycle::Draining)
        .await
        .expect("drain");

    let changes = store
        .node_changes(snapshot.next_seq)
        .await
        .expect("changes");
    assert!(
        changes.items.iter().all(|c| c.seq >= snapshot.next_seq),
        "a change already in the snapshot must not be replayed",
    );
    assert!(
        changes.items.iter().any(|c| c.node_id == "broker-b"),
        "a change committed after the snapshot must be visible from its next_seq",
    );

    // Applying the snapshot then the changes reproduces the store exactly.
    let mut reconstructed: BTreeMap<String, Node> = snapshot
        .items
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect();
    for change in changes.items {
        match change.node {
            Some(node) => {
                reconstructed.insert(change.node_id, node);
            }
            None => {
                reconstructed.remove(&change.node_id);
            }
        }
    }
    let actual: BTreeMap<String, Node> = store
        .list_nodes()
        .await
        .expect("list")
        .into_iter()
        .map(|n| (n.node_id.clone(), n))
        .collect();
    assert_eq!(reconstructed, actual);
}

async fn changes_are_ordered_and_monotonic(store: &MetadataStore) {
    let since = store.node_snapshot().await.expect("snapshot").next_seq;

    for i in 0..5u16 {
        store
            .register_node(node(&format!("broker-{i}"), 7100 + i))
            .await
            .expect("register");
    }

    let changes = store.node_changes(since).await.expect("changes");
    assert_eq!(changes.items.len(), 5);
    for pair in changes.items.windows(2) {
        assert!(
            pair[0].seq < pair[1].seq,
            "seq must be strictly increasing: {} then {}",
            pair[0].seq,
            pair[1].seq,
        );
    }
    assert!(
        changes.next_seq > changes.items.last().expect("last").seq,
        "next_seq must be past the last change returned",
    );
}

/// A heartbeat delayed past a restart belongs to a process the broker has
/// already replaced. Counting it would report a dead incarnation as live.
async fn a_heartbeat_from_a_superseded_incarnation_is_rejected(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    let restarted = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("re-register");
    assert_eq!(restarted.status.incarnation, 1);

    let err = store
        .record_node_heartbeat("broker-a", 0, 1_800_000_000_000)
        .await
        .expect_err("stale incarnation should be rejected");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");

    // The current incarnation still works, and a future one is accepted too:
    // the broker may have re-registered against another control-plane instance.
    store
        .record_node_heartbeat("broker-a", 1, 1_800_000_000_000)
        .await
        .expect("current incarnation");
    store
        .record_node_heartbeat("broker-a", 2, 1_800_000_000_001)
        .await
        .expect("newer incarnation");
}

/// A heartbeat proves a process is running, not that it still owns the
/// identity. Reviving here would let a broker the cluster already replaced keep
/// receiving placement.
async fn a_heartbeat_does_not_revive_a_down_node(store: &MetadataStore) {
    let registered = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    store
        .set_node_lifecycle("broker-a", NodeLifecycle::Down)
        .await
        .expect("down");

    let after = store
        .record_node_heartbeat("broker-a", 0, 1_900_000_000_000)
        .await
        .expect("beat");
    assert_eq!(after.status.lifecycle, NodeLifecycle::Down);
    assert!(
        after.status.last_heartbeat_at_millis > registered.status.last_heartbeat_at_millis,
        "liveness is still recorded, so a later registration is judged fairly",
    );
}

/// A node that has left is answered `left`, which renews no lease, so its
/// heartbeat stays where it was when it left: placement waits out the lease
/// from there, and a deregistered broker that keeps heartbeating must not
/// hold its shards for as long as it runs.
async fn a_heartbeat_does_not_extend_a_departed_node(store: &MetadataStore) {
    store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    store
        .set_node_lifecycle("broker-a", NodeLifecycle::Left)
        .await
        .expect("leave");
    let left = store.get_node("broker-a").await.expect("get");

    let answer = store
        .record_node_heartbeat("broker-a", 0, 1_900_000_000_000)
        .await
        .expect("beat");
    assert_eq!(answer.status.lifecycle, NodeLifecycle::Left);
    assert_eq!(
        store
            .get_node("broker-a")
            .await
            .expect("get")
            .status
            .last_heartbeat_at_millis,
        left.status.last_heartbeat_at_millis,
        "a heartbeat after leaving moved the stamp placement waits from",
    );
}

async fn expiry_moves_only_stale_serving_nodes(store: &MetadataStore) {
    // Real time on both sides of the cutoff: the Raft leader judges by when
    // it heard from a node, not by the stamp a fixture writes.
    let mut stale = node("broker-stale", 7300);
    stale.status.last_heartbeat_at_millis = store.now_millis().await.expect("store clock");
    store.register_node(stale).await.expect("register");
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let cutoff = store.now_millis().await.expect("store clock");
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    let mut fresh = node("broker-fresh", 7301);
    fresh.status.last_heartbeat_at_millis = store.now_millis().await.expect("store clock");
    store.register_node(fresh).await.expect("register");
    store
        .register_node(node("broker-left", 7302))
        .await
        .expect("register");
    store
        .set_node_lifecycle("broker-left", NodeLifecycle::Left)
        .await
        .expect("leave");

    let expired = store.expire_stale_nodes(cutoff).await.expect("expire");
    assert_eq!(
        expired
            .iter()
            .map(|n| n.node_id.as_str())
            .collect::<Vec<_>>(),
        vec!["broker-stale"],
        "only a stale, still-serving node should move",
    );
    assert_eq!(
        store
            .get_node("broker-fresh")
            .await
            .expect("get")
            .status
            .lifecycle,
        NodeLifecycle::Live,
    );
    assert_eq!(
        store
            .get_node("broker-left")
            .await
            .expect("get")
            .status
            .lifecycle,
        NodeLifecycle::Left,
    );
}

/// A backend may leave a future stamp alone (Raft judges age on the
/// leader's monotonic clock instead, and only lists such a stamp as its own
/// now), but one it moves lands on `now` and is counted, and a stamp already
/// behind `now` never moves.
async fn a_clamp_only_ever_pulls_future_stamps_back_to_now(store: &MetadataStore) {
    let now = store.now_millis().await.expect("store clock");
    let mut ahead = node("broker-ahead", 7310);
    ahead.status.last_heartbeat_at_millis = now + 3_600_000;
    store.register_node(ahead).await.expect("register");
    let mut behind = node("broker-behind", 7311);
    behind.status.last_heartbeat_at_millis = now - 5_000;
    let behind = store.register_node(behind).await.expect("register");

    let clamped = store.clamp_future_heartbeats(now).await.expect("clamp");

    let listed = store
        .get_node("broker-ahead")
        .await
        .expect("get")
        .status
        .last_heartbeat_at_millis;
    let later = store.now_millis().await.expect("store clock");
    match clamped {
        1 => assert_eq!(listed, now),
        0 => assert!(
            listed == now + 3_600_000 || (now..=later).contains(&listed),
            "a stamp left alone was listed as {listed}, neither itself nor now",
        ),
        other => panic!("clamped {other} stamps, only one was ahead"),
    }
    assert_eq!(
        store
            .get_node("broker-behind")
            .await
            .expect("get")
            .status
            .last_heartbeat_at_millis,
        behind.status.last_heartbeat_at_millis,
    );
}

/// Several control-plane instances run this sweep against one database. A node
/// must be claimed by exactly one of them, and published once.
async fn expiry_is_idempotent_across_instances(store: &MetadataStore) {
    let registered = store
        .register_node(node("broker-a", 7001))
        .await
        .expect("register");
    let cutoff =
        (registered.status.last_heartbeat_at_millis + 1).max(past_every_window(store).await);
    let since = store.node_snapshot().await.expect("snapshot").next_seq;

    assert_eq!(
        store
            .expire_stale_nodes(cutoff)
            .await
            .expect("expire")
            .len(),
        1
    );
    for _ in 0..3 {
        assert!(
            store
                .expire_stale_nodes(cutoff)
                .await
                .expect("expire")
                .is_empty()
        );
    }

    assert_eq!(
        store
            .node_changes(since)
            .await
            .expect("changes")
            .items
            .len(),
        1,
        "a repeated sweep must not publish a change per pass",
    );
}

/// The clock a heartbeat is stamped with is the clock expiry is judged against.
///
/// Both sides call `now_millis`, so what this pins is that the store answers
/// with a usable clock — one that advances, and that sits in the same era as
/// the timestamps it stores. With several stateless instances over one
/// database, a backend answering from each process's own `SystemTime` would
/// make safety rest on their wall clocks agreeing rather than on a bound on
/// drift rate.
async fn a_heartbeat_and_the_sweep_read_one_clock(store: &MetadataStore) {
    let _ = store.register_node(node("clock-node", 7400)).await;

    let before = store.now_millis().await.expect("store clock");
    store
        .record_node_heartbeat("clock-node", 0, before)
        .await
        .expect("heartbeat");
    let after = store.now_millis().await.expect("store clock");

    assert!(
        after >= before,
        "the store clock went backwards: {before} then {after}",
    );

    // A heartbeat stamped at the store's own clock must not be stale by that
    // same clock. If the two came from different sources, a cluster could
    // expire a node that had just heartbeated.
    let expired = store
        .expire_stale_nodes(before.saturating_sub(1))
        .await
        .expect("sweep");
    assert!(
        !expired.iter().any(|node| node.node_id == "clock-node"),
        "a node was expired by the same clock that had just stamped its heartbeat",
    );
}

/// Only live and draining nodes count: a node that is down or has left no
/// longer holds a feature back. Support alone enables nothing.
async fn supported_counts_only_serving_nodes(store: &MetadataStore) {
    assert!(
        store
            .supported_fleet_features()
            .await
            .expect("supported")
            .is_empty()
    );

    store
        .register_node(with_features(node("broker-old", 7001), &["x"]))
        .await
        .expect("register old");
    store
        .register_node(with_features(node("broker-new", 7002), &["x", "y"]))
        .await
        .expect("register new");
    assert_eq!(
        store.supported_fleet_features().await.expect("supported"),
        names(&["x"])
    );

    store
        .set_node_lifecycle("broker-new", NodeLifecycle::Draining)
        .await
        .expect("drain");
    assert_eq!(
        store.supported_fleet_features().await.expect("supported"),
        names(&["x"]),
        "a draining node still serves, so it still counts"
    );

    store
        .set_node_lifecycle("broker-old", NodeLifecycle::Left)
        .await
        .expect("leave");
    assert_eq!(
        store.supported_fleet_features().await.expect("supported"),
        names(&["x", "y"]),
        "the node that left no longer holds y back"
    );
    assert!(
        store
            .enabled_fleet_features()
            .await
            .expect("enabled")
            .is_empty(),
        "supported by every serving node, and still not enabled"
    );

    let listed = store.get_node("broker-new").await.expect("get");
    assert_eq!(
        listed.status.features,
        names(&["x", "y"]),
        "features are stored"
    );
}

async fn finalize_is_refused_while_a_serving_node_lacks_the_feature(store: &MetadataStore) {
    let refused = store.finalize_fleet_feature("x").await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("no broker")),
        "finalized with nothing serving: {refused:?}"
    );

    store
        .register_node(with_features(node("broker-a", 7001), &["x"]))
        .await
        .expect("register a");
    store
        .register_node(node("broker-old", 7002))
        .await
        .expect("register old");
    let refused = store.finalize_fleet_feature("x").await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("broker-old")),
        "finalized x while broker-old lacks it: {refused:?}"
    );
    assert!(
        store
            .enabled_fleet_features()
            .await
            .expect("enabled")
            .is_empty()
    );
}

/// Before a finalize, a broker that reported a feature may come back without
/// it, which is what rolling one broker back looks like.
async fn a_rollback_before_finalize_is_admitted(store: &MetadataStore) {
    for (id, port) in [("broker-a", 7001), ("broker-b", 7002)] {
        store
            .register_node(with_features(node(id, port), &["x"]))
            .await
            .expect("register");
    }
    assert_eq!(
        store.supported_fleet_features().await.expect("supported"),
        names(&["x"])
    );
    let (rolled_back, enabled) = store
        .register_node_in_fleet(node("broker-b", 7002))
        .await
        .expect("a rollback before finalize is admitted");
    assert!(rolled_back.status.features.is_empty());
    assert!(enabled.is_empty(), "{enabled:?}");
    assert!(
        store
            .supported_fleet_features()
            .await
            .expect("supported")
            .is_empty()
    );
}

/// After a finalize, a node without the feature cannot join or come back,
/// even once every node that has it is gone: enabling is one-way.
async fn after_finalize_a_node_without_the_feature_is_refused(store: &MetadataStore) {
    for (id, port) in [("broker-a", 7001), ("broker-b", 7002)] {
        store
            .register_node(with_features(node(id, port), &["x"]))
            .await
            .expect("register");
    }
    assert_eq!(
        store.finalize_fleet_feature("x").await.expect("finalize"),
        names(&["x"])
    );
    assert_eq!(
        store.finalize_fleet_feature("x").await.expect("again"),
        names(&["x"]),
        "finalizing twice is a no-op"
    );

    let refused = store.register_node(node("broker-old", 7003)).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(message)) if message.contains("x")),
        "an old broker joined a fleet that has x enabled: {refused:?}"
    );
    let rolled_back = store.register_node(node("broker-b", 7002)).await;
    assert!(
        matches!(rolled_back, Err(StoreError::Conflict(_))),
        "{rolled_back:?}"
    );

    let (joined, enabled) = store
        .register_node_in_fleet(with_features(node("broker-c", 7004), &["x", "z"]))
        .await
        .expect("more than the fleet has is fine");
    assert_eq!(enabled, names(&["x"]), "registration answers with it");
    assert_eq!(joined.status.features, names(&["x", "z"]));

    for id in ["broker-a", "broker-b", "broker-c"] {
        store
            .set_node_lifecycle(id, NodeLifecycle::Down)
            .await
            .expect("down");
    }
    assert!(
        store.register_node(node("broker-old", 7003)).await.is_err(),
        "with nothing serving x is still enabled"
    );
    assert_eq!(
        store.enabled_fleet_features().await.expect("enabled"),
        names(&["x"])
    );
}
