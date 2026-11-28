//! Shard assignment behaviour every backend must satisfy.
//!
//! The replica-report cases live in `replica_reports` but run from here,
//! since they need this suite's catalog.
use std::sync::Arc;

use super::nodes::node;
use super::replica_reports;
use crate::model::{
    Cache, CacheKey, ConsistencyLevel, DeliveryGuarantee, MoveReason, Namespace, RetentionPolicy,
    ShardAssignment, ShardKey, ShardKind, ShardState, Stream, StreamKey, StreamKind,
    StreamPatchRequest, Tenant,
};
use crate::store::{AssignmentWrite, ControlPlaneStore, StoreError};

pub(super) const TENANT: &str = "shard-t";
pub(super) const NAMESPACE: &str = "shard-ns";
const STREAM: &str = "orders";
const SHARDS: u32 = 4;
/// Deliberately the stream's name, and deliberately a different shard count:
/// the two must be distinguished by kind and nothing else.
pub(super) const CACHE: &str = "orders";
const CACHE_SHARDS: u32 = 2;
const _: () = assert!(
    SHARDS > CACHE_SHARDS,
    "the cache must have fewer shards than the stream, or the bound test proves nothing",
);

tokio::task_local! {
    /// Which incarnation of the stream this run is on. A stream deleted
    /// before the fleet finalizes incarnations cannot be created again, so a
    /// case that deletes one moves the rest of the run to a new name.
    static STREAM_EPOCH: std::cell::Cell<u32>;
}

pub(crate) fn stream_name() -> String {
    match STREAM_EPOCH.try_with(std::cell::Cell::get) {
        Ok(epoch) if epoch > 0 => format!("{STREAM}-{epoch}"),
        _ => STREAM.to_string(),
    }
}

/// Moves a run on its own stream to a fresh name; the caller seeds it.
pub(crate) fn next_stream() {
    let _ = STREAM_EPOCH.try_with(|epoch| epoch.set(epoch.get() + 1));
}

/// Runs `cases` on streams named apart from the rest of the suite, whose
/// stream stays put when a case deletes the one it was on.
pub(crate) async fn on_streams_of_its_own<F: std::future::Future>(
    store: &dyn ControlPlaneStore,
    cases: F,
) -> F::Output {
    STREAM_EPOCH
        .scope(std::cell::Cell::new(1), async {
            seed(store).await;
            cases.await
        })
        .await
}

pub(crate) fn key(shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: stream_name(),
        shard,
        kind: ShardKind::Stream,
    }
}

pub(crate) fn assignment(shard: u32, leader: &str) -> ShardAssignment {
    ShardAssignment {
        key: key(shard),
        leader: leader.to_string(),
        replicas: Vec::new(),
        // Deliberately non-zero: the store owns this, and every test that checks
        // a generation is checking the store ignored what the caller sent.
        generation: 999,
        state: ShardState::Assigning,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    }
}

/// Build the tenant, namespace, stream, and two nodes every case needs.
pub(crate) async fn seed(store: &dyn ControlPlaneStore) {
    seed_with_replicas(store, 1).await;
}

/// [`seed`], with the stream at `replication_factor`.
pub(crate) async fn seed_with_replicas(store: &dyn ControlPlaneStore, replication_factor: u32) {
    let _ = store
        .create_tenant(Tenant {
            tenant_id: TENANT.to_string(),
            display_name: "Shards".to_string(),
        })
        .await;
    let _ = store
        .create_namespace(Namespace {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            display_name: "Shards".to_string(),
        })
        .await;
    let _ = store
        .create_stream(Stream {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            stream: stream_name(),
            kind: StreamKind::Stream,
            shards: SHARDS,
            replication_factor,
            retention: RetentionPolicy {
                max_age_seconds: None,
                max_size_bytes: None,
            },
            consistency: ConsistencyLevel::Leader,
            delivery: DeliveryGuarantee::AtMostOnce,
            durable: true,
            region: None,
            routing: Default::default(),
            incarnation: 0,
            mount: None,
        })
        .await;

    let _ = store
        .create_cache(Cache {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            cache: CACHE.to_string(),
            display_name: "Orders cache".to_string(),
            shards: CACHE_SHARDS,
            replication_factor: 1,
            consistency: crate::model::ConsistencyLevel::Leader,
            incarnation: 0,
        })
        .await;

    for (i, id) in ["broker-x", "broker-y"].iter().enumerate() {
        let _ = store.register_node(node(id, 7500 + i as u16)).await;
    }
}

/// The placement token now, for a write whose fencing is not what the case is
/// about.
pub(crate) async fn token(store: &dyn ControlPlaneStore) -> u64 {
    store.placement_token().await.expect("placement token")
}

pub(crate) async fn clear(store: &dyn ControlPlaneStore) {
    // A switched shard is removed only with its stream.
    let switched: std::collections::HashSet<StreamKey> = store
        .list_shard_assignments()
        .await
        .expect("list")
        .iter()
        .filter(|assignment| assignment.switched())
        .map(|assignment| StreamKey {
            tenant_id: assignment.key.tenant_id.clone(),
            namespace: assignment.key.namespace.clone(),
            stream: assignment.key.stream.clone(),
        })
        .collect();
    for stream in &switched {
        store
            .delete_stream(stream)
            .await
            .expect("delete the stream");
    }
    stop_deleted_groups(store).await;
    for assignment in store.list_shard_assignments().await.expect("list") {
        store
            .delete_shard_assignment(&assignment.key)
            .await
            .expect("delete");
    }
    if !switched.is_empty() {
        next_stream();
        seed(store).await;
    }
}

pub(crate) async fn run_shard_contract(store: Arc<dyn ControlPlaneStore>) {
    let store: &dyn ControlPlaneStore = store.as_ref();
    seed(store).await;

    an_assignment_is_readable(store).await;
    the_store_owns_the_generation(store).await;
    one_assignment_per_shard(store).await;
    a_shard_outside_the_stream_is_rejected(store).await;
    an_unknown_stream_is_rejected(store).await;
    an_unknown_node_is_rejected(store).await;
    an_unsupported_state_transition_is_rejected(store).await;
    assignments_can_be_listed_by_leader(store).await;
    missing_assignments_report_not_found(store).await;
    deleting_leaves_the_shard_unowned(store).await;
    a_node_leading_a_shard_cannot_be_deleted(store).await;
    a_node_replicating_a_shard_cannot_be_deleted(store).await;
    a_snapshot_and_the_changes_after_it_lose_nothing(store).await;
    a_cache_shard_and_a_stream_shard_of_the_same_name_coexist(store).await;
    a_cache_shard_is_bounded_by_the_cache_not_the_stream(store).await;
    an_unknown_cache_is_rejected(store).await;
    deleting_a_stream_or_cache_takes_its_shard_assignments_with_it(store).await;
    a_recreated_stream_is_announced_and_starts_past_the_deleted_one(store).await;
    a_cascading_delete_takes_shard_assignments_and_reports(store).await;
    replica_reports::a_replica_report_is_kept_and_read_back(store).await;
    replica_reports::a_report_from_a_superseded_leader_is_dropped(store).await;
    replica_reports::a_report_on_another_incarnation_is_refused_at_the_write(store).await;
    replica_reports::a_report_at_the_same_generation_is_an_update(store).await;
    replica_reports::a_report_behind_the_held_one_is_dropped(store).await;
    replica_reports::a_report_from_a_deposed_leader_is_refused(store).await;
    replica_reports::a_report_needs_an_assignment_and_goes_with_it(store).await;
    a_move_in_progress_is_persisted(store).await;
    a_replacement_in_progress_is_persisted(store).await;
    replica_reports::a_drained_report_is_kept(store).await;
    replica_reports::the_leader_offset_is_kept(store).await;
    replica_reports::halted_copies_are_kept_with_when_they_began(store).await;
    replica_reports::follower_storage_is_kept(store).await;
    replica_reports::a_give_up_is_kept(store).await;
    replica_reports::inherited_storage_is_kept(store).await;
    replica_reports::a_joint_start_is_kept(store).await;
    replica_reports::start_holders_are_kept(store).await;
    replica_reports::a_refusal_is_kept(store).await;
    replica_reports::a_deleted_node_leaves_no_report_stamp(store).await;
    a_conditional_write_lands_only_at_the_expected_generation(store).await;
    a_write_at_least_a_generation_lands_there_within_the_window(store).await;
    a_write_past_the_next_generation_names_the_one_it_replaced(store).await;
    the_assignment_before_the_current_one_is_listed(store).await;
    a_fence_planned_before_a_cut_over_is_refused_after_it(store).await;
    a_consistency_change_fences_placement(store).await;
    why_a_move_started_is_persisted(store).await;
    fence_storage_ids_are_persisted_until_the_next_write(store).await;
    member_storage_ids_are_persisted_until_the_next_write(store).await;
    learners_are_persisted_until_the_next_write(store).await;
    a_pending_set_is_persisted_until_the_next_write(store).await;
    pausing_moves_is_persisted(store).await;
    replica_reports::readmitted_copies_are_recorded_from_a_set_naming_them(store).await;
    every_broker_placed_in_the_epoch_stays_on_the_record(store).await;
    // Last: its writes would push other cases' changes out of the feed.
    super::switch::run_switch_contract(store).await;
}

fn cache_key(shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: CACHE.to_string(),
        shard,
        kind: ShardKind::Cache,
    }
}

fn cache_assignment(shard: u32, leader: &str) -> ShardAssignment {
    ShardAssignment {
        key: cache_key(shard),
        leader: leader.to_string(),
        replicas: Vec::new(),
        generation: 999,
        state: ShardState::Assigning,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    }
}

/// The collision the kind exists to prevent. Without it these two writes are
/// the same primary key, and the second silently takes the first's ownership --
/// so a client would be routed to a broker holding the wrong log entirely.
async fn a_cache_shard_and_a_stream_shard_of_the_same_name_coexist(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("stream shard");
    store
        .put_shard_assignment(cache_assignment(0, "broker-y"))
        .await
        .expect("cache shard");

    let stream_shard = store.get_shard_assignment(&key(0)).await.expect("stream");
    let cache_shard = store
        .get_shard_assignment(&cache_key(0))
        .await
        .expect("cache");

    assert_eq!(stream_shard.leader, "broker-x");
    assert_eq!(cache_shard.leader, "broker-y");
    assert_eq!(store.list_shard_assignments().await.expect("list").len(), 2);
}

/// The shard bound comes from whichever of the two the key names. Shard 3 is
/// inside the stream and outside the cache, so resolving the bound against the
/// wrong one would let this through.
async fn a_cache_shard_is_bounded_by_the_cache_not_the_stream(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(SHARDS - 1, "broker-x"))
        .await
        .expect("the stream has this shard");

    let err = store
        .put_shard_assignment(cache_assignment(SHARDS - 1, "broker-x"))
        .await
        .expect_err("the cache does not");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");
}

async fn an_unknown_cache_is_rejected(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let mut orphan = cache_assignment(0, "broker-x");
    orphan.key.stream = "no-such-cache".to_string();
    let err = store
        .put_shard_assignment(orphan)
        .await
        .expect_err("unknown cache");
    assert!(matches!(err, StoreError::NotFound(_)), "got {err:?}");
}

/// Cases needing an owned handle to share across tasks.
pub(crate) async fn run_shard_concurrency_contract(store: Arc<dyn ControlPlaneStore>) {
    seed(store.as_ref()).await;
    concurrent_writes_to_one_shard_serialise(Arc::clone(&store)).await;
    concurrent_conditional_writes_have_one_winner(store).await;
}

/// An assignment written while its stream is deleted and created again names
/// the incarnation of the stream it ended up attached to, or is gone with the
/// deleted one: never the old incarnation on an assignment of the new stream.
pub(crate) async fn an_assignment_racing_a_recreate_names_the_stream_it_landed_on(
    store: Arc<dyn ControlPlaneStore>,
) {
    const RACED: &str = "raced";
    let stream = |incarnation| Stream {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: RACED.to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: true,
        region: None,
        routing: Default::default(),
        incarnation,
        mount: None,
    };
    let key = StreamKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: RACED.to_string(),
    };
    let shard = ShardKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: RACED.to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    };
    let assignment = ShardAssignment {
        key: shard.clone(),
        leader: "broker-x".to_string(),
        replicas: Vec::new(),
        generation: 0,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    };
    store.create_stream(stream(1)).await.expect("create");
    for round in 0..50u64 {
        // The write starts first, so a backend that reads the stream and
        // then yields lets the recreate in between.
        let assign = {
            let store = Arc::clone(&store);
            let assignment = assignment.clone();
            tokio::spawn(async move {
                // Refused when the stream is gone at that moment, which is fine.
                let _ = store.put_shard_assignment(assignment).await;
            })
        };
        let recreate = {
            let store = Arc::clone(&store);
            let key = key.clone();
            tokio::spawn(async move {
                store.delete_stream(&key).await.expect("delete");
                stop_deleted_groups(store.as_ref()).await;
                store
                    .create_stream(stream(round + 2))
                    .await
                    .expect("create again");
            })
        };
        recreate.await.expect("recreate");
        assign.await.expect("assign");
        if let Ok(held) = store.get_shard_assignment(&shard).await {
            let current = store.get_stream(&key).await.expect("stream").incarnation;
            assert_eq!(
                held.incarnation, current,
                "round {round}: an assignment of the new stream names the old one"
            );
        }
    }
    store.delete_stream(&key).await.expect("clean up");
}

/// Deleting a node while an assignment to it is being written: either the
/// delete is refused or the write is, never both through. Both checks read
/// the other side's table, so without a lock between them each can pass on a
/// read the other is about to invalidate, leaving a shard led by a node that
/// no longer exists.
///
/// `rounds` is per backend: the window is narrow, so an in-process store
/// needs thousands to hit it, and a replicated one pays a commit per write.
pub(crate) async fn run_node_delete_race_contract(store: Arc<dyn ControlPlaneStore>, rounds: u16) {
    seed(store.as_ref()).await;
    for round in 0..rounds {
        clear(store.as_ref()).await;
        let node_id = format!("broker-race-{round}");
        store
            .register_node(node(&node_id, 9000 + round))
            .await
            .expect("register");

        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let deleter = {
            let (store, barrier, node_id) =
                (Arc::clone(&store), Arc::clone(&barrier), node_id.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                store.delete_node(&node_id).await
            })
        };
        let writer = {
            let (store, barrier, node_id) =
                (Arc::clone(&store), Arc::clone(&barrier), node_id.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                store.put_shard_assignment(assignment(0, &node_id)).await
            })
        };
        let deleted = deleter.await.expect("deleter").is_ok();
        let written = writer.await.expect("writer").is_ok();

        assert!(
            !(deleted && written),
            "round {round}: the node was deleted and an assignment to it written",
        );
        if written {
            let stored = store.get_shard_assignment(&key(0)).await.expect("get");
            assert!(
                store.get_node(&stored.leader).await.is_ok(),
                "round {round}: the stored assignment names a deleted node",
            );
        }
    }
    clear(store.as_ref()).await;
}

/// Placement instances racing on one shard, each writing against the
/// generation it read: exactly one lands, whether the shard existed or not.
async fn concurrent_conditional_writes_have_one_winner(store: Arc<dyn ControlPlaneStore>) {
    const WRITERS: u64 = 8;

    clear(store.as_ref()).await;
    let mut expected = None;
    for _ in 0..2 {
        let fence = token(store.as_ref()).await;
        let writers: Vec<_> = (0..WRITERS)
            .map(|i| {
                let store = Arc::clone(&store);
                tokio::spawn(async move {
                    let leader = if i % 2 == 0 { "broker-x" } else { "broker-y" };
                    store
                        .put_shard_assignment_if(assignment(0, leader), expected, fence)
                        .await
                        .expect("conditional put")
                })
            })
            .collect();
        let mut written = Vec::new();
        for writer in writers {
            if let AssignmentWrite::Written(assignment) = writer.await.expect("writer") {
                written.push(assignment);
            }
        }
        assert_eq!(written.len(), 1, "expecting {expected:?}: one writer wins");
        assert_eq!(
            store.get_shard_assignment(&key(0)).await.expect("get"),
            written[0],
            "the winner's write is what is stored",
        );
        expected = Some(written[0].generation);
    }
}

/// Two placement passes can write the same shard at once. Whatever order they
/// land in, the shard must end with one assignment, and the generation must
/// count every write rather than two writers both reading generation 0 and both
/// storing 1 -- which is how a broker gets told its current view is stale.
async fn concurrent_writes_to_one_shard_serialise(store: Arc<dyn ControlPlaneStore>) {
    const WRITERS: u64 = 8;

    clear(store.as_ref()).await;
    let base = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("initial")
        .generation;

    let writers: Vec<_> = (0..WRITERS)
        .map(|i| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                let leader = if i % 2 == 0 { "broker-x" } else { "broker-y" };
                store
                    .put_shard_assignment(assignment(0, leader))
                    .await
                    .expect("concurrent put")
                    .generation
            })
        })
        .collect();

    let mut generations = Vec::new();
    for writer in writers {
        generations.push(writer.await.expect("writer"));
    }
    generations.sort_unstable();

    assert_eq!(
        store.list_shard_assignments().await.expect("list").len(),
        1,
        "concurrent writes must not create a second assignment",
    );
    assert_eq!(
        generations,
        (base + 1..=base + WRITERS).collect::<Vec<_>>(),
        "every write must take a distinct, consecutive generation",
    );
    assert_eq!(
        store
            .get_shard_assignment(&key(0))
            .await
            .expect("get")
            .generation,
        base + WRITERS,
        "the stored generation must be the last one handed out",
    );
}

async fn an_assignment_is_readable(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let stored = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put");
    assert_eq!(stored.key, key(0));
    assert_eq!(stored.leader, "broker-x");
    assert_eq!(
        store.get_shard_assignment(&key(0)).await.expect("get"),
        stored
    );
    assert_eq!(
        store.list_shard_assignments().await.expect("list"),
        vec![stored]
    );
}

/// A broker reports against the generation it read. If a caller could choose
/// one, a stale report could be made to look current.
async fn the_store_owns_the_generation(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let first = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put");
    assert_ne!(first.generation, 999, "the caller's 999 must be ignored");

    let second = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put again");
    assert_eq!(
        second.generation,
        first.generation + 1,
        "every write moves the generation on"
    );
}

/// The invariant placement depends on: writing a shard replaces its assignment
/// rather than adding a second one.
async fn one_assignment_per_shard(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(1, "broker-x"))
        .await
        .expect("put");
    let mut moved = assignment(1, "broker-y");
    moved.state = ShardState::Assigning;
    store.put_shard_assignment(moved).await.expect("reassign");

    let all = store.list_shard_assignments().await.expect("list");
    assert_eq!(all.len(), 1, "one assignment per shard");
    assert_eq!(all[0].leader, "broker-y");
}

async fn a_shard_outside_the_stream_is_rejected(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let err = store
        .put_shard_assignment(assignment(SHARDS, "broker-x"))
        .await
        .expect_err("out of bounds");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");
    assert!(
        store
            .list_shard_assignments()
            .await
            .expect("list")
            .is_empty()
    );
}

async fn an_unknown_stream_is_rejected(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let mut orphan = assignment(0, "broker-x");
    orphan.key.stream = "no-such-stream".to_string();
    let err = store
        .put_shard_assignment(orphan)
        .await
        .expect_err("unknown stream");
    assert!(matches!(err, StoreError::NotFound(_)), "got {err:?}");
}

/// Checked in the store rather than by a foreign key, because the node
/// reference deliberately has none.
async fn an_unknown_node_is_rejected(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let err = store
        .put_shard_assignment(assignment(0, "broker-ghost"))
        .await
        .expect_err("unknown leader");
    assert!(matches!(err, StoreError::NotFound(_)), "got {err:?}");

    let mut with_ghost_replica = assignment(0, "broker-x");
    with_ghost_replica.replicas = vec!["broker-ghost".to_string()];
    let err = store
        .put_shard_assignment(with_ghost_replica)
        .await
        .expect_err("unknown replica");
    assert!(matches!(err, StoreError::NotFound(_)), "got {err:?}");
}

async fn an_unsupported_state_transition_is_rejected(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let first = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assigning");

    // Assigning -> Active is fine; Active -> Assigning is not a move.
    let mut active = assignment(0, "broker-x");
    active.state = ShardState::Active;
    store.put_shard_assignment(active).await.expect("active");
    let err = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect_err("bad transition");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");

    let unchanged = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(unchanged.state, ShardState::Active);
    assert_eq!(
        unchanged.generation,
        first.generation + 1,
        "a rejected write moves nothing"
    );
}

/// The steps of a planned move, as the store must carry them: the successor
/// survives a round trip, a drain at any serving state is accepted, and the
/// cut-over is a fresh `Assigning` naming the successor.
async fn a_move_in_progress_is_persisted(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let first = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assigning");

    let mut staged = assignment(0, "broker-x");
    staged.replicas = vec!["broker-y".to_string()];
    staged.successor = Some("broker-y".to_string());
    let written = store.put_shard_assignment(staged).await.expect("stage");
    assert_eq!(written.successor.as_deref(), Some("broker-y"));
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.successor.as_deref(), Some("broker-y"));

    let mut not_a_replica = read.clone();
    not_a_replica.successor = Some("broker-z".to_string());
    let err = store
        .put_shard_assignment(not_a_replica)
        .await
        .expect_err("a successor outside the replica set");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");

    let mut fenced = read.clone();
    fenced.state = ShardState::Draining;
    store.put_shard_assignment(fenced).await.expect("fence");

    let mut cut_over = assignment(0, "broker-y");
    cut_over.state = ShardState::Assigning;
    let written = store
        .put_shard_assignment(cut_over)
        .await
        .expect("cut over");
    assert_eq!(written.leader, "broker-y");
    assert_eq!(written.successor, None);
    assert_eq!(written.generation, first.generation + 3);
}

/// A follower being copied in, and when the move started, survive a round
/// trip; a joining follower must be one of the replicas.
async fn a_replacement_in_progress_is_persisted(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let mut replacing = assignment(0, "broker-x");
    replacing.replicas = vec!["broker-y".to_string()];
    replacing.joining = Some("broker-y".to_string());
    replacing.move_started_at_millis = Some(42_000);
    store
        .put_shard_assignment(replacing)
        .await
        .expect("replace");
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.joining.as_deref(), Some("broker-y"));
    assert_eq!(read.move_started_at_millis, Some(42_000));

    let mut not_a_replica = read.clone();
    not_a_replica.replicas = Vec::new();
    let err = store
        .put_shard_assignment(not_a_replica)
        .await
        .expect_err("a joining follower outside the replica set");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");

    let mut seated = read;
    seated.joining = None;
    seated.move_started_at_millis = None;
    let written = store.put_shard_assignment(seated).await.expect("seat");
    assert_eq!(written.joining, None);
    assert_eq!(written.move_started_at_millis, None);
}

/// Why a move started survives a round trip, and clearing it does too.
async fn why_a_move_started_is_persisted(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assigning");
    for reason in [
        MoveReason::Drain,
        MoveReason::Balance,
        MoveReason::Operator,
        MoveReason::Replace,
        MoveReason::Restore,
    ] {
        let mut staged = assignment(0, "broker-x");
        staged.replicas = vec!["broker-y".to_string()];
        staged.successor = Some("broker-y".to_string());
        staged.move_reason = Some(reason);
        let written = store.put_shard_assignment(staged).await.expect("stage");
        assert_eq!(written.move_reason, Some(reason));
        let read = store.get_shard_assignment(&key(0)).await.expect("get");
        assert_eq!(read.move_reason, Some(reason));
    }
    let undone = assignment(0, "broker-x");
    let written = store.put_shard_assignment(undone).await.expect("undo");
    assert_eq!(written.move_reason, None);
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.move_reason, None);
}

/// The members' registered identities are read back with the assignment, and
/// the next write that carries none leaves none behind.
async fn member_storage_ids_are_persisted_until_the_next_write(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let ids: std::collections::BTreeMap<String, String> = [
        ("broker-x".to_string(), "a".repeat(32)),
        ("broker-y".to_string(), "b".repeat(32)),
    ]
    .into();
    let mut placed = assignment(0, "broker-x");
    placed.replicas = vec!["broker-y".to_string()];
    placed.member_storage_ids = ids.clone();
    let written = store.put_shard_assignment(placed).await.expect("place");
    assert_eq!(written.member_storage_ids, ids);
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.member_storage_ids, ids);
    let listed = store.list_shard_assignments().await.expect("list");
    assert_eq!(listed[0].member_storage_ids, ids);

    let next = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("next write");
    assert!(next.member_storage_ids.is_empty());
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert!(read.member_storage_ids.is_empty());
}

/// The members held as learners are read back with the assignment, and the
/// next write that carries none leaves none behind.
async fn learners_are_persisted_until_the_next_write(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let learners: std::collections::BTreeSet<String> = ["broker-y".to_string()].into();
    let mut placed = assignment(0, "broker-x");
    placed.replicas = vec!["broker-y".to_string()];
    placed.learners = learners.clone();
    let written = store.put_shard_assignment(placed).await.expect("place");
    assert_eq!(written.learners, learners);
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.learners, learners);
    let listed = store.list_shard_assignments().await.expect("list");
    assert_eq!(listed[0].learners, learners);

    let next = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("next write");
    assert!(next.learners.is_empty());
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert!(read.learners.is_empty());
}

/// The record of brokers placed in the epoch starts with the first
/// assignment, takes every broker a write names before anything acts on the
/// set, and keeps a broker a later write removed: the trace of the model's
/// `FelixRaftReformStaleMembershipTwoMovesForgotten.cfg`. A caller's own
/// record is ignored, and a shard assigned again starts a new one.
async fn every_broker_placed_in_the_epoch_stays_on_the_record(store: &dyn ControlPlaneStore) {
    clear(store).await;
    for (id, port) in [("broker-z", 7502), ("broker-w", 7503)] {
        store.register_node(node(id, port)).await.expect("register");
    }
    let names = |names: &[&str]| -> std::collections::BTreeSet<String> {
        names.iter().map(|name| format!("broker-{name}")).collect()
    };
    let write = |leader: &str, replicas: &[&str], joining: Option<&str>| {
        let mut next = assignment(0, &format!("broker-{leader}"));
        next.replicas = replicas.iter().map(|r| format!("broker-{r}")).collect();
        next.joining = joining.map(|j| format!("broker-{j}"));
        next.placed = Some(crate::model::PlacedInEpoch {
            epoch: 7,
            brokers: names(&["caller"]),
        });
        next
    };
    let put = |next: ShardAssignment, expected: Option<u64>| async move {
        match store
            .put_shard_assignment_if(next, expected, token(store).await)
            .await
            .expect("write")
        {
            AssignmentWrite::Written(written) => written,
            other => panic!("not written: {other:?}"),
        }
    };
    let record = |written: &ShardAssignment| {
        let placed = written.placed.clone().expect("a record");
        assert_eq!(placed.epoch, 0);
        placed.brokers
    };

    let first = put(write("x", &["y", "z"], None), None).await;
    assert_eq!(record(&first), names(&["x", "y", "z"]));
    let adding_w = put(
        write("x", &["y", "z", "w"], Some("w")),
        Some(first.generation),
    )
    .await;
    assert_eq!(record(&adding_w), names(&["w", "x", "y", "z"]));
    let without_z = put(write("x", &["y", "w"], None), Some(adding_w.generation)).await;
    let adding_z = put(
        write("x", &["y", "w", "z"], Some("z")),
        Some(without_z.generation),
    )
    .await;
    let back = put(write("x", &["y", "z"], None), Some(adding_z.generation)).await;
    assert_eq!(record(&back), names(&["w", "x", "y", "z"]));
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(record(&read), names(&["w", "x", "y", "z"]));
    let snapshot = store.shard_assignment_snapshot().await.expect("snapshot");
    assert_eq!(record(&snapshot.items[0]), names(&["w", "x", "y", "z"]));

    clear(store).await;
    let again = put(write("y", &[], None), None).await;
    assert_eq!(record(&again), names(&["y"]));

    clear(store).await;
    for id in ["broker-z", "broker-w"] {
        store.delete_node(id).await.expect("delete");
    }
}

/// The identities a promotion's assignment names are read back with it, and
/// the next write that carries none leaves none behind.
async fn fence_storage_ids_are_persisted_until_the_next_write(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let ids: std::collections::BTreeMap<String, String> =
        [("broker-y".to_string(), "b".repeat(32))].into();
    let mut promoted = assignment(0, "broker-x");
    promoted.replicas = vec!["broker-y".to_string()];
    promoted.fence_storage_ids = ids.clone();
    let written = store.put_shard_assignment(promoted).await.expect("promote");
    assert_eq!(written.fence_storage_ids, ids);
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.fence_storage_ids, ids);
    let listed = store.list_shard_assignments().await.expect("list");
    assert_eq!(listed[0].fence_storage_ids, ids);

    let next = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("next write");
    assert!(next.fence_storage_ids.is_empty());
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert!(read.fence_storage_ids.is_empty());
}

/// A cut-over's pending set is read back with its assignment, through the
/// snapshot and the change feed too, and the next write that carries none
/// leaves none behind. One naming an unknown node, or the set it would
/// replace, is refused.
async fn a_pending_set_is_persisted_until_the_next_write(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let current = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assign");
    let pending = crate::model::PendingSet {
        replicas: vec!["broker-y".to_string()],
        generation: current.generation + 1,
    };
    let since = store
        .shard_assignment_snapshot()
        .await
        .expect("snapshot")
        .next_seq;
    let written = store
        .put_shard_assignment(ShardAssignment {
            pending_set: Some(pending.clone()),
            ..assignment(0, "broker-x")
        })
        .await
        .expect("cut over");
    assert_eq!(written.pending_set.as_ref(), Some(&pending));
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.pending_set.as_ref(), Some(&pending));
    assert!(read.replicas.is_empty(), "the set stays the old one");
    let listed = store.list_shard_assignments().await.expect("list");
    assert_eq!(listed[0].pending_set.as_ref(), Some(&pending));
    let snapshot = store.shard_assignment_snapshot().await.expect("snapshot");
    assert_eq!(snapshot.items[0].pending_set.as_ref(), Some(&pending));
    let changes = store
        .shard_assignment_changes(since)
        .await
        .expect("changes");
    let changed = changes
        .items
        .last()
        .and_then(|change| change.assignment.as_ref())
        .expect("the change");
    assert_eq!(changed.pending_set.as_ref(), Some(&pending));

    let unknown = store
        .put_shard_assignment(ShardAssignment {
            pending_set: Some(crate::model::PendingSet {
                replicas: vec!["broker-nobody".to_string()],
                generation: 1,
            }),
            ..assignment(0, "broker-x")
        })
        .await;
    assert!(
        matches!(unknown, Err(StoreError::NotFound(_))),
        "{unknown:?}"
    );
    let same = store
        .put_shard_assignment(ShardAssignment {
            pending_set: Some(crate::model::PendingSet {
                replicas: Vec::new(),
                generation: 1,
            }),
            ..assignment(0, "broker-x")
        })
        .await;
    assert!(matches!(same, Err(StoreError::Conflict(_))), "{same:?}");
    // A set the write starts must name the generation the write lands at.
    let skipped = store
        .put_shard_assignment(ShardAssignment {
            pending_set: Some(crate::model::PendingSet {
                replicas: vec!["broker-y".to_string()],
                generation: written.generation + 5,
            }),
            ..assignment(0, "broker-x")
        })
        .await;
    assert!(
        matches!(skipped, Err(StoreError::Conflict(_))),
        "a pending set for another generation was stored: {skipped:?}"
    );
    let held = store.delete_node("broker-y").await;
    assert!(
        matches!(held, Err(StoreError::Conflict(_))),
        "a node in a pending set was deleted: {held:?}"
    );

    let taken = store
        .put_shard_assignment(ShardAssignment {
            replicas: pending.replicas.clone(),
            ..assignment(0, "broker-x")
        })
        .await
        .expect("take the set");
    assert_eq!(taken.pending_set, None);
    let read = store.get_shard_assignment(&key(0)).await.expect("get");
    assert_eq!(read.pending_set, None);
    assert_eq!(read.replicas, pending.replicas);
}

/// Moves start unpaused, and pausing and resuming are read back by the next
/// reader, repeated or not.
async fn pausing_moves_is_persisted(store: &dyn ControlPlaneStore) {
    assert!(
        !store.moves_paused().await.expect("read"),
        "starts unpaused"
    );
    store.set_moves_paused(true).await.expect("pause");
    assert!(store.moves_paused().await.expect("read"));
    store.set_moves_paused(true).await.expect("pause again");
    assert!(store.moves_paused().await.expect("read"));
    store.set_moves_paused(false).await.expect("resume");
    assert!(!store.moves_paused().await.expect("read"));
}

/// A placement write with a floor lands on it when it is above the next
/// generation, and on the next one otherwise; a floor past the election
/// window is refused, writing nothing (#1951).
async fn a_write_at_least_a_generation_lands_there_within_the_window(
    store: &dyn ControlPlaneStore,
) {
    clear(store).await;
    let write = |expected: Option<u64>, at_least: u64| async move {
        store
            .put_shard_assignment_at_least(
                assignment(0, "broker-x"),
                expected,
                token(store).await,
                at_least,
            )
            .await
    };
    let Ok(AssignmentWrite::Written(first)) = write(None, 0).await else {
        panic!("a first write lands");
    };
    let at = first.generation;

    let Ok(AssignmentWrite::Written(above)) = write(Some(at), at + 3).await else {
        panic!("a floor in the window lands");
    };
    assert_eq!(above.generation, at + 3);
    let Ok(AssignmentWrite::Written(next)) = write(Some(at + 3), at + 2).await else {
        panic!("a floor below the next generation lands on the next");
    };
    assert_eq!(next.generation, at + 4);
    let past = write(
        Some(at + 4),
        at + 6 + crate::model::ELECTION_GENERATION_WINDOW,
    )
    .await;
    assert!(matches!(past, Err(StoreError::Conflict(_))), "{past:?}");
    assert_eq!(
        store
            .get_shard_assignment(&key(0))
            .await
            .expect("read")
            .generation,
        at + 4,
        "a refused floor wrote nothing"
    );
}

/// A placement write that lands past the next generation names the one it
/// replaced, in the store, the snapshot and the change feed, so a broker can
/// take that assignment's set as the one right before it (#2024). The store
/// decides it: a value the caller passes, or one copied forward from the
/// assignment being replaced, is not kept.
async fn a_write_past_the_next_generation_names_the_one_it_replaced(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let write = |expected: Option<u64>, at_least: u64, previous: Option<u64>| async move {
        store
            .put_shard_assignment_at_least(
                ShardAssignment {
                    previous_generation: previous,
                    ..assignment(0, "broker-x")
                },
                expected,
                token(store).await,
                at_least,
            )
            .await
    };
    let Ok(AssignmentWrite::Written(first)) = write(None, 0, Some(7)).await else {
        panic!("a first write lands");
    };
    assert_eq!(first.previous_generation, None, "nothing came before it");
    let at = first.generation;

    let Ok(AssignmentWrite::Written(next)) = write(Some(at), 0, Some(at)).await else {
        panic!("a write at the next generation lands");
    };
    assert_eq!(next.previous_generation, None, "one step needs no name");

    let Ok(AssignmentWrite::Written(above)) = write(Some(at + 1), at + 3, None).await else {
        panic!("a floor in the window lands");
    };
    assert_eq!(above.generation, at + 3);
    assert_eq!(above.previous_generation, Some(at + 1));
    assert_eq!(
        store
            .get_shard_assignment(&key(0))
            .await
            .expect("read")
            .previous_generation,
        Some(at + 1),
    );
    let snapshot = store.shard_assignment_snapshot().await.expect("snapshot");
    assert_eq!(
        snapshot
            .items
            .iter()
            .find(|item| item.key == key(0))
            .and_then(|item| item.previous_generation),
        Some(at + 1),
    );
    let changes = store.shard_assignment_changes(0).await.expect("changes");
    assert_eq!(
        changes
            .items
            .iter()
            .filter_map(|change| change.assignment.as_ref())
            .find(|written| written.generation == at + 3)
            .and_then(|written| written.previous_generation),
        Some(at + 1),
    );

    let Ok(AssignmentWrite::Written(after)) =
        write(Some(at + 3), 0, above.previous_generation).await
    else {
        panic!("the next write lands");
    };
    assert_eq!(after.previous_generation, None, "not copied forward");
}

/// The change log's assignment right before each current one is listed, so a
/// snapshot can carry the set a reseeded broker's fence leaves (#2024). A
/// shard with one write lists nothing, and neither does one whose change
/// before was an unassignment.
async fn the_assignment_before_the_current_one_is_listed(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let previous = || async {
        store
            .previous_shard_assignments()
            .await
            .expect("previous")
            .into_iter()
            .filter(|before| before.key == key(0))
            .map(|before| (before.leader, before.generation))
            .collect::<Vec<_>>()
    };
    let written = |leader: &'static str| async move {
        store
            .put_shard_assignment(assignment(0, leader))
            .await
            .expect("write")
    };
    let first = written("broker-x").await;
    assert_eq!(previous().await, Vec::new(), "nothing before a first write");
    written("broker-y").await;
    assert_eq!(
        previous().await,
        vec![("broker-x".to_string(), first.generation)]
    );
    let second = written("broker-x").await;
    assert_eq!(
        previous().await,
        vec![("broker-y".to_string(), second.generation - 1)]
    );

    store
        .delete_shard_assignment(&key(0))
        .await
        .expect("delete");
    written("broker-x").await;
    assert_eq!(previous().await, Vec::new(), "an unassignment came before");
}

/// A conditional write lands only over the generation it names, or where
/// there is no assignment when it names none; anything else writes nothing
/// and publishes nothing.
async fn a_conditional_write_lands_only_at_the_expected_generation(store: &dyn ControlPlaneStore) {
    clear(store).await;

    let first = store
        .put_shard_assignment_if(assignment(0, "broker-x"), None, token(store).await)
        .await
        .expect("create");
    let AssignmentWrite::Written(first) = first else {
        panic!("a write expecting no assignment lands on an empty shard: {first:?}");
    };
    // The change seq, not 0: see `model::first_generation`.
    let at = first.generation;
    let seq = store
        .shard_assignment_snapshot()
        .await
        .expect("snapshot")
        .next_seq;

    assert_eq!(
        store
            .put_shard_assignment_if(assignment(0, "broker-y"), None, token(store).await)
            .await
            .expect("create again"),
        AssignmentWrite::Stale { current: Some(at) },
    );
    assert_eq!(
        store
            .put_shard_assignment_if(assignment(0, "broker-y"), Some(at + 7), token(store).await)
            .await
            .expect("wrong generation"),
        AssignmentWrite::Stale { current: Some(at) },
    );
    assert_eq!(
        store
            .put_shard_assignment_if(assignment(1, "broker-y"), Some(at), token(store).await)
            .await
            .expect("no assignment"),
        AssignmentWrite::Stale { current: None },
    );
    assert!(matches!(
        store.get_shard_assignment(&key(1)).await,
        Err(StoreError::NotFound(_))
    ));
    assert_eq!(
        store.get_shard_assignment(&key(0)).await.expect("get"),
        first,
        "a stale write leaves the assignment alone",
    );
    assert_eq!(
        store
            .shard_assignment_snapshot()
            .await
            .expect("snapshot")
            .next_seq,
        seq,
        "a stale write publishes no change",
    );

    let second = store
        .put_shard_assignment_if(assignment(0, "broker-y"), Some(at), token(store).await)
        .await
        .expect("update");
    let AssignmentWrite::Written(second) = second else {
        panic!("a write at the current generation lands: {second:?}");
    };
    assert_eq!(second.generation, at + 1);
    assert_eq!(second.leader, "broker-y");

    // Stale is reported ahead of an invalid transition: the caller planned
    // from an old state, and the transition is judged against a newer one.
    let mut draining = second.clone();
    draining.state = ShardState::Draining;
    store
        .put_shard_assignment_if(draining, Some(at + 1), token(store).await)
        .await
        .expect("drain");
    let mut active = second;
    active.state = ShardState::Active;
    assert_eq!(
        store
            .put_shard_assignment_if(active, Some(at + 1), token(store).await)
            .await
            .expect("stale and disallowed"),
        AssignmentWrite::Stale {
            current: Some(at + 2)
        },
    );
}

/// The race placement's conditional writes exist for: two instances plan a
/// fence from the same read, one fences and then cuts over, and the other's
/// fence arrives last. Unconditionally it would hand the shard back to the
/// old leader after the new one may have acknowledged writes.
async fn a_fence_planned_before_a_cut_over_is_refused_after_it(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assigning");
    let mut staged = assignment(0, "broker-x");
    staged.replicas = vec!["broker-y".to_string()];
    staged.successor = Some("broker-y".to_string());
    let read = store.put_shard_assignment(staged).await.expect("stage");

    let mut fence = read.clone();
    fence.state = ShardState::Draining;
    let fenced = store
        .put_shard_assignment_if(fence.clone(), Some(read.generation), token(store).await)
        .await
        .expect("fence");
    let AssignmentWrite::Written(fenced) = fenced else {
        panic!("the first fence lands: {fenced:?}");
    };
    let cut_over = store
        .put_shard_assignment_if(
            assignment(0, "broker-y"),
            Some(fenced.generation),
            token(store).await,
        )
        .await
        .expect("cut over");
    let AssignmentWrite::Written(cut_over) = cut_over else {
        panic!("the cut-over lands: {cut_over:?}");
    };

    assert_eq!(
        store
            .put_shard_assignment_if(fence, Some(read.generation), token(store).await)
            .await
            .expect("late fence"),
        AssignmentWrite::Stale {
            current: Some(cut_over.generation)
        },
    );
    assert_eq!(
        store.get_shard_assignment(&key(0)).await.expect("get"),
        cut_over
    );
}

/// Placement decides from a stream's consistency and durability whether a
/// leader its followers cannot reach may be replaced before its lease lapses.
/// A pass that read them before a change must not write after it: a
/// `Quorum` stream lowered to `Leader` serves on its lease while the pass
/// promotes on its followers' word (#1253), and one raised to `Quorum` acks
/// by a majority the pass may not keep. Other changes leave the token alone.
async fn a_consistency_change_fences_placement(store: &dyn ControlPlaneStore) {
    clear(store).await;
    let read = store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("assign");
    let stream_key = StreamKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: stream_name(),
    };
    let patch = |consistency: Option<ConsistencyLevel>, durable: Option<bool>| StreamPatchRequest {
        retention: None,
        consistency,
        delivery: None,
        durable,
        mount: None,
    };
    let unchanged = [
        patch(None, None),
        patch(Some(ConsistencyLevel::Leader), None),
        patch(None, Some(true)),
    ];
    for unchanged in unchanged {
        let before = token(store).await;
        store
            .patch_stream(&stream_key, unchanged.clone())
            .await
            .expect("patch");
        assert_eq!(token(store).await, before, "{unchanged:?}");
    }
    let changes = [
        patch(Some(ConsistencyLevel::Quorum), None),
        patch(Some(ConsistencyLevel::Leader), None),
        patch(None, Some(false)),
        patch(None, Some(true)),
    ];
    for change in changes {
        let fence = token(store).await;
        store
            .patch_stream(&stream_key, change.clone())
            .await
            .expect("patch");
        let mut promoted = read.clone();
        promoted.leader = "broker-y".to_string();
        let write = store
            .put_shard_assignment_if(promoted, Some(read.generation), fence)
            .await
            .expect("write");
        assert!(
            matches!(write, AssignmentWrite::Fenced { .. }),
            "{change:?}: {write:?}"
        );
    }
    assert_eq!(
        store.get_shard_assignment(&key(0)).await.expect("get"),
        read
    );
}

/// The question placement asks when a node fails or is drained.
async fn assignments_can_be_listed_by_leader(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put");
    store
        .put_shard_assignment(assignment(1, "broker-y"))
        .await
        .expect("put");
    store
        .put_shard_assignment(assignment(2, "broker-x"))
        .await
        .expect("put");

    let owned = store
        .list_shard_assignments_for_node("broker-x")
        .await
        .expect("by node");
    assert_eq!(
        owned.iter().map(|a| a.key.shard).collect::<Vec<_>>(),
        vec![0, 2],
    );
    assert!(
        store
            .list_shard_assignments_for_node("broker-ghost")
            .await
            .expect("by node")
            .is_empty()
    );
}

async fn missing_assignments_report_not_found(store: &dyn ControlPlaneStore) {
    clear(store).await;
    assert!(matches!(
        store.get_shard_assignment(&key(3)).await.expect_err("get"),
        StoreError::NotFound(_)
    ));
    assert!(matches!(
        store
            .delete_shard_assignment(&key(3))
            .await
            .expect_err("delete"),
        StoreError::NotFound(_)
    ));
}

async fn deleting_leaves_the_shard_unowned(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put");
    let since = store
        .shard_assignment_snapshot()
        .await
        .expect("snapshot")
        .next_seq;

    store
        .delete_shard_assignment(&key(0))
        .await
        .expect("delete");

    assert!(store.get_shard_assignment(&key(0)).await.is_err());
    let changes = store
        .shard_assignment_changes(since)
        .await
        .expect("changes");
    assert_eq!(changes.items.len(), 1);
    assert!(
        changes.items[0].assignment.is_none(),
        "an unassignment carries no body",
    );
}

/// A replica is as much a reference as a leader: an assignment naming a
/// deleted replica could never be rewritten unchanged, since every write
/// checks its nodes exist.
async fn a_node_replicating_a_shard_cannot_be_deleted(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(ShardAssignment {
            replicas: vec!["broker-y".to_string()],
            ..assignment(0, "broker-x")
        })
        .await
        .expect("put");
    let err = store
        .delete_node("broker-y")
        .await
        .expect_err("should refuse");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");
    clear(store).await;
}

/// Cascading would delete the only record of where that shard's data lives.
async fn a_node_leading_a_shard_cannot_be_deleted(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put");

    let err = store
        .delete_node("broker-x")
        .await
        .expect_err("should refuse");
    assert!(matches!(err, StoreError::Conflict(_)), "got {err:?}");
    assert!(
        store.get_node("broker-x").await.is_ok(),
        "node must survive"
    );

    // Reassigning frees it.
    store
        .delete_shard_assignment(&key(0))
        .await
        .expect("delete");
    assert!(store.delete_node("broker-x").await.is_ok());
    store
        .register_node(node("broker-x", 7500))
        .await
        .expect("re-register for later cases");
}

async fn a_snapshot_and_the_changes_after_it_lose_nothing(store: &dyn ControlPlaneStore) {
    clear(store).await;
    store
        .put_shard_assignment(assignment(0, "broker-x"))
        .await
        .expect("put");

    let snapshot = store.shard_assignment_snapshot().await.expect("snapshot");
    assert_eq!(snapshot.items.len(), 1);

    store
        .put_shard_assignment(assignment(1, "broker-y"))
        .await
        .expect("put");
    store
        .delete_shard_assignment(&key(0))
        .await
        .expect("delete");

    let mut reconstructed: std::collections::BTreeMap<(String, u32), ShardAssignment> = snapshot
        .items
        .into_iter()
        .map(|a| ((a.key.stream.clone(), a.key.shard), a))
        .collect();
    for change in store
        .shard_assignment_changes(snapshot.next_seq)
        .await
        .expect("changes")
        .items
    {
        let id = (change.key.stream.clone(), change.key.shard);
        match change.assignment {
            Some(assignment) => {
                reconstructed.insert(id, assignment);
            }
            None => {
                reconstructed.remove(&id);
            }
        }
    }

    let actual: std::collections::BTreeMap<(String, u32), ShardAssignment> = store
        .list_shard_assignments()
        .await
        .expect("list")
        .into_iter()
        .map(|a| ((a.key.stream.clone(), a.key.shard), a))
        .collect();
    assert_eq!(reconstructed, actual);
}

/// Deleting a stream or a cache must not leave its shards owned.
///
/// A store that kept the rows would leave placement chasing ghosts of shards
/// that no longer exist.
///
/// Uses names of its own rather than the shared fixtures, because the cases
/// after it still need those to exist.
/// A stream deleted and created again under its name, without incarnations
/// (#1435). The delete puts an unassignment on the shard change log, which
/// is what a broker follows, and the new stream's first generation is past
/// every generation of the deleted one, whose logs the brokers keep.
async fn a_recreated_stream_is_announced_and_starts_past_the_deleted_one(
    store: &dyn ControlPlaneStore,
) {
    const RENEWED: &str = "renewed";
    let stream = Stream {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: RENEWED.to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: true,
        region: None,
        routing: Default::default(),
        incarnation: 0,
        mount: None,
    };
    let stream_key = StreamKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: RENEWED.to_string(),
    };
    let shard = ShardAssignment {
        key: ShardKey {
            stream: RENEWED.to_string(),
            ..key(0)
        },
        ..assignment(0, "broker-x")
    };

    let created = store.create_stream(stream.clone()).await.expect("create");
    store
        .put_shard_assignment(shard.clone())
        .await
        .expect("place");
    store
        .put_shard_assignment(shard.clone())
        .await
        .expect("move");
    let moved = store
        .put_shard_assignment(shard.clone())
        .await
        .expect("move again");
    let since = store
        .shard_assignment_snapshot()
        .await
        .expect("snapshot")
        .next_seq;

    store.delete_stream(&stream_key).await.expect("delete");
    let changes = store
        .shard_assignment_changes(since)
        .await
        .expect("changes")
        .items;
    assert!(
        changes
            .iter()
            .any(|change| change.key == shard.key && change.assignment.is_none()),
        "the delete must unassign the shard on the change log: {changes:?}",
    );

    let again = store.create_stream(stream).await;
    if created.incarnation == 0 {
        // Before the finalize the name is not created again at all (#1447).
        assert!(
            matches!(&again, Err(StoreError::Conflict(message)) if message.contains("stream_incarnations")),
            "a deleted name was created again before the finalize: {again:?}",
        );
        return;
    }
    again.expect("create again");
    let renewed = store
        .put_shard_assignment(shard)
        .await
        .expect("place again");
    assert!(
        renewed.generation > moved.generation,
        "a recreated shard started at {} below the deleted one's {}",
        renewed.generation,
        moved.generation,
    );
    store.delete_stream(&stream_key).await.expect("clean up");
}

async fn deleting_a_stream_or_cache_takes_its_shard_assignments_with_it(
    store: &dyn ControlPlaneStore,
) {
    const DOOMED: &str = "doomed";

    let stream_key = StreamKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: DOOMED.to_string(),
    };
    let cache_key = CacheKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        cache: DOOMED.to_string(),
    };

    store
        .create_stream(Stream {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            stream: DOOMED.to_string(),
            kind: StreamKind::Stream,
            shards: 2,
            replication_factor: 1,
            retention: RetentionPolicy {
                max_age_seconds: None,
                max_size_bytes: None,
            },
            consistency: ConsistencyLevel::Leader,
            delivery: DeliveryGuarantee::AtMostOnce,
            durable: true,
            region: None,
            routing: Default::default(),
            incarnation: 0,
            mount: None,
        })
        .await
        .expect("create the stream to delete");
    store
        .create_cache(Cache {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            cache: DOOMED.to_string(),
            display_name: "Doomed".to_string(),
            shards: 2,
            replication_factor: 1,
            consistency: crate::model::ConsistencyLevel::Leader,
            incarnation: 0,
        })
        .await
        .expect("create the cache to delete");

    let doomed = |shard: u32, kind: ShardKind| ShardAssignment {
        key: ShardKey {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            stream: DOOMED.to_string(),
            shard,
            kind,
        },
        leader: "broker-x".to_string(),
        replicas: Vec::new(),
        generation: 0,
        state: ShardState::Assigning,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    };
    for shard in 0..2 {
        store
            .put_shard_assignment(doomed(shard, ShardKind::Stream))
            .await
            .expect("assign a stream shard");
        store
            .put_shard_assignment(doomed(shard, ShardKind::Cache))
            .await
            .expect("assign a cache shard");
    }

    let owned = |assignments: &[ShardAssignment], kind: ShardKind| -> usize {
        assignments
            .iter()
            .filter(|a| a.key.stream == DOOMED && a.key.kind == kind)
            .count()
    };
    let before = store.list_shard_assignments().await.expect("list");
    assert_eq!(owned(&before, ShardKind::Stream), 2);
    assert_eq!(owned(&before, ShardKind::Cache), 2);
    let doomed_report = crate::model::ReplicaReport {
        inherited_storage: Default::default(),
        given_up: false,
        counter_offsets: Default::default(),
        stream_incarnation: None,
        by_round: false,
        leader_incarnation: None,
        key: doomed(0, ShardKind::Stream).key,
        generation: before
            .iter()
            .find(|a| a.key == doomed(0, ShardKind::Stream).key)
            .expect("assigned")
            .generation,
        caught_up: ["broker-y".to_string()].into_iter().collect(),
        offsets: [("broker-y".to_string(), 10)].into_iter().collect(),
        reported_at_millis: 7_000,
        drained: false,
        leader_offset: Some(10),
        halted: Default::default(),
        leader: None,
        node_incarnations: Default::default(),
        follower_storage: Default::default(),
        joint_start_acked: None,
        refused: None,
        holds_start: Default::default(),
    };
    store
        .record_replica_report(doomed_report.clone(), "broker-x")
        .await
        .expect("report");

    store
        .delete_stream(&stream_key)
        .await
        .expect("delete the stream");
    // A stream created again at the same generation (after a restore rewinds
    // the change seq) would otherwise inherit the old log's report.
    assert!(
        !store
            .list_replica_reports()
            .await
            .expect("reports")
            .iter()
            .any(|report| report.key == doomed_report.key),
        "the deleted stream's replica report outlived its assignments",
    );
    let after_stream = store.list_shard_assignments().await.expect("list");
    assert_eq!(
        owned(&after_stream, ShardKind::Stream),
        0,
        "the deleted stream's shards are still owned, so placement is chasing \
         a stream that no longer exists",
    );
    assert_eq!(
        owned(&after_stream, ShardKind::Cache),
        2,
        "deleting the stream took the same-named cache's shards with it; the \
         two are distinguished by kind and nothing else",
    );

    store
        .delete_cache(&cache_key)
        .await
        .expect("delete the cache");
    let after_cache = store.list_shard_assignments().await.expect("list");
    assert_eq!(
        owned(&after_cache, ShardKind::Cache),
        0,
        "the deleted cache's shards are still owned",
    );
}

/// A namespace or tenant delete takes its streams' and caches' assignments and
/// reports, as a stream delete does. Left
/// behind, a stream created again under the name would be "updated" from the
/// deleted one's assignment, and its first report weighed against the old log's.
async fn a_cascading_delete_takes_shard_assignments_and_reports(store: &dyn ControlPlaneStore) {
    const NAME: &str = "cascaded";

    async fn fill(store: &dyn ControlPlaneStore, tenant: &str, namespace: &str) -> Vec<ShardKey> {
        let _ = store
            .create_tenant(Tenant {
                tenant_id: tenant.to_string(),
                display_name: "Cascade".to_string(),
            })
            .await;
        store
            .create_namespace(Namespace {
                tenant_id: tenant.to_string(),
                namespace: namespace.to_string(),
                display_name: "Cascade".to_string(),
            })
            .await
            .expect("namespace");
        store
            .create_stream(Stream {
                tenant_id: tenant.to_string(),
                namespace: namespace.to_string(),
                stream: NAME.to_string(),
                kind: StreamKind::Stream,
                shards: 1,
                replication_factor: 1,
                retention: RetentionPolicy {
                    max_age_seconds: None,
                    max_size_bytes: None,
                },
                consistency: ConsistencyLevel::Leader,
                delivery: DeliveryGuarantee::AtMostOnce,
                durable: true,
                region: None,
                routing: Default::default(),
                incarnation: 0,
                mount: None,
            })
            .await
            .expect("stream");
        store
            .create_cache(Cache {
                tenant_id: tenant.to_string(),
                namespace: namespace.to_string(),
                cache: NAME.to_string(),
                display_name: "Cascade".to_string(),
                shards: 1,
                replication_factor: 1,
                consistency: ConsistencyLevel::Leader,
                incarnation: 0,
            })
            .await
            .expect("cache");
        let mut keys = Vec::new();
        for kind in [ShardKind::Stream, ShardKind::Cache] {
            let key = ShardKey {
                tenant_id: tenant.to_string(),
                namespace: namespace.to_string(),
                stream: NAME.to_string(),
                shard: 0,
                kind,
            };
            let stored = store
                .put_shard_assignment(ShardAssignment {
                    key: key.clone(),
                    ..assignment(0, "broker-x")
                })
                .await
                .expect("assign");
            store
                .record_replica_report(
                    crate::model::ReplicaReport {
                        inherited_storage: Default::default(),
                        given_up: false,
                        key: key.clone(),
                        generation: stored.generation,
                        caught_up: Default::default(),
                        offsets: Default::default(),
                        reported_at_millis: 7_000,
                        drained: false,
                        leader_offset: Some(10),
                        halted: Default::default(),
                        counter_offsets: Default::default(),
                        stream_incarnation: None,
                        by_round: false,
                        leader_incarnation: None,
                        leader: None,
                        node_incarnations: Default::default(),
                        follower_storage: Default::default(),
                        joint_start_acked: None,
                        refused: None,
                        holds_start: Default::default(),
                    },
                    "broker-x",
                )
                .await
                .expect("report");
            keys.push(key);
        }
        keys
    }
    async fn left(store: &dyn ControlPlaneStore, keys: &[ShardKey]) -> (usize, usize) {
        let assignments = store.list_shard_assignments().await.expect("list");
        let reports = store.list_replica_reports().await.expect("reports");
        (
            assignments.iter().filter(|a| keys.contains(&a.key)).count(),
            reports.iter().filter(|r| keys.contains(&r.key)).count(),
        )
    }

    let keys = fill(store, "cascade-ns-t", "doomed").await;
    assert_eq!(left(store, &keys).await, (2, 2));
    store
        .delete_namespace(&crate::model::NamespaceKey {
            tenant_id: "cascade-ns-t".to_string(),
            namespace: "doomed".to_string(),
        })
        .await
        .expect("delete the namespace");
    assert_eq!(
        left(store, &keys).await,
        (0, 0),
        "a namespace delete left its shards' assignments or reports behind",
    );

    let keys = fill(store, "cascade-tenant-t", "doomed").await;
    assert_eq!(left(store, &keys).await, (2, 2));
    store
        .delete_tenant("cascade-tenant-t")
        .await
        .expect("delete the tenant");
    assert_eq!(
        left(store, &keys).await,
        (0, 0),
        "a tenant delete left its shards' assignments or reports behind",
    );
}

/// An assignment carries the incarnation of the stream it was written for,
/// whatever the writer passed, and its change keeps it after the stream is
/// created anew: a broker replaying the old change must not take it for the
/// new stream's.
pub(crate) async fn an_assignment_names_the_incarnation_it_was_written_for(
    store: &dyn ControlPlaneStore,
) {
    const AGAIN: &str = "again";
    let stream = |incarnation| Stream {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: AGAIN.to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: true,
        region: None,
        routing: Default::default(),
        incarnation,
        mount: None,
    };
    let assignment = ShardAssignment {
        key: ShardKey {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            stream: AGAIN.to_string(),
            shard: 0,
            kind: ShardKind::Stream,
        },
        leader: "broker-x".to_string(),
        replicas: Vec::new(),
        generation: 0,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        // Ignored: the store reads the stream's.
        incarnation: 99,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    };
    let key = StreamKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: AGAIN.to_string(),
    };

    let first = store
        .create_stream(stream(1))
        .await
        .expect("create")
        .incarnation;
    let since = store
        .shard_assignment_snapshot()
        .await
        .expect("snapshot")
        .next_seq;
    store
        .put_shard_assignment(assignment.clone())
        .await
        .expect("assign");
    assert_eq!(
        store
            .get_shard_assignment(&assignment.key)
            .await
            .expect("read")
            .incarnation,
        first
    );

    store.delete_stream(&key).await.expect("delete");
    stop_deleted_groups(store).await;
    let second = store
        .create_stream(stream(2))
        .await
        .expect("create again")
        .incarnation;
    assert!(second > first, "{second} after {first}");
    store
        .put_shard_assignment(assignment.clone())
        .await
        .expect("assign again");
    assert_eq!(
        store
            .get_shard_assignment(&assignment.key)
            .await
            .expect("read")
            .incarnation,
        second
    );

    let changes = store
        .shard_assignment_changes(since)
        .await
        .expect("changes");
    let written: Vec<u64> = changes
        .items
        .iter()
        .filter(|change| change.key == assignment.key)
        .filter_map(|change| change.assignment.as_ref().map(|a| a.incarnation))
        .collect();
    assert_eq!(
        written,
        vec![first, second],
        "a change took the incarnation of a later stream"
    );
    store.delete_stream(&key).await.expect("clean up");
}

/// A stream deleted and created again under the same name starts its shards
/// above every generation the deleted one reached. Brokers keep quorum marks,
/// follower positions and reports per shard and generation; at a repeated
/// generation the deleted stream's would count for the new one's records.
pub(crate) async fn a_recreated_stream_never_repeats_a_generation(store: &dyn ControlPlaneStore) {
    const REUSED: &str = "reused";
    let stream = |incarnation| Stream {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: REUSED.to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Quorum,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: true,
        region: None,
        routing: Default::default(),
        incarnation,
        mount: None,
    };
    let assignment = ShardAssignment {
        key: ShardKey {
            tenant_id: TENANT.to_string(),
            namespace: NAMESPACE.to_string(),
            stream: REUSED.to_string(),
            shard: 0,
            kind: ShardKind::Stream,
        },
        leader: "broker-x".to_string(),
        replicas: Vec::new(),
        generation: 0,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft_copy_ids: Default::default(),
        raft_target_counter: 0,
        raft_target: None,
        raft_floor: None,
        raft_formed: None,
        raft_voters: None,
        raft_seed: None,
        raft_bases: None,
        raft_leader: None,
        raft_ordered: None,
    };
    let key = StreamKey {
        tenant_id: TENANT.to_string(),
        namespace: NAMESPACE.to_string(),
        stream: REUSED.to_string(),
    };
    let generation = || async {
        store
            .get_shard_assignment(&assignment.key)
            .await
            .expect("read")
            .generation
    };

    store.create_stream(stream(1)).await.expect("create");
    for _ in 0..3 {
        store
            .put_shard_assignment(assignment.clone())
            .await
            .expect("assign");
    }
    let deleted_reached = generation().await;

    store.delete_stream(&key).await.expect("delete");
    stop_deleted_groups(store).await;
    store.create_stream(stream(2)).await.expect("create again");
    store
        .put_shard_assignment(assignment.clone())
        .await
        .expect("assign again");
    let first = generation().await;
    assert!(
        first > deleted_reached,
        "the new stream's shard starts at {first}, the deleted one reached {deleted_reached}"
    );
    store
        .put_shard_assignment(assignment.clone())
        .await
        .expect("reassign");
    assert_eq!(generation().await, first + 1);
    store.delete_stream(&key).await.expect("clean up");
}

/// Every broker a stream delete's fence names reports its members stopped,
/// so the deleted names can be created again (#3433).
pub(crate) async fn stop_deleted_groups(store: &dyn ControlPlaneStore) {
    for fence in store.stream_delete_fences().await.expect("fences") {
        let nodes: std::collections::BTreeSet<String> = fence
            .shards
            .iter()
            .flat_map(|shard| shard.voter_sets.iter().flatten().cloned())
            .collect();
        for node in nodes {
            store
                .record_stream_stopped(&node, fence.kind, &fence.key(), fence.incarnation)
                .await
                .expect("stopped");
        }
    }
}
