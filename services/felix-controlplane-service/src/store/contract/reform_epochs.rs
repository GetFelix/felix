//! A re-form's epoch write, as every backend must keep it: one compare and
//! swap on the group epoch that the shard feed carries to the brokers
//! (`docs/per-shard-raft.md`, "Re-forming a group").
use crate::store::MetadataStore;
use std::sync::Arc;

use super::raft_targets::{held_set, try_native_report};
use super::shards::{assignment, clear, on_streams_of_its_own};
use super::switch::read;
use crate::model::{
    PlacementAck, RaftEpochBase, RaftLogId, ReformEpochStart, ShardAssignment, ShardState,
};
use crate::store::StoreError;

pub(crate) async fn run_reform_epoch_contract(store: Arc<MetadataStore>) {
    let store: &MetadataStore = store.as_ref();
    on_streams_of_its_own(store, async {
        a_reform_starts_the_next_epoch_once(store).await;
        a_reform_names_the_copies_its_brokers_hold_now(store).await;
        a_reform_that_moves_the_target_waits_for_every_registered_broker(store).await;
        a_copy_reported_after_the_reform_writes_the_target(store).await;
        a_group_of_one_starts_its_next_epoch_alone_once(store).await;
        a_group_of_one_names_the_copy_it_holds_now(store).await;
    })
    .await;
}

pub(crate) fn start(
    shard: &ShardAssignment,
    expected_epoch: u64,
    first_index: u64,
) -> ReformEpochStart {
    ReformEpochStart {
        incarnation: shard.incarnation,
        expected_epoch,
        planned_floor: None,
        base: RaftEpochBase {
            base_last: Some(RaftLogId {
                index: first_index - 3,
                epoch: expected_epoch,
                term: 1,
            }),
            first_index,
            first_offset: None,
            lost_end: None,
        },
        voters: [("broker-x".to_string(), 41)].into(),
        dead: Default::default(),
        starts: [(
            "broker-x".to_string(),
            felix_storage::raft_copy::WireStart {
                voter: Some(41),
                kept: None,
                floor: None,
                needs_accept_loss: false,
                accepted: false,
            },
        )]
        .into(),
    }
}

/// The write lands once: the shard reads at the next epoch with the plan's
/// base and voters, the feed carries it, and the same plan sent again (a
/// retried `apply`, or a second operator) is refused instead of starting a
/// third epoch from the same base.
async fn a_reform_starts_the_next_epoch_once(store: &MetadataStore) {
    let shard = held_set(store).await;
    super::nodes::forget(store, "broker-z").await;
    let before = store
        .shard_assignment_changes(0)
        .await
        .expect("changes")
        .next_seq;
    let plan = start(&shard, 0, 10);

    let written = store
        .start_reformed_epoch(&shard.key, plan.clone())
        .await
        .expect("epoch 1");
    assert_eq!(written.group_epoch(), 1);
    let held = read(store, &shard.key).await;
    assert_eq!(held, written);
    assert_eq!(held.generation, shard.generation, "written in place");
    let bases = held.raft.bases().expect("bases");
    assert_eq!(bases.bases, vec![plan.base]);
    let seed = held.raft.seed().expect("seed");
    assert_eq!((seed.epoch, &seed.members), (1, &plan.voters));
    // In the committed record, so a broker finds its start after a
    // metadata leader change drops the leader's plans.
    assert_eq!(seed.starts, plan.starts);
    let changes = store
        .shard_assignment_changes(before)
        .await
        .expect("changes");
    assert!(
        changes
            .items
            .iter()
            .any(|change| change.key == shard.key && change.assignment.as_ref() == Some(&held)),
        "the feed carries the new epoch"
    );

    let again = store.start_reformed_epoch(&shard.key, plan.clone()).await;
    assert!(
        matches!(&again, Err(StoreError::Conflict(why)) if why.contains("epoch 1")),
        "{again:?}"
    );
    assert_eq!(read(store, &shard.key).await, held);
    // The refusal reads as written for the plan that wrote it, so a write
    // whose request was dropped after it committed is not reported failed.
    assert!(held.started_by(&plan));
    assert!(!shard.started_by(&plan));
    assert!(!held.started_by(&start(&shard, 0, 11)), "another base");

    // Another incarnation's plan never lands, whatever its epoch.
    let stale = ReformEpochStart {
        incarnation: shard.incarnation + 1,
        ..start(&held, 1, 20)
    };
    let refused = store.start_reformed_epoch(&shard.key, stale).await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(why)) if why.contains("incarnation")),
        "{refused:?}"
    );
    assert_eq!(read(store, &shard.key).await, held);
}

/// A formed group on {broker-x, broker-y} whose brokers both reopened under
/// new copy ids before any re-form, as a restore from a backup point leaves
/// them: broker-y's id (52) was taken into the target, and broker-x's (51)
/// is recorded but held out of it, since the group's reported voters keep
/// neither copy (#2905). Returns the shard and the plan that re-forms it
/// from broker-x's copy.
pub(crate) async fn reopened_under_new_copy_ids(
    store: &MetadataStore,
) -> (ShardAssignment, ReformEpochStart) {
    let shard = held_set(store).await;
    super::nodes::forget(store, "broker-z").await;
    let at = Some(shard.incarnation);
    let mut formed = super::raft_floors::entry(&shard, 1, 1);
    formed.voters = shard.raft.target().map(|target| target.members.clone());
    store
        .record_raft_floors("broker-x", vec![formed])
        .await
        .expect("floors");
    for (node, id) in [("broker-y", 52), ("broker-x", 51)] {
        assert!(
            try_native_report(store, &shard, node, id, at)
                .await
                .expect("recorded")
        );
    }
    let held = read(store, &shard.key).await;
    assert_eq!(
        held.raft.target().map(|target| &target.members),
        Some(&[("broker-x".to_string(), 41), ("broker-y".to_string(), 52)].into()),
        "the second new id is held out of the formed group's target"
    );
    let mut plan = start(&held, 0, 10);
    plan.voters = [("broker-x".to_string(), 51)].into();
    plan.planned_floor = Some(1);
    (held, plan)
}

/// The brokers keep those copy ids across the re-form, so nothing reports
/// one again. The epoch's start writes the target from them, at the next
/// counter and first on the epoch's list, or the new leader would be told
/// the old group's target and send to copies that no longer exist (#4113).
async fn a_reform_names_the_copies_its_brokers_hold_now(store: &MetadataStore) {
    let (held, plan) = reopened_under_new_copy_ids(store).await;
    let counter = held.raft.target().expect("target").counter;

    let written = store
        .start_reformed_epoch(&held.key, plan.clone())
        .await
        .expect("epoch 1");
    let target = written.raft.target().cloned().expect("target");
    assert_eq!(
        (target.counter, &target.members),
        (
            counter + 1,
            &[("broker-x".to_string(), 51), ("broker-y".to_string(), 52)].into()
        )
    );
    assert_eq!(
        written.ordered_voter_sets(),
        Some(vec![target.members.clone().into_iter().collect()]),
        "listed before any leader of the epoch reads it"
    );
    assert_eq!(read(store, &held.key).await, written);

    // A retried apply and a late report of a held id change nothing.
    let retried = store.start_reformed_epoch(&held.key, plan).await;
    assert!(
        matches!(&retried, Err(StoreError::Conflict(why)) if why.contains("epoch 1")),
        "{retried:?}"
    );
    let process = store.get_node("broker-x").await.expect("node").status;
    let again = store
        .record_raft_copy_id(
            &held.key,
            "broker-x",
            process.registered_at_millis,
            process.incarnation,
            51,
            Some(held.incarnation),
            Some(1),
        )
        .await;
    assert_eq!(again.ok(), Some(false));
    assert_eq!(read(store, &held.key).await, written);
}

/// Acknowledge the current placement incarnation from `nodes`.
async fn acknowledge(store: &MetadataStore, nodes: &[&str]) {
    let incarnation = store.placement_incarnation().await.expect("incarnation");
    for node in nodes {
        let heard = PlacementAck {
            incarnation,
            node_incarnation: store.get_node(node).await.expect("node").status.incarnation,
        };
        store.record_placement_ack(node, heard).await.expect("ack");
    }
}

/// Raise the placement incarnation past every acknowledgement, as a restore
/// of the metadata does.
pub(crate) async fn unacknowledged(store: &MetadataStore) {
    let raised = PlacementAck {
        incarnation: store.placement_incarnation().await.expect("incarnation") + 1,
        node_incarnation: store
            .get_node("broker-x")
            .await
            .expect("node")
            .status
            .incarnation,
    };
    assert!(
        store
            .record_placement_ack("broker-x", raised)
            .await
            .expect("ack")
    );
}

/// A start that moves the target is refused while a registered broker has
/// not acknowledged the placement incarnation, as a copy id report is, and
/// names the broker. Starting without the target would leave the shard on
/// one copy. Acknowledging, or declaring dead and deleting a node that never
/// will, lets the same plan through. A start that moves no target waits for
/// nobody.
async fn a_reform_that_moves_the_target_waits_for_every_registered_broker(store: &MetadataStore) {
    let refused = |plan: ReformEpochStart, held: ShardAssignment, named: &'static str| async move {
        let err = store
            .start_reformed_epoch(&held.key, plan)
            .await
            .expect_err("not acknowledged");
        assert!(
            matches!(&err, StoreError::Conflict(why) if why.starts_with(named)),
            "{err:?}"
        );
        assert_eq!(read(store, &held.key).await, held, "nothing is written");
    };
    let (held, plan) = reopened_under_new_copy_ids(store).await;
    unacknowledged(store).await;
    refused(plan.clone(), held.clone(), "broker-x, broker-y have not").await;

    // A broker that left without acknowledging still counts.
    store
        .register_node(super::nodes::on_new_disk(super::nodes::node(
            "broker-z", 7598,
        )))
        .await
        .expect("register");
    store
        .set_node_lifecycle("broker-z", crate::model::NodeLifecycle::Left)
        .await
        .expect("left");
    acknowledge(store, &["broker-x", "broker-y"]).await;
    refused(plan.clone(), held.clone(), "broker-z has not").await;

    super::nodes::forget(store, "broker-z").await;
    let written = store
        .start_reformed_epoch(&held.key, plan)
        .await
        .expect("the same plan");
    assert_eq!(
        written.raft.target().map(|target| &target.members),
        Some(&[("broker-x".to_string(), 51), ("broker-y".to_string(), 52)].into())
    );

    let shard = held_set(store).await;
    super::nodes::forget(store, "broker-z").await;
    unacknowledged(store).await;
    let written = store
        .start_reformed_epoch(&shard.key, start(&shard, 0, 10))
        .await
        .expect("the target already names the copies held");
    assert_eq!(written.raft.target(), shard.raft.target());
    acknowledge(store, &["broker-x", "broker-y"]).await;
}

/// The plan's voter opened its copy too late to report it, and a stopped
/// copy reports nothing. The epoch starts with the old target, and the
/// voter's first report writes the new one, even after its leader reported.
async fn a_copy_reported_after_the_reform_writes_the_target(store: &MetadataStore) {
    let (held, mut plan) = reopened_under_new_copy_ids(store).await;
    plan.voters = [("broker-x".to_string(), 61)].into();
    let written = store
        .start_reformed_epoch(&held.key, plan)
        .await
        .expect("epoch 1");
    assert_eq!(written.raft.target(), held.raft.target());
    let mut led = super::raft_floors::entry(&written, 20, 1);
    led.epoch = 1;
    led.voters = Some([("broker-x".to_string(), 61)].into());
    store
        .record_raft_floors("broker-x", vec![led])
        .await
        .expect("floors");

    let process = store.get_node("broker-x").await.expect("node").status;
    store
        .record_raft_copy_id(
            &held.key,
            "broker-x",
            process.registered_at_millis,
            process.incarnation,
            61,
            Some(held.incarnation),
            Some(1),
        )
        .await
        .expect("report");
    assert_eq!(
        read(store, &held.key)
            .await
            .raft
            .target()
            .map(|target| &target.members),
        Some(&[("broker-x".to_string(), 61), ("broker-y".to_string(), 52)].into())
    );
}

/// An active shard of a replication factor 1 stream that started on Raft,
/// alone on broker-x, with its first target stored from broker-x's copy id
/// (41) and so its seed and ordered list.
pub(crate) async fn alone_shard(store: &MetadataStore) -> ShardAssignment {
    clear(store).await;
    let mut wanted = assignment(0, "broker-x");
    store
        .put_shard_assignment(wanted.clone())
        .await
        .expect("assign");
    wanted.state = ShardState::Active;
    let shard = store.put_shard_assignment(wanted).await.expect("activate");
    let current = store.placement_incarnation().await.expect("incarnation");
    for node in ["broker-x", "broker-y"] {
        let heard = PlacementAck {
            incarnation: current,
            node_incarnation: store.get_node(node).await.expect("node").status.incarnation,
        };
        store.record_placement_ack(node, heard).await.expect("ack");
    }
    try_native_report(store, &shard, "broker-x", 41, Some(shard.incarnation))
        .await
        .expect("copy id");
    let held = read(store, &shard.key).await;
    assert!(held.replicas.is_empty());
    held
}

/// A group of one's broker starts its next epoch on its own word, once:
/// another broker's request for the shard is refused, the same request sent
/// again answers the record with no second epoch and no second feed entry,
/// and a different plan from the old epoch is refused.
async fn a_group_of_one_starts_its_next_epoch_alone_once(store: &MetadataStore) {
    let shard = alone_shard(store).await;
    let plan = start(&shard, 0, 10);

    let other = store
        .start_alone_epoch(&shard.key, "broker-y", plan.clone())
        .await;
    assert!(
        matches!(&other, Err(StoreError::Conflict(why)) if why.contains("not alone")),
        "{other:?}"
    );
    assert_eq!(read(store, &shard.key).await, shard);

    let written = store
        .start_alone_epoch(&shard.key, "broker-x", plan.clone())
        .await
        .expect("epoch 1");
    assert_eq!(written.group_epoch(), 1);
    let held = read(store, &shard.key).await;
    assert_eq!(held, written);
    assert!(held.started_by(&plan));
    let seed = held.raft.seed().expect("seed");
    assert_eq!(
        (seed.epoch, &seed.members, &seed.starts),
        (1, &plan.voters, &plan.starts)
    );
    let feed = store
        .shard_assignment_changes(0)
        .await
        .expect("changes")
        .next_seq;

    let again = store
        .start_alone_epoch(&shard.key, "broker-x", plan.clone())
        .await
        .expect("a replay answers the record");
    assert_eq!(again, held);
    assert_eq!(
        store
            .shard_assignment_changes(0)
            .await
            .expect("changes")
            .next_seq,
        feed,
        "a replay writes nothing"
    );

    let different = store
        .start_alone_epoch(&shard.key, "broker-x", start(&shard, 0, 11))
        .await;
    assert!(
        matches!(&different, Err(StoreError::Conflict(why)) if why.contains("epoch 1")),
        "{different:?}"
    );
    assert_eq!(read(store, &shard.key).await, held);
    clear(store).await;
}

/// A group of one whose copy reopened under a new id while the group stood
/// formed: the id is recorded and held out of the target. Its own start
/// writes the target from it, and waits for acknowledgements like any other.
async fn a_group_of_one_names_the_copy_it_holds_now(store: &MetadataStore) {
    let shard = alone_shard(store).await;
    let mut formed = super::raft_floors::entry(&shard, 1, 1);
    formed.voters = Some([("broker-x".to_string(), 41)].into());
    store
        .record_raft_floors("broker-x", vec![formed])
        .await
        .expect("floors");
    assert!(
        try_native_report(store, &shard, "broker-x", 51, Some(shard.incarnation))
            .await
            .expect("recorded")
    );
    let held = read(store, &shard.key).await;
    assert_eq!(held.raft.target(), shard.raft.target(), "held");
    let mut plan = start(&held, 0, 10);
    plan.voters = [("broker-x".to_string(), 51)].into();
    plan.planned_floor = Some(1);

    unacknowledged(store).await;
    let refused = store
        .start_alone_epoch(&shard.key, "broker-x", plan.clone())
        .await;
    assert!(
        matches!(&refused, Err(StoreError::Conflict(why)) if why.contains("broker-x, broker-y have not")),
        "{refused:?}"
    );
    assert_eq!(read(store, &shard.key).await, held);
    acknowledge(store, &["broker-x", "broker-y"]).await;

    let written = store
        .start_alone_epoch(&shard.key, "broker-x", plan)
        .await
        .expect("epoch 1");
    let target = written.raft.target().cloned().expect("target");
    let counter = held.raft.target().expect("target").counter;
    assert_eq!(
        (target.counter, &target.members),
        (counter + 1, &[("broker-x".to_string(), 51)].into())
    );
    assert_eq!(
        written.ordered_voter_sets(),
        Some(vec![target.members.into_iter().collect()])
    );
    clear(store).await;
}
