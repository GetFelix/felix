//! Continuity and apply rules: every branch here is a way to silently lose an
//! ownership change.

use super::*;
use crate::shards::ShardKind;

fn key(shard: u32) -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        shard,
        kind: crate::shards::ShardKind::Stream,
    }
}

fn assignment(shard: u32, leader: &str, generation: u64) -> ShardAssignment {
    ShardAssignment {
        key: key(shard),
        leader: leader.to_string(),
        replicas: Vec::new(),
        generation,
        state: "active".to_string(),
        successor: None,
        routing: Default::default(),
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        target: None,
        targets_withheld: false,
        raft_formed: None,
        raft_voters: None,
        raft_bases: None,
        raft_seed: None,
        raft_floor: None,
        move_reason: None,
        placed: None,
    }
}

#[test]
fn a_contiguous_page_needs_no_resync() {
    // Asked from 5, got 5 onwards.
    assert_eq!(check_continuity(5, Some(5), 9), None);
    // Asked from 5, nothing new yet.
    assert_eq!(check_continuity(5, None, 5), None);
    // First poll of an empty cluster.
    assert_eq!(check_continuity(0, None, 0), None);
}

/// The change we asked for is gone from the window, so everything between our
/// checkpoint and the first returned change was evicted.
#[test]
fn a_first_seq_above_the_checkpoint_is_a_gap() {
    assert_eq!(check_continuity(5, Some(9), 20), Some(Resync::GapInHistory),);
}

/// The subtle one: an empty page is only safe when the log has not moved. If it
/// has, the whole span was evicted rather than being empty, and resuming would
/// skip it in silence.
#[test]
fn an_empty_page_with_a_moved_log_is_a_gap() {
    assert_eq!(check_continuity(5, None, 12), Some(Resync::GapInHistory));
    assert_eq!(
        check_continuity(5, None, 5),
        None,
        "not moved: genuinely empty"
    );
}

/// A control plane restarted onto a store that does not persist its sequence,
/// so the log is now behind our checkpoint. Continuing would apply old changes
/// as if they were new.
#[test]
fn a_log_behind_the_checkpoint_is_a_reset() {
    assert_eq!(check_continuity(40, None, 0), Some(Resync::SequenceReset));
    assert_eq!(
        check_continuity(40, Some(0), 3),
        Some(Resync::SequenceReset),
        "a reset is checked before a gap, since the gap test is meaningless here",
    );
}

#[test]
fn applying_a_newer_generation_takes_effect() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 0))));
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-b", 1))));
    assert_eq!(owned.get(&key(0)).expect("present").leader, "broker-b");
}

/// Duplicate delivery has to be harmless, or an at-least-once poll would need
/// exactly-once plumbing it does not have.
#[test]
fn a_duplicate_change_is_ignored() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert!(!owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert_eq!(owned.len(), 1);
}

/// A view of `assignment(0, "broker-a", 3)` with a target at
/// (`incarnation`, `counter`), or withheld.
fn targeted(incarnation: u64, counter: u64, withheld: bool) -> ShardAssignment {
    ShardAssignment {
        target: (!withheld).then(|| RaftTarget {
            version: RaftTargetVersion {
                incarnation,
                counter,
            },
            members: [("broker-a".to_string(), counter)].into_iter().collect(),
        }),
        targets_withheld: withheld,
        raft_formed: None,
        raft_voters: None,
        raft_bases: None,
        raft_seed: None,
        raft_floor: None,
        move_reason: None,
        placed: None,
        ..assignment(0, "broker-a", 3)
    }
}

/// The held target's version and whether the view withheld it.
fn target_of(owned: &ShardOwnership) -> (Option<(u64, u64)>, bool) {
    let held = owned.get(&key(0)).expect("present");
    let version = held
        .target
        .as_ref()
        .map(|target| (target.version.incarnation, target.version.counter));
    (version, held.targets_withheld)
}

/// The control plane stores a Raft target in place, at the generation the
/// shard already has. That change must land, or a broker never sees the
/// target its group forms on until a resync; a late one must not.
#[test]
fn a_raft_target_stored_in_place_is_applied() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert!(
        owned.apply(&key(0), Some(targeted(1, 1, false))),
        "the stored target"
    );
    assert_eq!(target_of(&owned), (Some((1, 1)), false));
    assert!(
        !owned.apply(&key(0), Some(targeted(1, 1, false))),
        "a duplicate"
    );
    assert!(owned.apply(&key(0), Some(targeted(1, 2, false))));
    assert!(
        !owned.apply(&key(0), Some(targeted(1, 1, false))),
        "a late copy"
    );
    assert!(!owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert_eq!(target_of(&owned), (Some((1, 2)), false));
    // Another set at the same generation is not this record's target.
    let moved = ShardAssignment {
        leader: "broker-b".to_string(),
        ..targeted(1, 3, false)
    };
    assert!(!owned.apply(&key(0), Some(moved)));
    assert_eq!(target_of(&owned), (Some((1, 2)), false));
}

/// `assignment(0, "broker-a", 3)` as a re-form at group epoch `epoch`
/// records it.
fn reformed(epoch: u64) -> ShardAssignment {
    ShardAssignment {
        placed: Some(PlacedEpoch {
            epoch,
            ..Default::default()
        }),
        raft_bases: Some(RaftBases {
            incarnation: 0,
            bases: (1..=epoch)
                .map(|e| RaftEpochBase {
                    base_last: None,
                    first_index: e << 20,
                    first_offset: None,
                    lost_end: None,
                })
                .collect(),
        }),
        raft_seed: Some(RaftVoters {
            incarnation: 0,
            epoch,
            index: 0,
            members: [("broker-a".to_string(), epoch)].into_iter().collect(),
            starts: Default::default(),
        }),
        ..assignment(0, "broker-a", 3)
    }
}

/// A re-form's epoch write is stored in place, at the generation the shard
/// already has. Dropped, the broker never sees the epoch and its stopped
/// copies wait for good; a late copy of an earlier epoch must not land.
#[test]
fn a_reformed_epoch_stored_in_place_is_applied() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert!(owned.apply(&key(0), Some(reformed(1))), "the epoch write");
    let held = owned.get(&key(0)).expect("present");
    assert_eq!(held.group_epoch(), 1);
    assert_eq!(held.epoch_bases().map(|bases| bases.len()), Some(1));
    assert_eq!(held.raft_seed.as_ref().map(|seed| seed.epoch), Some(1));
    assert!(!owned.apply(&key(0), Some(reformed(1))), "a duplicate");
    assert!(owned.apply(&key(0), Some(reformed(2))));
    assert!(!owned.apply(&key(0), Some(reformed(1))), "a late copy");
    assert!(
        !owned.apply(&key(0), Some(assignment(0, "broker-a", 3))),
        "a late copy from before the re-form"
    );
    assert_eq!(owned.get(&key(0)).expect("present").group_epoch(), 2);

    // Epochs of another incarnation are another group's: a later one is
    // not newer.
    let mut owned = ShardOwnership::default();
    let recreated = ShardAssignment {
        incarnation: 1,
        ..assignment(0, "broker-a", 3)
    };
    assert!(owned.apply(&key(0), Some(recreated)));
    assert!(
        !owned.apply(&key(0), Some(reformed(3))),
        "an earlier incarnation's epoch"
    );
    assert_eq!(owned.get(&key(0)).expect("present").group_epoch(), 0);
}

/// `reformed(epoch)` without a seed, as an abandon writes its epoch.
fn unseeded(epoch: u64) -> ShardAssignment {
    ShardAssignment {
        raft_seed: None,
        ..reformed(epoch)
    }
}

fn seed_of(owned: &ShardOwnership) -> Option<RaftVoters> {
    owned.get(&key(0)).expect("present").raft_seed.clone()
}

/// An abandon writes its epoch with no seed; the first copy id report then
/// seeds it in place, at the same generation and epoch. Dropped, the
/// abandoned shard's blank copy never starts. A seed already held, one of
/// another incarnation, or one of an older epoch must not land.
#[test]
fn a_seed_written_in_place_for_the_held_epoch_is_applied() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert!(owned.apply(&key(0), Some(unseeded(2))), "the abandon");
    assert_eq!(seed_of(&owned), None);

    let mut stale = reformed(2);
    stale.raft_seed.as_mut().expect("seeded").epoch = 1;
    assert!(!owned.apply(&key(0), Some(stale)), "an older epoch's seed");
    let mut other = reformed(2);
    other.raft_seed.as_mut().expect("seeded").incarnation = 1;
    assert!(
        !owned.apply(&key(0), Some(other)),
        "another incarnation's seed"
    );
    assert_eq!(seed_of(&owned), None);

    assert!(owned.apply(&key(0), Some(reformed(2))), "the seed");
    let seeded = reformed(2).raft_seed;
    assert_eq!(seed_of(&owned), seeded);

    let mut different = reformed(2);
    different.raft_seed.as_mut().expect("seeded").members =
        [("broker-b".to_string(), 7)].into_iter().collect();
    assert!(!owned.apply(&key(0), Some(different)), "a second seed");
    assert!(
        !owned.apply(&key(0), Some(unseeded(2))),
        "a late unseeded copy"
    );
    assert_eq!(seed_of(&owned), seeded);
}

/// `assignment(0, "broker-a", 3)` with a floor at `epoch` and `index`, at
/// `incarnation`.
fn floored(incarnation: u64, epoch: u64, index: u64) -> ShardAssignment {
    ShardAssignment {
        raft_floor: Some(RaftFloor {
            incarnation,
            offset_floor: index,
            epoch,
            index,
            next_offset: None,
        }),
        ..assignment(0, "broker-a", 3)
    }
}

fn floor_of(owned: &ShardOwnership) -> Option<(u64, u64)> {
    let held = owned.get(&key(0)).expect("present");
    held.raft_floor.map(|floor| (floor.epoch, floor.index))
}

/// A leader's floor report is stored in place, within an epoch too. Held
/// stale, a re-form planned from it is refused as the floor raised; a late
/// copy or another incarnation's floor must not land.
#[test]
fn a_raft_floor_raised_in_place_is_applied() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert!(
        owned.apply(&key(0), Some(floored(0, 0, 10))),
        "the first floor"
    );
    assert!(
        owned.apply(&key(0), Some(floored(0, 0, 20))),
        "raised in the epoch"
    );
    assert_eq!(floor_of(&owned), Some((0, 20)));
    assert!(
        !owned.apply(&key(0), Some(floored(0, 0, 20))),
        "a duplicate"
    );
    assert!(
        !owned.apply(&key(0), Some(floored(0, 0, 10))),
        "a late copy"
    );
    assert!(
        owned.apply(&key(0), Some(floored(0, 1, 5))),
        "a later epoch's first floor"
    );
    assert!(
        !owned.apply(&key(0), Some(floored(0, 0, 30))),
        "an earlier epoch"
    );
    assert!(
        !owned.apply(&key(0), Some(floored(1, 2, 50))),
        "another incarnation's floor"
    );
    assert_eq!(floor_of(&owned), Some((1, 5)));
}

/// Versions order by placement incarnation before counter: a restore
/// raises the incarnation and may bring back a lower counter.
#[test]
fn a_target_at_a_higher_placement_incarnation_is_newer() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(targeted(2, 5, false))));
    assert!(owned.apply(&key(0), Some(targeted(3, 2, false))));
    assert_eq!(target_of(&owned), (Some((3, 2)), false));
    assert!(
        !owned.apply(&key(0), Some(targeted(2, 6, false))),
        "older incarnation"
    );
    assert_eq!(target_of(&owned), (Some((3, 2)), false));
}

/// A withheld view at the held generation marks the held target unknown,
/// so the watch reads it again; the next open view settles it.
#[test]
fn a_withheld_view_marks_the_held_target_until_an_open_one() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert!(owned.awaiting_reread().next().is_none());
    assert!(owned.apply(&key(0), Some(targeted(1, 0, true))), "withheld");
    assert_eq!(target_of(&owned), (None, true));
    assert!(owned.awaiting_reread().next().is_some());
    assert!(
        !owned.apply(&key(0), Some(targeted(1, 0, true))),
        "still withheld"
    );
    assert!(
        owned.apply(&key(0), Some(targeted(1, 1, false))),
        "the target"
    );
    assert_eq!(target_of(&owned), (Some((1, 1)), false));
    assert!(owned.awaiting_reread().next().is_none());

    // Withheld again, then the same target in the open: only the mark goes.
    assert!(owned.apply(&key(0), Some(targeted(1, 0, true))));
    assert_eq!(target_of(&owned), (Some((1, 1)), true));
    assert!(owned.apply(&key(0), Some(targeted(1, 1, false))));
    assert_eq!(target_of(&owned), (Some((1, 1)), false));

    // An open view with no target clears the mark on a shard without one.
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(targeted(1, 0, true))));
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 3))));
    assert_eq!(target_of(&owned), (None, false));
}

/// A cache shard forms its Raft group only on the stored target too, so a
/// withheld cache view with none held keeps the re-reads going.
#[test]
fn a_withheld_cache_shard_without_a_target_is_read_again() {
    let mut cache = targeted(1, 0, true);
    cache.key.kind = ShardKind::Cache;
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&cache.key.clone(), Some(cache)));
    assert!(owned.awaiting_reread().next().is_some());
}

/// Shard 0 placed on `leader`, with the voters its group last reported.
fn voting(leader: &str, voters: &[&str]) -> ShardAssignment {
    ShardAssignment {
        raft_voters: Some(RaftVoters {
            incarnation: 0,
            epoch: 0,
            index: 0,
            members: voters.iter().map(|b| (b.to_string(), 7)).collect(),
            starts: Default::default(),
        }),
        ..assignment(0, leader, 3)
    }
}

/// A view waits on the voters only while the ones held leave out the placed
/// leader. A shard with none reported routes to that leader, and voters of
/// another epoch are not this group's.
#[test]
fn a_view_waits_on_voters_that_leave_out_the_placed_leader() {
    let waits = |held: ShardAssignment| {
        let mut owned = ShardOwnership::default();
        assert!(owned.apply(&key(0), Some(held)));
        owned.awaiting_reread().next().is_some()
    };
    assert!(waits(voting("broker-a", &["broker-b", "broker-c"])));
    assert!(!waits(voting("broker-b", &["broker-b", "broker-c"])));
    assert!(!waits(assignment(0, "broker-a", 3)));
    let mut reformed = voting("broker-a", &["broker-b"]);
    reformed.placed = Some(PlacedEpoch {
        epoch: 1,
        ..Default::default()
    });
    assert!(!waits(reformed));
}

#[test]
fn take_reported_voters_applies_in_place_updates_and_rejects_older_index() {
    let mut owned = ShardOwnership::default();
    let mut base = assignment(0, "broker-b", 3);
    base.raft_voters = Some(RaftVoters {
        incarnation: 0,
        epoch: 0,
        index: 5,
        members: [("broker-a".to_string(), 1), ("broker-b".to_string(), 2)]
            .into_iter()
            .collect(),
        starts: Default::default(),
    });
    assert!(owned.apply(&key(0), Some(base.clone())));

    let mut older = base.clone();
    older.raft_voters = Some(RaftVoters {
        incarnation: 0,
        epoch: 0,
        index: 4,
        members: [("broker-b".to_string(), 2)].into_iter().collect(),
        starts: Default::default(),
    });
    assert!(!owned.apply(&key(0), Some(older)));

    let mut newer = base.clone();
    newer.raft_voters = Some(RaftVoters {
        incarnation: 0,
        epoch: 0,
        index: 6,
        members: [("broker-b".to_string(), 2)].into_iter().collect(),
        starts: Default::default(),
    });
    assert!(owned.apply(&key(0), Some(newer)));
    assert_eq!(
        owned
            .get(&key(0))
            .and_then(|a| a.raft_voters.as_ref())
            .map(|v| v.index),
        Some(6)
    );

    let unplaced = Arc::new(parking_lot::Mutex::new(HashSet::from_iter([key(0)])));
    owned.set_unplaced(unplaced);
    assert!(owned.awaiting_reread().any(|k| k == &key(0)));
}

/// **The voters a move ends on reach a broker outside the group (#3992).**
/// The control plane stores a leader's report without writing a change, so
/// the feed stays silent and only a snapshot shows it. A broker that kept the
/// old set would send clients to one of its members for good.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finished_moves_voters_are_read_again() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{Json, Router, routing::get};

    let snapshots = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get({
                let snapshots = Arc::clone(&snapshots);
                move || async move {
                    // The move to b0 finishes after the first re-read.
                    let voters = if snapshots.fetch_add(1, Ordering::SeqCst) < 2 {
                        serde_json::json!({ "b1": 1, "b2": 2, "b3": 3 })
                    } else {
                        serde_json::json!({ "b0": 4, "b1": 1, "b3": 3 })
                    };
                    Json(serde_json::json!({
                        "items": [{
                            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
                            "leader": "b0", "replicas": ["b1", "b3"], "generation": 1,
                            "state": "active",
                            "raft_voters": { "incarnation": 0, "epoch": 0, "members": voters }
                        }],
                        "next_seq": 10
                    }))
                }
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get(
                |axum::extract::Query(query): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    let wait = query
                        .get("wait_ms")
                        .and_then(|ms| ms.parse::<u64>().ok())
                        .unwrap_or(0)
                        .min(3_000);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                    Json(serde_json::json!({ "items": [], "next_seq": 10 }))
                },
            ),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(50),
        None,
        true,
        None,
        shutdown.clone(),
    ));
    let told = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if ownership
                .read()
                .await
                .get(&key(0))
                .and_then(ShardAssignment::reported_voters)
                .is_some_and(|voters| voters.members.contains_key("b0"))
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    // Long enough for more re-reads, had they not stopped.
    tokio::time::sleep(Duration::from_millis(700)).await;
    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();
    told.expect("the voters the move ended on never reached the broker");
    assert_eq!(
        snapshots.load(Ordering::SeqCst),
        3,
        "re-read after the placed leader was reported voting"
    );
}

/// The property that makes reordering safe: a change that would move ownership
/// backwards is dropped, not applied.
#[test]
fn a_stale_generation_cannot_roll_ownership_back() {
    let mut owned = ShardOwnership::default();
    owned.apply(&key(0), Some(assignment(0, "broker-b", 5)));
    assert!(!owned.apply(&key(0), Some(assignment(0, "broker-a", 4))));
    assert_eq!(
        owned.get(&key(0)).expect("present").leader,
        "broker-b",
        "an older generation must not take the shard back",
    );
}

/// A recreated stream's shard can start below the deleted stream's generation
/// (a control-plane restore rewinds the change seq it starts at). The newer
/// incarnation wins anyway, and the deleted one's assignment, delivered late,
/// does not take the shard back.
#[test]
fn a_newer_incarnation_wins_at_a_lower_generation() {
    let at = |leader: &str, generation, incarnation| ShardAssignment {
        incarnation,
        ..assignment(0, leader, generation)
    };
    let mut owned = ShardOwnership::default();
    owned.apply(&key(0), Some(at("broker-a", 40, 7)));
    assert!(owned.apply(&key(0), Some(at("broker-b", 12, 9))));
    assert_eq!(owned.get(&key(0)).expect("present").leader, "broker-b");
    assert!(!owned.apply(&key(0), Some(at("broker-a", 41, 7))));
    assert_eq!(owned.get(&key(0)).expect("present").incarnation, 9);

    // A stream from before incarnations is at 0, below any incarnated one.
    let mut owned = ShardOwnership::default();
    owned.apply(&key(0), Some(at("broker-a", 40, 0)));
    assert!(owned.apply(&key(0), Some(at("broker-b", 3, 9))));
}

/// A stream deleted and created again without incarnations (#1435). The
/// delete sends no change per shard, so the moved shard's assignment at
/// generation 2 is still held when the new stream's first one arrives at
/// generation 0. It must replace it: otherwise this broker keeps leading, and
/// replicating, a shard of a stream that is gone.
#[test]
fn a_recreated_streams_first_assignment_replaces_a_moved_shard() {
    let change = |seq: u64, op: &str, leader: &str, generation: u64| {
        serde_json::json!({
            "seq": seq,
            "op": op,
            "key": { "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0 },
            "assignment": {
                "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
                "leader": leader, "replicas": [], "generation": generation, "state": "active",
            },
        })
    };
    let page = |items: Vec<serde_json::Value>| -> ChangesResponse {
        serde_json::from_value(serde_json::json!({ "items": items, "next_seq": 0 }))
            .expect("changes page")
    };
    let mut owned = ShardOwnership::default();
    owned.apply_changes(
        &page(vec![
            change(1, "assigned", "broker-c", 0),
            change(2, "updated", "broker-a", 2),
        ])
        .items,
    );
    assert_eq!(owned.get(&key(0)).expect("present").leader, "broker-a");

    assert!(owned.apply_changes(&page(vec![change(3, "assigned", "broker-c", 0)]).items));
    let held = owned.get(&key(0)).expect("present");
    assert_eq!((held.leader.as_str(), held.generation), ("broker-c", 0));

    // An update below what is held is still stale.
    assert!(!owned.apply_changes(&page(vec![change(4, "updated", "broker-a", 0)]).items));
    assert_eq!(owned.get(&key(0)).expect("present").leader, "broker-c");
}

#[test]
fn an_unassignment_removes_the_shard() {
    let mut owned = ShardOwnership::default();
    owned.apply(&key(0), Some(assignment(0, "broker-a", 0)));
    assert!(owned.apply(&key(0), None));
    assert!(owned.get(&key(0)).is_none());
    // Removing it twice is harmless, and reports that nothing changed.
    assert!(!owned.apply(&key(0), None));
}

#[test]
fn a_snapshot_replaces_everything() {
    let mut owned = ShardOwnership::default();
    owned.apply(&key(0), Some(assignment(0, "broker-a", 0)));
    owned.apply(&key(1), Some(assignment(1, "broker-a", 0)));

    owned.reset(vec![assignment(2, "broker-c", 7)]);
    assert_eq!(owned.len(), 1);
    assert!(
        owned.get(&key(0)).is_none(),
        "stale ownership must not survive"
    );
    assert_eq!(owned.get(&key(2)).expect("present").leader, "broker-c");
}

#[test]
fn leadership_is_reported_for_this_node_only() {
    let mut owned = ShardOwnership::default();
    owned.apply(&key(0), Some(assignment(0, "broker-a", 0)));
    assert!(owned.is_leader(&key(0), "broker-a"));
    assert!(!owned.is_leader(&key(0), "broker-b"));
    assert!(!owned.is_leader(&key(9), "broker-a"), "unknown shard");
}

#[test]
fn backoff_grows_and_then_stops_growing() {
    let interval = Duration::from_millis(100);
    assert_eq!(backoff(interval, 1), interval);
    assert_eq!(backoff(interval, 2), interval * 2);
    assert_eq!(backoff(interval, 3), interval * 4);
    assert_eq!(backoff(interval, 40), MAX_BACKOFF);
}

// --- Cache shards are placed but not yet routed ------------------------------

fn cache_assignment(shard: u32, leader: &str, generation: u64) -> ShardAssignment {
    ShardAssignment {
        key: ShardKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            // Deliberately the stream's name: the two are told apart by kind
            // alone, and a broker that ignored it would file one under the
            // other and serve requests against the wrong log.
            stream: "orders".to_string(),
            shard,
            kind: ShardKind::Cache,
        },
        leader: leader.to_string(),
        replicas: Vec::new(),
        generation,
        state: "active".to_string(),
        successor: None,
        routing: Default::default(),
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        target: None,
        targets_withheld: false,
        raft_formed: None,
        raft_voters: None,
        raft_bases: None,
        raft_seed: None,
        raft_floor: None,
        move_reason: None,
        placed: None,
    }
}

/// A snapshot carrying cache shards keeps them. They were dropped while nothing
/// routed a cache request; now that the data path resolves cache keys through
/// this table, dropping one would make every key in that shard unroutable.
#[test]
fn a_snapshot_keeps_cache_shards() {
    let mut owned = ShardOwnership::default();
    owned.reset(vec![
        assignment(0, "broker-a", 1),
        cache_assignment(0, "broker-b", 1),
        assignment(1, "broker-a", 1),
    ]);

    assert_eq!(owned.len(), 3);
    assert_eq!(
        owned.get(&key(0)).map(|a| a.leader.as_str()),
        Some("broker-a"),
        "the cache shard must not have taken the stream shard's row",
    );
    assert_eq!(
        owned
            .get(&cache_assignment(0, "broker-b", 1).key)
            .map(|a| a.leader.as_str()),
        Some("broker-b"),
    );
}

/// The key includes the kind, so the two are distinct entries rather than one
/// overwriting the other — which is what lets a broker hold a cache shard and a
/// stream shard of the same name and route each to its own log.
#[test]
fn a_cache_key_is_not_the_stream_key_of_the_same_name() {
    let mut owned = ShardOwnership::default();
    assert!(owned.apply(&key(0), Some(assignment(0, "broker-a", 1))));

    let cache = cache_assignment(0, "broker-b", 1);
    assert!(owned.apply(&cache.key.clone(), Some(cache)));

    assert_eq!(owned.len(), 2);
    assert_eq!(
        owned.get(&key(0)).map(|a| a.leader.as_str()),
        Some("broker-a")
    );
}

/// A control plane that predates cache placement sends no kind at all, and the
/// only safe reading of that silence is the kind everything used to be.
#[test]
fn an_assignment_without_a_kind_is_a_stream() {
    let json = r#"{
        "tenant_id": "t1",
        "namespace": "ns",
        "stream": "orders",
        "shard": 3,
        "leader": "broker-a",
        "generation": 7,
        "state": "active"
    }"#;
    let assignment: ShardAssignment = serde_json::from_str(json).expect("legacy assignment");

    assert_eq!(assignment.key.kind, ShardKind::Stream);
    assert_eq!(assignment.key.shard, 3);
    assert_eq!(
        assignment.routing,
        felix_wire::routing::ShardRouting::Modulo,
        "a control plane that predates routing only ever had modulo streams"
    );
}

/// A Raft shard's target decodes as the control plane sends it, and an
/// item from a control plane that predates targets has none.
#[test]
fn an_assignment_carries_a_raft_target_when_sent() {
    let old = r#"{"tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
        "leader": "broker-a", "generation": 1, "state": "active"}"#;
    let old: ShardAssignment = serde_json::from_str(old).expect("an item without a target");
    assert_eq!(old.target, None);
    assert!(
        !serde_json::to_string(&old)
            .expect("encode")
            .contains("target")
    );

    let new = r#"{"tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
        "leader": "broker-a", "generation": 1, "state": "active",
        "target": {"version": {"incarnation": 2, "counter": 5},
                   "members": {"broker-a": 11, "broker-b": 12}}}"#;
    let new: ShardAssignment = serde_json::from_str(new).expect("an item with a target");
    let target = new.target.expect("a target");
    assert_eq!(
        target.version,
        RaftTargetVersion {
            incarnation: 2,
            counter: 5
        }
    );
    assert_eq!(
        target.members.into_iter().collect::<Vec<_>>(),
        [("broker-a".to_string(), 11), ("broker-b".to_string(), 12)]
    );
}

/// The formed mark decodes as the control plane sends it. An item without
/// one, as every control plane that predates it sends, has none and encodes
/// without the field.
#[test]
fn an_assignment_carries_the_formed_mark_when_sent() {
    let old = r#"{"tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
        "leader": "broker-a", "generation": 1, "state": "active"}"#;
    let old: ShardAssignment = serde_json::from_str(old).expect("an item without a mark");
    assert_eq!(old.raft_formed, None);
    assert!(
        !serde_json::to_string(&old)
            .expect("encode")
            .contains("raft_formed")
    );

    let new = r#"{"tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
        "leader": "broker-a", "generation": 1, "state": "active",
        "raft_formed": {"incarnation": 2, "epoch": 1}}"#;
    let new: ShardAssignment = serde_json::from_str(new).expect("an item with a mark");
    assert_eq!(
        new.raft_formed,
        Some(super::RaftFormed {
            incarnation: 2,
            epoch: 1
        })
    );
}

#[test]
fn an_assignment_carries_its_streams_routing() {
    let json = r#"{
        "tenant_id": "t1",
        "namespace": "ns",
        "stream": "orders",
        "shard": 3,
        "leader": "broker-a",
        "generation": 7,
        "state": "active",
        "routing": "jump_hash"
    }"#;
    let assignment: ShardAssignment = serde_json::from_str(json).expect("assignment");
    assert_eq!(
        assignment.routing,
        felix_wire::routing::ShardRouting::JumpHash
    );
}

/// A changes page and then a snapshot from behind what the broker applied, as
/// a lagging Raft member answers, roll nothing back. Resnapshotting at once
/// would replace the broker's ownership with the member's older view.
#[tokio::test]
async fn an_answer_from_behind_the_checkpoint_rolls_nothing_back() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::{Json, Router, routing::get};

    let snapshots = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get({
                let snapshots = Arc::clone(&snapshots);
                move || async move {
                    // The first answer is current; every later one is a
                    // member that has not applied the assignment yet.
                    if snapshots.fetch_add(1, Ordering::SeqCst) == 0 {
                        Json(serde_json::json!({
                            "items": [{
                                "tenant_id": "t1", "namespace": "ns", "stream": "orders",
                                "shard": 0, "leader": "b1", "generation": 2, "state": "active"
                            }],
                            "next_seq": 10
                        }))
                    } else {
                        Json(serde_json::json!({ "items": [], "next_seq": 3 }))
                    }
                }
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get(|| async { Json(serde_json::json!({ "items": [], "next_seq": 4 })) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(10),
        None,
        false,
        None,
        shutdown.clone(),
    ));

    // Many polls' worth: each one answers from behind the checkpoint.
    tokio::time::sleep(Duration::from_millis(300)).await;
    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();

    assert!(
        snapshots.load(Ordering::SeqCst) >= 1,
        "the watch never seeded"
    );
    assert_eq!(
        ownership.read().await.get(&key(0)).map(|a| a.generation),
        Some(2),
        "an answer from behind the checkpoint replaced the broker's ownership",
    );
}

/// The set the watch says came right before shard 0's current assignment.
fn prior_leader(owned: &ShardOwnership) -> Option<Option<String>> {
    owned
        .priors()
        .get(&crate::shards::routing::to_router_key(&key(0)))
        .map(|prior| prior.before.as_ref().map(|set| set.leader.clone()))
}

/// **The set before a route is known only from the step right before it.**
/// A joint fence leaves that set, so a generation the watch skipped, or a
/// snapshot it did not see the step into, leaves it unknown rather than
/// guessed from an older one.
#[test]
fn the_set_before_is_known_only_from_the_generation_right_before() {
    let mut owned = ShardOwnership::default();
    owned.apply(&key(0), Some(assignment(0, "broker-a", 4)));
    owned.apply(&key(0), Some(assignment(0, "broker-b", 5)));
    assert_eq!(prior_leader(&owned), Some(Some("broker-a".into())));

    // The same snapshot again keeps it; a later one it skipped into drops it.
    owned.reset(vec![assignment(0, "broker-b", 5)]);
    assert_eq!(prior_leader(&owned), Some(Some("broker-a".into())));
    owned.reset(vec![assignment(0, "broker-c", 7)]);
    assert_eq!(prior_leader(&owned), None);

    owned.apply(&key(0), Some(assignment(0, "broker-a", 9)));
    assert_eq!(prior_leader(&owned), None);
}

/// **A rename past a ballot keeps the set before when the control plane names
/// the generation it replaced** (#2024). The control plane adopted broker-a
/// at 23, a withdrawn standing left ballot 24, and placement named broker-a
/// again at 25. Nothing was recorded at 24, so the set before 25 is the one
/// at 23. Without the name the jump reads as an adoption and stays unknown,
/// and a name that is not the held generation proves nothing.
#[test]
fn a_rename_past_a_ballot_keeps_the_set_it_replaced() {
    let renamed = |previous: Option<u64>| ShardAssignment {
        previous_generation: previous,
        ..assignment(0, "broker-b", 25)
    };
    for (previous, expected) in [
        (Some(23), Some(Some("broker-a".to_string()))),
        (None, None),
        (Some(22), None),
    ] {
        let mut owned = ShardOwnership::default();
        owned.apply(&key(0), Some(assignment(0, "broker-a", 23)));
        owned.apply(&key(0), Some(renamed(previous)));
        assert_eq!(prior_leader(&owned), expected, "named {previous:?}");

        let mut owned = ShardOwnership::default();
        owned.apply(&key(0), Some(assignment(0, "broker-a", 23)));
        owned.reset(vec![renamed(previous)]);
        assert_eq!(
            prior_leader(&owned),
            expected,
            "a snapshot, named {previous:?}"
        );
    }

    let json = serde_json::json!({
        "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
        "leader": "broker-b", "generation": 25, "state": "active",
        "previous_generation": 23,
    });
    let parsed: ShardAssignment = serde_json::from_value(json).expect("assignment");
    assert_eq!(parsed.previous_generation, Some(23));
}

/// **A broker reseeded from a snapshot takes the set before from the item**
/// (#2024). The control plane cut shard 0 over from broker-a at 1 to broker-b
/// at 2, and broker-b restarted: its watch holds nothing, so only the
/// snapshot can say what came before. An item without `previous`, from an
/// older control plane or after the change left the log, leaves it unknown,
/// and a `previous` that is not right before the item proves nothing.
#[test]
fn a_reseeded_watch_takes_the_set_before_from_the_snapshot() {
    let item = |previous: Option<serde_json::Value>| {
        let mut json = serde_json::json!({
            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
            "leader": "broker-b", "replicas": ["broker-a", "broker-c"],
            "generation": 2, "state": "active",
        });
        if let Some(previous) = previous {
            json["previous"] = previous;
        }
        serde_json::from_value::<super::SnapshotItem>(json).expect("item")
    };
    let before = |generation: u64| {
        serde_json::json!({
            "generation": generation, "leader": "broker-a",
            "replicas": ["broker-b", "broker-c"],
        })
    };
    for (previous, expected) in [
        (Some(before(1)), Some(Some("broker-a".to_string()))),
        (None, None),
        (Some(before(0)), None),
    ] {
        let mut owned = ShardOwnership::default();
        let (items, first, previous) = super::seed_of(vec![item(previous)]);
        owned.reset_from_control_plane(items, &first, &previous);
        assert_eq!(prior_leader(&owned), expected);
    }
}

/// **A first assignment has nothing before it**, unless the same incarnation
/// carries on from a deleted stream's logs.
#[test]
fn a_first_assignment_has_no_set_before() {
    let mut first = assignment(0, "broker-a", 12);
    first.incarnation = 3;
    let mut owned = ShardOwnership::default();
    owned.assign_afresh(&key(0), first.clone());
    assert_eq!(prior_leader(&owned), Some(None));

    let mut again = first;
    again.generation = 20;
    owned.assign_afresh(&key(0), again);
    assert_eq!(prior_leader(&owned), None);
}

/// **A recreate at incarnation 0 is never first**, even when this broker no
/// longer holds the deleted stream's assignment (a restart or snapshot between
/// the delete and the recreate). Its logs carry on from the deleted stream's.
#[test]
fn an_incarnation_zero_assignment_is_never_first() {
    let mut owned = ShardOwnership::default();
    owned.assign_afresh(&key(0), assignment(0, "broker-a", 0));
    assert_eq!(prior_leader(&owned), None);
}

/// **A snapshot item marked as a shard's first assignment has nothing before
/// it**, on the terms an `assigned` change has: not at incarnation 0, and not
/// at an incarnation this broker already held (#1872).
#[test]
fn a_snapshot_marked_first_has_no_set_before() {
    let marked = felix_common::random::HashSet::from_iter([key(0)]);
    let mut first = assignment(0, "broker-a", 12);
    first.incarnation = 3;

    let mut owned = ShardOwnership::default();
    owned.reset_marked(vec![first.clone()], &marked);
    assert_eq!(prior_leader(&owned), Some(None));

    let mut owned = ShardOwnership::default();
    owned.reset_marked(vec![assignment(0, "broker-a", 0)], &marked);
    assert_eq!(prior_leader(&owned), None, "incarnation 0 is never first");

    let mut owned = ShardOwnership::default();
    let mut held = first.clone();
    held.generation = 11;
    held.leader = "broker-z".to_string();
    owned.apply(&key(0), Some(held));
    owned.reset_marked(vec![first], &marked);
    assert_eq!(
        prior_leader(&owned),
        Some(Some("broker-z".into())),
        "the set this broker held at the same incarnation came before"
    );
}

/// **An unmarked snapshot item records nothing before it** (#1872). A
/// failover's new leader that learns its shard from a snapshot has no record
/// of the set it leaves; reading the item as a first assignment would fence
/// the new set alone while a majority of the old one still acknowledges.
/// What an older control plane sends is unmarked.
#[test]
fn an_unmarked_snapshot_item_is_not_first() {
    let item = |marked: Option<bool>| {
        let mut json = serde_json::json!({
            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
            "leader": "broker-b", "replicas": ["broker-c", "broker-d"],
            "generation": 12, "state": "active", "incarnation": 3,
        });
        if let Some(marked) = marked {
            json["first_assignment"] = marked.into();
        }
        serde_json::from_value::<super::SnapshotItem>(json).expect("item")
    };
    assert!(!item(None).first_assignment);
    assert!(!item(Some(false)).first_assignment);
    let marked = item(Some(true));
    assert!(marked.first_assignment);
    assert_eq!(marked.assignment.generation, 12);

    let mut owned = ShardOwnership::default();
    owned.reset(vec![item(None).assignment]);
    assert_eq!(prior_leader(&owned), None);
}

/// The watch needs nothing from the control plane but the link: a link that
/// answers a snapshot seeds ownership with no socket involved.
#[tokio::test]
async fn a_fake_link_drives_the_watch() {
    use crate::test_support::fake_link::FakeLink;

    let link = FakeLink::default()
        .reply(
            "assignment_snapshot",
            serde_json::json!({
                "items": [{
                    "tenant_id": "t1", "namespace": "ns", "stream": "orders",
                    "shard": 0, "leader": "b1", "generation": 2, "state": "active"
                }],
                "next_seq": 10
            }),
        )
        .reply(
            "assignment_changes",
            serde_json::json!({ "items": [], "next_seq": 10 }),
        );
    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        link.clone(),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(10),
        None,
        false,
        None,
        shutdown.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(100)).await;
    shutdown.cancel();
    watch.await.expect("watch");

    assert_eq!(
        ownership.read().await.get(&key(0)).map(|a| a.generation),
        Some(2),
    );
    assert_eq!(link.calls()[0], "assignment_snapshot");
}

/// A renewal after a surrender waits for routes that reach the feed head it
/// was accepted at (#1955). The watch is mid long-poll, which the control
/// plane holds as one lost in a partition would be; it asks again at once
/// without the hold. The first answers come from a member that has not
/// applied the move: newer than the renewal, and short of its head, they
/// confirm nothing. The caught-up answer moves the shard and confirms it.
#[tokio::test]
async fn a_renewal_after_a_surrender_waits_for_the_feed_head_it_was_accepted_at() {
    use axum::extract::Query;
    use axum::{Json, Router, routing::get};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let caught_up = Arc::new(AtomicBool::new(false));
    let lagging_answers = Arc::new(AtomicUsize::new(0));
    let (up, lagging) = (Arc::clone(&caught_up), Arc::clone(&lagging_answers));
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get(|| async {
                Json(serde_json::json!({
                    "items": [{
                        "tenant_id": "t1", "namespace": "ns", "stream": "orders",
                        "shard": 0, "leader": "b1", "generation": 2, "state": "active"
                    }],
                    "next_seq": 10
                }))
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get(move |Query(query): Query<HashMap<String, String>>| {
                let (up, lagging) = (Arc::clone(&up), Arc::clone(&lagging));
                async move {
                    if query.get("wait_ms").map(String::as_str) != Some("0") {
                        std::future::pending::<()>().await;
                    }
                    if !up.load(Ordering::Acquire) {
                        lagging.fetch_add(1, Ordering::AcqRel);
                        return Json(serde_json::json!({ "items": [], "next_seq": 10 }));
                    }
                    Json(serde_json::json!({
                        "items": [{
                            "seq": 10,
                            "key": { "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0 },
                            "assignment": {
                                "tenant_id": "t1", "namespace": "ns", "stream": "orders",
                                "shard": 0, "leader": "b2", "generation": 3, "state": "active"
                            }
                        }],
                        "next_seq": 11
                    }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
        60,
    )));
    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(10),
        Some(Arc::clone(&lease)),
        false,
        None,
        shutdown.clone(),
    ));
    let seeded = async {
        while ownership.read().await.get(&key(0)).is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), seeded)
        .await
        .expect("the watch never seeded");
    // Let the watch settle into its held long-poll.
    tokio::time::sleep(Duration::from_millis(50)).await;

    lease.renew();
    lease.surrender();
    lease.renew_at(lease.now(), Some(11));
    let current = |owned: &ShardOwnership| {
        lease.routes_current(owned.as_of().expect("answered"), owned.checkpoint());
    };
    current(&*ownership.read().await);
    assert!(
        !lease.is_valid_now(),
        "routes from before the renewal confirmed it"
    );

    let asked = async {
        while lagging_answers.load(Ordering::Acquire) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), asked)
        .await
        .expect("the watch kept waiting on its held poll");
    current(&*ownership.read().await);
    assert!(
        !lease.is_valid_now(),
        "a member that has not applied the move confirmed the renewal"
    );

    caught_up.store(true, Ordering::Release);
    let moved = async {
        while ownership.read().await.get(&key(0)).map(|a| a.generation) != Some(3) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), moved)
        .await
        .expect("the watch never caught up");
    current(&*ownership.read().await);
    assert!(
        lease.is_valid_now(),
        "the caught-up routes did not confirm the lease"
    );

    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();
}

/// **A target withheld when read is read again.** The control plane decides
/// withholding at read time and writes no change when the gate opens, so a
/// withheld change, once past the checkpoint, is never sent again. The
/// watch of a Raft broker takes a snapshot until no target is withheld.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_withheld_target_is_read_again_until_it_is_not() {
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::{Json, Router, routing::get};

    let shard = |extra: serde_json::Value| {
        let mut item = serde_json::json!({
            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
            "leader": "b1", "replicas": [], "generation": 2, "state": "active"
        });
        item.as_object_mut()
            .expect("object")
            .extend(extra.as_object().expect("object").clone());
        item
    };
    // The gate opens once the withheld change has been served.
    let open = Arc::new(AtomicBool::new(false));
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get({
                let open = Arc::clone(&open);
                move || async move {
                    let opened = open.load(Ordering::SeqCst);
                    let item = if opened {
                        shard(serde_json::json!({ "target": {
                            "version": { "incarnation": 1, "counter": 1 },
                            "members": { "b1": 7 }
                        }}))
                    } else {
                        shard(serde_json::json!({}))
                    };
                    let next_seq = if opened { 11 } else { 10 };
                    Json(serde_json::json!({ "items": [item], "next_seq": next_seq }))
                }
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get({
                let open = Arc::clone(&open);
                move |axum::extract::Query(query): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    // The target's write, read while a broker had not acked.
                    if query.get("since").map(String::as_str) == Some("10") {
                        open.store(true, Ordering::SeqCst);
                        return Json(serde_json::json!({
                            "items": [{
                                "seq": 10,
                                "op": "updated",
                                "key": { "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0 },
                                "assignment": shard(serde_json::json!({ "targets_withheld": true })),
                            }],
                            "next_seq": 11
                        }));
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Json(serde_json::json!({ "items": [], "next_seq": 11 }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(10),
        None,
        true,
        None,
        shutdown.clone(),
    ));
    let got = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Some(target) = ownership
                .read()
                .await
                .get(&key(0))
                .and_then(|held| held.target.clone())
            {
                return target;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();
    let target = got.expect("the target withheld at read time never reached the broker");
    assert_eq!(target.members.get("b1"), Some(&7));
    assert!(
        open.load(Ordering::SeqCst),
        "the withheld change was served"
    );
}

/// **A target written right after a change that moved nothing here comes
/// through the watch, not the interval (#3339).** After a set change the
/// control plane writes each broker's copy id in place; the first moves
/// nothing on a broker that holds no target, and the one that completes the
/// target lands right after. The interval is far longer than the wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_target_right_after_a_change_that_moved_nothing_is_not_held_to_the_interval() {
    use axum::{Json, Router, routing::get};

    let shard = |extra: serde_json::Value| {
        let mut item = serde_json::json!({
            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
            "leader": "b1", "replicas": ["b2"], "generation": 2, "state": "active"
        });
        item.as_object_mut()
            .expect("object")
            .extend(extra.as_object().expect("object").clone());
        item
    };
    let change = move |seq: u64, extra: serde_json::Value| {
        serde_json::json!({
            "items": [{
                "seq": seq,
                "op": "updated",
                "key": { "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0 },
                "assignment": shard(extra),
            }],
            "next_seq": seq + 1
        })
    };
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get(move || async move {
                Json(serde_json::json!({ "items": [shard(serde_json::json!({}))], "next_seq": 10 }))
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get(
                move |axum::extract::Query(query): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    match query.get("since").map(String::as_str) {
                        // The first copy id: the same view again.
                        Some("10") => Json(change(10, serde_json::json!({}))),
                        // The second completes the target.
                        Some("11") => Json(change(
                            11,
                            serde_json::json!({ "target": {
                                "version": { "incarnation": 1, "counter": 1 },
                                "members": { "b1": 7, "b2": 8 }
                            }}),
                        )),
                        _ => {
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            Json(serde_json::json!({ "items": [], "next_seq": 12 }))
                        }
                    }
                },
            ),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_secs(60),
        None,
        true,
        None,
        shutdown.clone(),
    ));
    let got = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(target) = ownership
                .read()
                .await
                .get(&key(0))
                .and_then(|held| held.target.clone())
            {
                return target;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();
    let target = got.expect("the target waited for the watch interval");
    assert_eq!(target.members.get("b2"), Some(&8));
}

/// **Re-reads back off and stop once every target-less shard has a
/// target.** A shard whose target is held but withheld (a registered broker
/// still down after a restore) is no reason to keep snapshotting.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn withheld_rereads_back_off_and_stop_once_every_untargeted_shard_has_one() {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::{Json, Router, routing::get};

    const REREADS: usize = 3;
    let item = |shard: u32, target: Option<u64>| {
        let mut item = serde_json::json!({
            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": shard,
            "leader": "b1", "replicas": [], "generation": 2, "state": "active"
        });
        match target {
            Some(counter) => {
                item["target"] = serde_json::json!({
                    "version": { "incarnation": 1, "counter": counter },
                    "members": { "b1": 7 }
                });
            }
            None => item["targets_withheld"] = serde_json::json!(true),
        }
        item
    };
    let snapshots: Arc<Mutex<Vec<std::time::Instant>>> = Arc::default();
    let withheld_once = Arc::new(AtomicBool::new(false));
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get({
                let snapshots = Arc::clone(&snapshots);
                move || async move {
                    let mut open_untargeted = item(1, None);
                    open_untargeted["targets_withheld"] = false.into();
                    let mut at = snapshots.lock().expect("snapshots");
                    at.push(std::time::Instant::now());
                    let body = match at.len() {
                        // Shard 0 has its target; shard 1 none yet.
                        1 => serde_json::json!({
                            "items": [item(0, Some(1)), open_untargeted.clone()],
                            "next_seq": 10
                        }),
                        // Both withheld while a broker has not acked.
                        n if n <= 1 + REREADS => serde_json::json!({
                            "items": [item(0, None), item(1, None)],
                            "next_seq": 11
                        }),
                        // Shard 1's target is out; shard 0 stays withheld.
                        _ => serde_json::json!({
                            "items": [item(0, None), item(1, Some(1))],
                            "next_seq": 11
                        }),
                    };
                    Json(body)
                }
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get({
                let withheld_once = Arc::clone(&withheld_once);
                move |axum::extract::Query(query): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    if query.get("since").map(String::as_str) == Some("10")
                        && !withheld_once.swap(true, Ordering::SeqCst)
                    {
                        let change = |shard: u32| {
                            serde_json::json!({
                                "seq": 10,
                                "op": "updated",
                                "key": { "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": shard },
                                "assignment": item(shard, None),
                            })
                        };
                        return Json(serde_json::json!({
                            "items": [change(0), change(1)],
                            "next_seq": 11
                        }));
                    }
                    // A long-poll that honours the wait it was given.
                    let wait = query
                        .get("wait_ms")
                        .and_then(|ms| ms.parse::<u64>().ok())
                        .unwrap_or(0)
                        .min(3_000);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                    Json(serde_json::json!({ "items": [], "next_seq": 11 }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(100),
        None,
        true,
        None,
        shutdown.clone(),
    ));
    let targeted = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if ownership
                .read()
                .await
                .get(&key(1))
                .is_some_and(|held| held.target.is_some())
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    // Long enough for several more re-reads at the first interval.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();
    targeted.expect("shard 1 never got its target");

    let at = snapshots.lock().expect("snapshots").clone();
    assert_eq!(
        at.len(),
        2 + REREADS,
        "re-read after every target-less shard had a target"
    );
    let gaps: Vec<Duration> = at.windows(2).skip(1).map(|w| w[1] - w[0]).collect();
    assert!(
        gaps.windows(2)
            .all(|w| w[1] > w[0] + Duration::from_millis(50)),
        "re-reads did not back off: {gaps:?}"
    );
    let held = ownership.read().await;
    assert!(
        held.awaiting_reread().next().is_none(),
        "a shard with a held target keeps the re-reads going"
    );
    assert!(held.get(&key(0)).expect("shard 0").targets_withheld);
    assert!(
        held.get(&key(0)).expect("shard 0").target.is_some(),
        "held target kept"
    );
}

/// How long until the next re-read, `None` when none is scheduled.
fn next_reread(reread: &Reread) -> Option<Duration> {
    reread
        .next_at()
        .map(|at| at.duration_since(tokio::time::Instant::now()))
}

/// Takes re-reads as they fall due until `for_` has passed, with `waiting`
/// still waiting after each, and answers how many it took.
async fn reread_for(reread: &mut Reread, for_: Duration, waiting: &[ShardKey]) -> usize {
    let until = tokio::time::Instant::now() + for_;
    let mut taken = 0;
    while let Some(at) = reread.next_at().filter(|at| *at <= until) {
        tokio::time::sleep_until(at).await;
        assert!(reread.due());
        reread.taken();
        reread.observe(waiting.iter());
        taken += 1;
    }
    tokio::time::sleep_until(until).await;
    taken
}

/// **A shard that starts waiting is read for at the first interval, however
/// long another has been stuck.** Otherwise one move that never finishes
/// costs every later one [`MAX_REREAD`].
#[tokio::test(start_paused = true)]
async fn a_newly_waiting_shard_restarts_the_reread_backoff() {
    let first = Duration::from_secs(1);
    let mut reread = Reread::new(first);
    reread.observe([key(0)].iter());
    reread_for(&mut reread, Duration::from_secs(300), &[key(0)]).await;
    reread.taken();
    reread.observe([key(0)].iter());
    assert_eq!(next_reread(&reread), Some(MAX_REREAD));

    let both = [key(0), key(1)];
    reread.observe(both.iter());
    assert_eq!(next_reread(&reread), Some(first));
    tokio::time::sleep(first).await;
    reread.taken();
    reread.observe(both.iter());
    assert_eq!(next_reread(&reread), Some(first * 2));

    // Shard 1 is done: shard 0 goes on at its own pace.
    reread.observe([key(0)].iter());
    assert_eq!(next_reread(&reread), Some(MAX_REREAD));
    reread.observe(std::iter::empty());
    assert_eq!(next_reread(&reread), None);
}

/// A shard that waits, stops and waits again carries its backoff on, beside a
/// stuck shard or alone. One that has been quiet for [`MAX_REREAD`] starts over.
#[tokio::test(start_paused = true)]
async fn a_flapping_shard_does_not_hold_rereads_at_the_first_interval() {
    let first = Duration::from_secs(1);
    for stuck in [&[][..], &[key(0)][..]] {
        let mut reread = Reread::new(first);
        let flapping: Vec<ShardKey> = stuck.iter().cloned().chain([key(1)]).collect();
        let mut taken = 0;
        for _ in 0..100 {
            reread.observe(flapping.iter());
            taken += reread_for(&mut reread, first, &flapping).await;
            reread.observe(stuck.iter());
            taken += reread_for(&mut reread, first * 2, stuck).await;
        }
        // 300 seconds at one read each MAX_REREAD, and the steps up to it.
        assert!(taken <= 16, "{taken} re-reads beside {} stuck", stuck.len());

        reread.observe(stuck.iter());
        tokio::time::sleep(MAX_REREAD).await;
        reread.observe(stuck.iter());
        reread.observe(flapping.iter());
        assert!(next_reread(&reread) <= Some(first));
    }
}

/// **A re-read that fails is tried again on the backoff.** Nothing else asks:
/// the feed is silent, so the next request is a whole long poll.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_reread_is_retried_without_waiting_out_a_long_poll() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::response::IntoResponse;
    use axum::{Json, Router, http::StatusCode, routing::get};

    let snapshots = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get({
                let snapshots = Arc::clone(&snapshots);
                move || async move {
                    let voters = match snapshots.fetch_add(1, Ordering::SeqCst) {
                        0 => serde_json::json!({ "b1": 1, "b2": 2 }),
                        1 | 2 => return StatusCode::SERVICE_UNAVAILABLE.into_response(),
                        _ => serde_json::json!({ "b0": 4, "b1": 1 }),
                    };
                    Json(serde_json::json!({
                        "items": [{
                            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
                            "leader": "b0", "replicas": ["b1"], "generation": 1,
                            "state": "active",
                            "raft_voters": { "incarnation": 0, "epoch": 0, "members": voters }
                        }],
                        "next_seq": 10
                    }))
                    .into_response()
                }
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get(
                |axum::extract::Query(query): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    let wait = query
                        .get("wait_ms")
                        .and_then(|ms| ms.parse::<u64>().ok())
                        .unwrap_or(0);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                    Json(serde_json::json!({ "items": [], "next_seq": 10 }))
                },
            ),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(100),
        None,
        true,
        None,
        shutdown.clone(),
    ));
    let settled = tokio::time::timeout(LONG_POLL_WAIT / 2, async {
        loop {
            let held = ownership.read().await;
            if held.get(&key(0)).is_some() && held.awaiting_reread().next().is_none() {
                return;
            }
            drop(held);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();
    settled.expect("the failed re-read was not tried again");
}

/// **A renewal that cancels a re-read gets a plain poll, and the re-read goes
/// out right after.** An urgent request is not cancelled, so sending it as a
/// snapshot would hold the renewal for as long as a full read takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_urgent_request_after_a_cancelled_reread_is_a_plain_poll() {
    use std::sync::Mutex;

    use axum::{Json, Router, routing::get};

    let requests: Arc<Mutex<Vec<&'static str>>> = Arc::default();
    let rereading = Arc::new(Notify::new());
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get({
                let (requests, rereading) = (Arc::clone(&requests), Arc::clone(&rereading));
                move || async move {
                    let nth = {
                        let mut requests = requests.lock().expect("requests");
                        requests.push("snapshot");
                        requests.iter().filter(|r| **r == "snapshot").count()
                    };
                    // The first re-read is held until the watch drops it.
                    if nth == 2 {
                        rereading.notify_one();
                        std::future::pending::<()>().await;
                    }
                    Json(serde_json::json!({
                        "items": [{
                            "tenant_id": "t1", "namespace": "ns", "stream": "orders", "shard": 0,
                            "leader": "b0", "replicas": ["b1"], "generation": 1,
                            "state": "active",
                            "raft_voters": {
                                "incarnation": 0, "epoch": 0, "members": { "b1": 1, "b2": 2 }
                            }
                        }],
                        "next_seq": 10
                    }))
                }
            }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get({
                let requests = Arc::clone(&requests);
                move |axum::extract::Query(query): axum::extract::Query<
                    std::collections::HashMap<String, String>,
                >| async move {
                    requests.lock().expect("requests").push("poll");
                    let wait = query
                        .get("wait_ms")
                        .and_then(|ms| ms.parse::<u64>().ok())
                        .unwrap_or(0);
                    tokio::time::sleep(Duration::from_millis(wait)).await;
                    Json(serde_json::json!({ "items": [], "next_seq": 10 }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    let lease = Arc::new(crate::cluster::lease::LeaseState::new(Duration::from_secs(
        30,
    )));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::new(RwLock::new(ShardOwnership::default())),
        Arc::new(Notify::new()),
        Duration::from_millis(100),
        Some(Arc::clone(&lease)),
        true,
        None,
        shutdown.clone(),
    ));
    tokio::time::timeout(Duration::from_secs(10), rereading.notified())
        .await
        .expect("no re-read went out");
    let before = requests.lock().expect("requests").len();
    lease.want_view();
    let followed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let after = requests.lock().expect("requests")[before..].to_vec();
            if after.len() >= 2 {
                return after;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    shutdown.cancel();
    watch.await.expect("watch");
    server.abort();
    let followed = followed.expect("the watch stopped asking");
    assert_eq!(followed[..2], ["poll", "snapshot"]);
}

/// Both assignment answers name encrypting tenants before the assignments
/// beside them are taken, so no shard opens on them first.
#[tokio::test]
async fn an_encrypting_tenant_is_told_before_its_assignment_is_taken() {
    use axum::{Json, Router, routing::get};

    let assignment = |tenant: &str| {
        serde_json::json!({
            "tenant_id": tenant, "namespace": "ns", "stream": "orders",
            "shard": 0, "leader": "b1", "generation": 1, "state": "active"
        })
    };
    let snapshot = serde_json::json!({
        "items": [assignment("a")], "next_seq": 1, "encrypting_tenants": ["a"],
    });
    let page = serde_json::json!({
        "items": [{
            "seq": 1, "op": "assigned",
            "key": { "tenant_id": "b", "namespace": "ns", "stream": "orders", "shard": 0 },
            "assignment": assignment("b"),
        }],
        "next_seq": 2, "encrypting_tenants": ["b"],
    });
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get(move || async move { Json(snapshot) }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get(move || async move { Json(page) }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    let told: Arc<std::sync::Mutex<Vec<(String, u64)>>> = Arc::default();
    let encrypts: Option<TenantEncrypts> = Some(Arc::new({
        let told = Arc::clone(&told);
        // The count moves with every assignment taken.
        let changes = ownership.read().await.changes();
        move |tenant: &str, _| {
            told.lock()
                .unwrap()
                .push((tenant.to_owned(), changes.load(Ordering::SeqCst)));
        }
    }));
    let link = felix_replication::controlplane_link::HttpControlPlaneLink::new(
        reqwest::Client::new(),
        &format!("http://{addr}"),
    );
    let before = ownership.read().await.changes().load(Ordering::SeqCst);
    super::snapshot(&link, None, &ownership, &encrypts, 0)
        .await
        .expect("snapshot");
    let seeded = ownership.read().await.changes().load(Ordering::SeqCst);
    assert!(seeded > before);
    super::poll(&link, None, &ownership, &encrypts, 1, Duration::ZERO)
        .await
        .expect("poll");
    server.abort();
    assert_eq!(
        *told.lock().unwrap(),
        [("a".to_owned(), before), ("b".to_owned(), seeded)]
    );
}

/// A `Progress::Behind` poll reached the control plane, so it refreshes
/// `admitted_as_of` and invokes the admission refresher without advancing
/// `as_of` or `checkpoint` (#2927).
#[tokio::test]
async fn a_behind_poll_refreshes_admissions_without_advancing_as_of() {
    use axum::{Json, Router, routing::get};
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    let behind_hits = Arc::new(AtomicUsize::new(0));
    let router = Router::new()
        .route(
            "/v1/shard-assignments/snapshot",
            get(|| async { Json(serde_json::json!({ "items": [], "next_seq": 10 })) }),
        )
        .route(
            "/v1/shard-assignments/changes",
            get({
                let behind_hits = Arc::clone(&behind_hits);
                move || async move {
                    behind_hits.fetch_add(1, Ordering::SeqCst);
                    // Lower than the snapshot's next_seq (10): watch classifies as Progress::Behind.
                    Json(serde_json::json!({ "items": [], "next_seq": 5 }))
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });

    let refreshes: Arc<Mutex<Vec<tokio::time::Instant>>> = Arc::default();
    let ownership = Arc::new(RwLock::new(ShardOwnership::default()));
    ownership.write().await.set_admit_refresh(Arc::new({
        let refreshes = Arc::clone(&refreshes);
        move |started| refreshes.lock().expect("refreshes").push(started)
    }));
    let shutdown = CancellationToken::new();
    let watch = tokio::spawn(run(
        felix_replication::controlplane_link::HttpControlPlaneLink::new(
            reqwest::Client::new(),
            &format!("http://{addr}"),
        ),
        None,
        Arc::clone(&ownership),
        Arc::new(Notify::new()),
        Duration::from_millis(15),
        None,
        true,
        None,
        shutdown.clone(),
    ));

    // Wait for the initial snapshot (seq 10) plus at least two Behind polls.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if behind_hits.load(Ordering::SeqCst) >= 2
                && refreshes.lock().expect("refreshes").len() >= 3
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Behind polls should keep refreshing admissions");

    shutdown.cancel();
    let _ = watch.await;
    server.abort();

    let owned = ownership.read().await;
    let first_as_of = owned.as_of().expect("snapshot recorded as_of");
    let admitted = owned.admitted_as_of().expect("admitted_as_of");
    assert_eq!(
        owned.checkpoint(),
        Some(10),
        "Behind must not change checkpoint"
    );
    assert!(
        admitted > first_as_of,
        "Behind poll must advance admitted_as_of ({admitted:?}) past snapshot as_of ({first_as_of:?})"
    );
}
