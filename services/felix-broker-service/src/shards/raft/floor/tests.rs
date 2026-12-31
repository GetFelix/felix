use felix_storage::log::Index;
use reqwest::StatusCode;

use super::*;
use crate::shards::ShardKind;
use crate::test_support::fake_link::FakeLink;

mod control_plane;

fn key(stream: &str) -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: stream.to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    }
}

/// A group at epoch 0, as every group is until it re-forms.
impl From<(ShardKey, u64, LogPoint)> for Led {
    fn from((key, incarnation, at): (ShardKey, u64, LogPoint)) -> Self {
        Led {
            key,
            incarnation,
            epoch: 0,
            at,
            voters: None,
            formed: false,
        }
    }
}

fn at(term: u64, index: u64) -> LogPoint {
    LogPoint {
        term,
        index: Index::new(index),
    }
}

/// What each sent request carried, as (stream, incarnation, index).
fn sent(link: &FakeLink) -> Vec<Vec<(String, u64, u64)>> {
    link.floors()
        .iter()
        .map(|batch| {
            batch
                .iter()
                .map(|floor| (floor.key.stream.clone(), floor.incarnation, floor.index))
                .collect()
        })
        .collect()
}

fn accepting() -> FakeLink {
    FakeLink::default().reply("report_raft_floors", serde_json::json!({ "raised": 0 }))
}

#[tokio::test]
async fn one_request_carries_every_moved_group_and_none_goes_when_nothing_moved() {
    let link = accepting();
    let mut floors = Floors::default();
    let led = || vec![(key("a"), 1, at(1, 5)), (key("b"), 1, at(1, 9))];

    tick(&mut floors, led(), &link, "n1", None).await;
    tick(&mut floors, led(), &link, "n1", None).await;

    assert_eq!(sent(&link), [vec![("a".into(), 1, 5), ("b".into(), 1, 9)]]);
}

#[tokio::test]
async fn a_refused_report_is_sent_again_and_cleared_by_a_200() {
    let link = accepting().status("report_raft_floors", StatusCode::CONFLICT);
    let mut floors = Floors::default();
    // Idle: neither group commits anything across the ticks.
    let led = || vec![(key("a"), 1, at(1, 5)), (key("b"), 1, at(1, 9))];

    tick(&mut floors, led(), &link, "n1", None).await;
    tick(&mut floors, led(), &link, "n1", None).await;
    link.clear_status("report_raft_floors");
    tick(&mut floors, led(), &link, "n1", None).await;
    tick(&mut floors, led(), &link, "n1", None).await;

    let both = vec![("a".into(), 1, 5), ("b".into(), 1, 9)];
    assert_eq!(sent(&link), [both.clone(), both.clone(), both]);
}

#[tokio::test]
async fn an_unreachable_control_plane_leaves_the_floors_owed() {
    // No reply set: the fake answers 503.
    let link = FakeLink::default();
    let mut floors = Floors::default();

    tick(
        &mut floors,
        vec![(key("a"), 1, at(1, 5))],
        &link,
        "n1",
        None,
    )
    .await;
    tick(
        &mut floors,
        vec![(key("a"), 1, at(1, 5))],
        &link,
        "n1",
        None,
    )
    .await;

    assert_eq!(sent(&link).len(), 2);
}

#[tokio::test]
async fn only_the_groups_that_moved_are_sent_again() {
    let link = accepting();
    let mut floors = Floors::default();

    tick(
        &mut floors,
        vec![(key("a"), 1, at(1, 5)), (key("b"), 1, at(1, 9))],
        &link,
        "n1",
        None,
    )
    .await;
    tick(
        &mut floors,
        vec![(key("a"), 1, at(1, 5)), (key("b"), 1, at(2, 12))],
        &link,
        "n1",
        None,
    )
    .await;

    assert_eq!(
        sent(&link),
        [
            vec![("a".into(), 1, 5), ("b".into(), 1, 9)],
            vec![("b".into(), 1, 12)],
        ]
    );
}

#[tokio::test]
async fn a_refresh_sends_every_idle_group_again() {
    let link = accepting();
    let mut floors = Floors::default();
    let led = || vec![(key("a"), 1, at(1, 5)), (key("b"), 1, at(1, 9))];

    tick(&mut floors, led(), &link, "n1", None).await;
    tick(&mut floors, led(), &link, "n1", None).await;
    floors.owe_unformed();
    tick(&mut floors, led(), &link, "n1", None).await;
    tick(&mut floors, led(), &link, "n1", None).await;

    let both = vec![("a".into(), 1, 5), ("b".into(), 1, 9)];
    assert_eq!(sent(&link), [both.clone(), both]);
}

/// A group the feed shows marked formed is not re-sent by a refresh, so the
/// refresh costs nothing once every led group is marked. It is still sent
/// when its commit moves, and a refresh sends it again once the mark is
/// gone from the feed.
#[tokio::test]
async fn a_refresh_skips_a_group_marked_formed() {
    let link = accepting();
    let mut floors = Floors::default();
    let led = |a_formed, a_index| {
        vec![
            Led {
                key: key("a"),
                incarnation: 1,
                epoch: 0,
                at: at(1, a_index),
                voters: None,
                formed: a_formed,
            },
            Led::from((key("b"), 1, at(1, 9))),
        ]
    };

    tick(&mut floors, led(true, 5), &link, "n1", None).await;
    floors.owe_unformed();
    tick(&mut floors, led(true, 5), &link, "n1", None).await;
    tick(&mut floors, led(true, 6), &link, "n1", None).await;
    floors.owe_unformed();
    tick(&mut floors, led(false, 6), &link, "n1", None).await;

    assert_eq!(
        sent(&link),
        [
            vec![("a".into(), 1, 5), ("b".into(), 1, 9)],
            vec![("b".into(), 1, 9)],
            vec![("a".into(), 1, 6)],
            vec![("b".into(), 1, 9)],
        ]
    );
    floors.owe_unformed();
    tick(&mut floors, led(false, 6), &link, "n1", None).await;
    assert_eq!(
        sent(&link).last(),
        Some(&vec![("a".into(), 1, 6), ("b".into(), 1, 9)]),
        "a mark gone from the feed is owed again"
    );
}

#[test]
fn a_group_that_moved_after_its_batch_was_cut_stays_owed() {
    let mut floors = Floors::default();
    floors.observe([(key("a"), 1, at(1, 5))]);
    let batch = floors.batch();
    floors.observe([(key("a"), 1, at(1, 6))]);

    floors.accepted(&batch);

    let owed: Vec<_> = floors.batch().iter().map(|floor| floor.index).collect();
    assert_eq!(owed, [6]);
}

#[test]
fn each_incarnation_of_a_shard_is_its_own_entry() {
    let mut floors = Floors::default();
    floors.observe([(key("a"), 1, at(1, 5)), (key("a"), 2, at(1, 3))]);

    let owed: Vec<_> = floors
        .batch()
        .iter()
        .map(|floor| (floor.incarnation, floor.index))
        .collect();

    assert_eq!(owed, [(1, 5), (2, 3)]);
}

#[test]
fn a_stopped_group_drops_what_it_owed() {
    let mut floors = Floors::default();
    floors.observe([(key("a"), 1, at(1, 5)), (key("b"), 1, at(1, 9))]);

    // The shard came back at a new incarnation, and "b" stopped here.
    floors.observe([(key("a"), 2, at(1, 1))]);

    let owed: Vec<_> = floors
        .batch()
        .iter()
        .map(|floor| (floor.key.stream.clone(), floor.incarnation))
        .collect();
    assert_eq!(owed, [("a".to_string(), 2)]);
}

#[test]
fn a_group_led_here_again_is_owed_once_more() {
    let mut floors = Floors::default();
    floors.observe([(key("a"), 1, at(1, 5))]);
    let batch = floors.batch();
    floors.accepted(&batch);
    assert!(floors.batch().is_empty());

    floors.observe(Vec::<Led>::new());
    floors.observe([(key("a"), 1, at(1, 5))]);

    assert_eq!(floors.batch().len(), 1);
}

#[test]
fn a_batch_is_bounded() {
    let mut floors = Floors::default();
    floors.observe((0..MAX_BATCH as u64 + 3).map(|i| (key(&format!("s{i:05}")), 1, at(1, i))));

    let first = floors.batch();
    floors.accepted(&first);

    assert_eq!(first.len(), MAX_BATCH);
    assert_eq!(floors.batch().len(), 3);
}

/// More groups than one batch holds, all writing every tick: each is still
/// sent within ceil(n / MAX_BATCH) ticks rather than only the first ones.
#[test]
fn every_group_is_sent_in_turn_when_more_move_than_one_batch_holds() {
    let groups = MAX_BATCH as u64 + 476;
    let ticks = groups.div_ceil(MAX_BATCH as u64);
    let mut floors = Floors::default();
    let mut sent = std::collections::BTreeSet::new();
    for tick in 1..=ticks {
        floors.observe((0..groups).map(|i| (key(&format!("s{i:05}")), 1, at(1, tick))));
        let batch = floors.batch();
        floors.accepted(&batch);
        sent.extend(batch.into_iter().map(|floor| floor.key.stream));
    }
    assert_eq!(sent.len() as u64, groups);
}

#[test]
fn a_floor_carries_the_group_epoch_and_a_new_epoch_is_owed_again() {
    let mut floors = Floors::reading_offsets(Arc::new(|_: &ShardKey, _, index| Some(index - 1)));
    let led = |epoch| Led {
        key: key("a"),
        incarnation: 1,
        epoch,
        at: at(1, 5),
        voters: None,
        formed: false,
    };
    floors.observe([led(2)]);
    let batch = floors.batch();
    assert_eq!(
        batch
            .iter()
            .map(|floor| (floor.epoch, floor.next_offset))
            .collect::<Vec<_>>(),
        [(2, Some(4))]
    );
    floors.accepted(&batch);
    floors.observe([led(2)]);
    assert!(floors.batch().is_empty());

    // Same log id, next epoch: the control plane has not seen this group.
    floors.observe([led(3)]);
    assert_eq!(
        floors
            .batch()
            .iter()
            .map(|floor| floor.epoch)
            .collect::<Vec<_>>(),
        [3]
    );
}

/// A marked group is settled only once the feed also shows the voters its
/// report carries, so a group idle across the upgrade to the level that
/// stores voters is still re-sent (#2905).
#[test]
fn a_marked_group_is_settled_only_with_its_voters_shown() {
    use crate::shards::watch::{RaftFormed, RaftVoters};
    let mark = RaftFormed {
        incarnation: 3,
        epoch: 1,
    };
    let members: BTreeMap<String, u64> = [("broker-a".to_string(), 7)].into();
    let fed = |incarnation, epoch, copy| RaftVoters {
        incarnation,
        epoch,
        index: 0,
        members: [("broker-a".to_string(), copy)].into(),
        starts: Default::default(),
    };
    assert!(!super::settled(
        None,
        Some(&fed(3, 1, 7)),
        3,
        1,
        Some(&members)
    ));
    assert!(
        super::settled(Some(&mark), None, 3, 1, None),
        "no voters to report"
    );
    assert!(!super::settled(Some(&mark), None, 3, 1, Some(&members)));
    assert!(super::settled(
        Some(&mark),
        Some(&fed(3, 1, 7)),
        3,
        1,
        Some(&members)
    ));
    assert!(
        !super::settled(Some(&mark), Some(&fed(3, 1, 8)), 3, 1, Some(&members)),
        "other voters"
    );
    assert!(
        !super::settled(Some(&mark), Some(&fed(3, 0, 7)), 3, 1, Some(&members)),
        "another epoch"
    );
    assert!(
        !super::settled(Some(&mark), Some(&fed(3, 1, 7)), 3, 0, Some(&members)),
        "mark for another epoch"
    );
}

/// The next offset is read only for the groups a batch carries: an idle
/// group the control plane already took costs no log read.
#[test]
fn only_owed_groups_read_their_next_offset() {
    let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut floors = Floors::reading_offsets({
        let reads = Arc::clone(&reads);
        Arc::new(move |key: &ShardKey, _, index| {
            reads.lock().expect("reads").push(key.stream.clone());
            Some(index)
        })
    });
    let idle = (key("idle"), 1, at(1, 5));
    floors.observe([idle.clone(), (key("busy"), 1, at(1, 5))]);
    let batch = floors.batch();
    floors.accepted(&batch);
    reads.lock().expect("reads").clear();

    floors.observe([idle, (key("busy"), 1, at(1, 6))]);
    let batch = floors.batch();
    assert_eq!(
        batch
            .iter()
            .map(|floor| (floor.key.stream.as_str(), floor.next_offset))
            .collect::<Vec<_>>(),
        [("busy", Some(6))]
    );
    assert_eq!(*reads.lock().expect("reads"), ["busy"]);
}

#[test]
fn incremental_observe_reuses_voters_until_commit_or_metadata_moves() {
    let mut floors = Floors::default();
    let shard = Arc::new(key("a"));
    let mut calls = 0usize;
    fn step(
        floors: &mut Floors,
        shard: &Arc<ShardKey>,
        calls: &mut usize,
        at_idx: u64,
        membership_idx: u64,
        meta_version: u64,
    ) {
        let generation = floors.begin_observe();
        floors.observe_member(
            generation,
            shard,
            1,
            at(1, at_idx),
            Some(at(1, membership_idx)),
            true,
            meta_version,
            |need_voters, prev| {
                *calls += 1;
                let map = if need_voters {
                    Some(BTreeMap::from([("n1".to_string(), 1u64)]))
                } else {
                    prev.cloned()
                };
                Some((0, map, true))
            },
        );
        floors.finish_observe(generation);
    }

    step(&mut floors, &shard, &mut calls, 5, 1, 10);
    assert_eq!(calls, 1);
    let batch = floors.batch();
    assert_eq!(batch.len(), 1);
    floors.accepted(&batch);

    // Idle tick: commit, membership, and meta_version unchanged -> no resolve call.
    step(&mut floors, &shard, &mut calls, 5, 1, 10);
    assert_eq!(calls, 1);
    assert!(floors.batch().is_empty());

    // Metadata version bump triggers resolve without cloning voters.
    step(&mut floors, &shard, &mut calls, 5, 1, 11);
    assert_eq!(calls, 2);

    // Moved commit reports immediately.
    step(&mut floors, &shard, &mut calls, 6, 1, 11);
    assert_eq!(calls, 3);
    let batch = floors.batch();
    assert_eq!(batch.len(), 1);
    assert_eq!(batch[0].index, 6);
}
