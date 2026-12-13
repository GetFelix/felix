//! When a Raft shard's offset floor rises, and when a write keeps it.
use super::*;
use crate::model::{PlacedInEpoch, SealReport, SealedSideLog, ShardKind, ShardState, ShardSwitch};

fn key() -> ShardKey {
    ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "payments".to_string(),
        stream: "orders".to_string(),
        shard: 2,
        kind: ShardKind::Stream,
    }
}

/// A shard at stream incarnation 4 that switched to Raft.
fn switched() -> ShardAssignment {
    let side = SealedSideLog {
        start: 0,
        end: 0,
        digest: "0".repeat(64),
    };
    ShardAssignment {
        key: key(),
        leader: "broker-a".to_string(),
        replicas: vec!["broker-b".to_string()],
        generation: 7,
        state: ShardState::Active,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 4,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: Some(ShardSwitch {
            generation: 7,
            sealer: "broker-a".to_string(),
            sealer_copy: None,
            report: Some(SealReport {
                generation: 7,
                offset: 0,
                start: 0,
                digest: "0".repeat(64),
                dead_letters: side.clone(),
                cursors: side,
                voters: Default::default(),
            }),
        }),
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

fn report(index: u64, term: u64) -> RaftFloorReport {
    RaftFloorReport {
        key: key(),
        incarnation: 4,
        epoch: 0,
        index,
        term,
        voters: None,
        next_offset: None,
    }
}

fn floor(a: &ShardAssignment) -> Option<(u64, u64)> {
    a.raft_floor.as_ref().map(|floor| (floor.index, floor.term))
}

#[test]
fn the_floor_only_rises() {
    let mut a = switched();
    assert_eq!(a.raise_raft_floor(&report(10, 2), false), Ok(true));
    assert_eq!(floor(&a), Some((10, 2)));
    // Equal and lower indexes are no-ops, at any term.
    assert_eq!(a.raise_raft_floor(&report(10, 3), false), Ok(false));
    assert_eq!(a.raise_raft_floor(&report(9, 5), false), Ok(false));
    assert_eq!(floor(&a), Some((10, 2)));
    assert_eq!(a.raise_raft_floor(&report(11, 2), false), Ok(true));
    assert_eq!(a.raise_raft_floor(&report(20, 3), false), Ok(true));
    assert_eq!(floor(&a), Some((20, 3)));
}

#[test]
fn a_higher_index_at_a_lower_term_is_refused() {
    let mut a = switched();
    a.raise_raft_floor(&report(10, 3), false).expect("first");
    assert_eq!(
        a.raise_raft_floor(&report(12, 2), false),
        Err(RaftFloorError::LowerTerm {
            index: 12,
            term: 2,
            held_index: 10,
            held_term: 3,
        })
    );
    assert_eq!(floor(&a), Some((10, 3)));
}

/// A shard that started on Raft keeps a floor only when the entry was
/// proposed at the level that knows it; a hybrid shard never keeps one.
#[test]
fn a_shard_started_on_raft_keeps_one_at_level_62() {
    let mut native = switched();
    native.switch = None;
    native.raft_copy_ids = [("broker-a".to_string(), 1)].into();
    let with_offset = RaftFloorReport {
        next_offset: Some(9),
        ..report(10, 2)
    };
    assert_eq!(
        native.raise_raft_floor(&with_offset, false),
        Err(RaftFloorError::NotSwitched)
    );
    assert_eq!(native.raise_raft_floor(&with_offset, true), Ok(true));
    assert_eq!(
        native.raft_floor.as_ref().and_then(|f| f.next_offset),
        Some(9)
    );

    // A set change drops the copy ids; the floor already kept still rises.
    native.raft_copy_ids.clear();
    assert_eq!(native.raise_raft_floor(&report(11, 2), true), Ok(true));

    let mut hybrid = switched();
    hybrid.switch = None;
    assert_eq!(
        hybrid.raise_raft_floor(&report(1, 1), true),
        Err(RaftFloorError::NotSwitched)
    );
    let mut cache = switched();
    cache.switch = None;
    cache.key.kind = ShardKind::Cache;
    cache.raft_copy_ids = [("broker-a".to_string(), 1)].into();
    let cache_report = RaftFloorReport {
        key: cache.key.clone(),
        ..report(1, 1)
    };
    assert_eq!(
        cache.raise_raft_floor(&cache_report, true),
        Err(RaftFloorError::NotSwitched)
    );
}

#[test]
fn only_a_switched_shard_at_the_reports_incarnation_and_epoch_keeps_one() {
    let mut hybrid = switched();
    hybrid.switch = None;
    assert_eq!(
        hybrid.raise_raft_floor(&report(1, 1), false),
        Err(RaftFloorError::NotSwitched)
    );

    let mut a = switched();
    let other = RaftFloorReport {
        incarnation: 3,
        ..report(50, 9)
    };
    assert_eq!(
        a.raise_raft_floor(&other, false),
        Err(RaftFloorError::OtherIncarnation {
            reported: 3,
            current: 4
        })
    );

    // The reform epoch is the placed record's, 0 without one.
    let ahead = RaftFloorReport {
        epoch: 1,
        ..report(50, 9)
    };
    assert_eq!(
        a.raise_raft_floor(&ahead, false),
        Err(RaftFloorError::OtherEpoch {
            reported: 1,
            current: 0
        })
    );
    a.placed = Some(PlacedInEpoch {
        epoch: 2,
        brokers: Default::default(),
    });
    assert_eq!(
        a.raise_raft_floor(&ahead, false),
        Err(RaftFloorError::OtherEpoch {
            reported: 1,
            current: 2
        })
    );
    assert_eq!(floor(&a), None);
    let at = RaftFloorReport {
        epoch: 2,
        ..report(5, 1)
    };
    assert_eq!(a.raise_raft_floor(&at, false), Ok(true));
}

/// A new epoch's first report replaces the exact log id with its own and
/// keeps the higher `offset_floor`: the offsets the earlier epoch gave out
/// stay given out. No field ever pairs an index from one epoch with a term
/// from another.
#[test]
fn a_new_epoch_keeps_the_offset_floor_and_stores_its_own_log_id() {
    let floor = |a: &ShardAssignment| {
        a.raft_floor
            .as_ref()
            .map(|f| (f.offset_floor, (f.epoch, f.index, f.term)))
    };
    let mut a = switched();
    a.raise_raft_floor(&report(100, 9), false).expect("epoch 0");
    a.placed = Some(PlacedInEpoch {
        epoch: 1,
        brokers: Default::default(),
    });
    let in_epoch_1 = |index, term| RaftFloorReport {
        epoch: 1,
        ..report(index, term)
    };
    assert_eq!(a.raise_raft_floor(&in_epoch_1(3, 1), false), Ok(true));
    assert_eq!(floor(&a), Some((100, (1, 3, 1))));
    // Compared within the epoch only: term 1, not epoch 0's 9.
    assert_eq!(a.raise_raft_floor(&in_epoch_1(50, 2), false), Ok(true));
    assert_eq!(floor(&a), Some((100, (1, 50, 2))));
    assert_eq!(a.raise_raft_floor(&in_epoch_1(120, 2), false), Ok(true));
    assert_eq!(floor(&a), Some((120, (1, 120, 2))));
    assert_eq!(a.raise_raft_floor(&in_epoch_1(120, 2), false), Ok(false));
}

#[test]
fn a_write_at_the_same_incarnation_keeps_the_floor() {
    let mut held = switched();
    held.raise_raft_floor(&report(10, 2), false).expect("floor");

    let mut same = switched();
    same.carry_raft_floor(Some(&held));
    assert_eq!(same.raft_floor, held.raft_floor);

    let mut next = ShardAssignment {
        incarnation: 5,
        ..switched()
    };
    next.carry_raft_floor(Some(&held));
    assert_eq!(next.raft_floor, None);

    let mut fresh = switched();
    fresh.raft_floor = held.raft_floor.clone();
    fresh.carry_raft_floor(None);
    assert_eq!(fresh.raft_floor, None, "a caller's value is replaced");
}

/// The floor keeps the reported next offset, not one past the index: once
/// an entry need not take an offset the two part, and the next epoch's
/// offsets are bound by the offset (`docs/raft-batch-entries-design.md`,
/// "Re-form and restore start in both numbers").
#[test]
fn the_floor_keeps_the_reported_next_offset() {
    let at = |index, term, next| RaftFloorReport {
        next_offset: Some(next),
        ..report(index, term)
    };
    let next = |a: &ShardAssignment| {
        a.raft_floor
            .as_ref()
            .map(|f| (f.offset_floor, f.next_offset, f.offsets_end()))
    };
    let mut a = switched();
    // Index 100 ends at offset 95: five entries before it took no offset.
    assert_eq!(a.raise_raft_floor(&at(100, 2, 95), false), Ok(true));
    assert_eq!(next(&a), Some((100, Some(95), 95)));
    assert_eq!(a.raise_raft_floor(&at(104, 2, 99), false), Ok(true));
    assert_eq!(next(&a), Some((104, Some(99), 99)));
    // A report that cannot say counts as one past its index.
    assert_eq!(a.raise_raft_floor(&report(105, 2), false), Ok(true));
    assert_eq!(next(&a), Some((105, Some(106), 106)));
    // It never drops, even for a lower reported offset.
    assert_eq!(a.raise_raft_floor(&at(110, 2, 100), false), Ok(true));
    assert_eq!(next(&a), Some((110, Some(106), 106)));
}

/// A floor written before any report carried a next offset keeps none, so
/// a floor stored below the level that knows the field stays as it was. It
/// reads as one past the offset floor, and the first report that carries
/// one keeps the higher of the two.
#[test]
fn a_floor_without_a_next_offset_reads_as_one_past_the_offset_floor() {
    let mut a = switched();
    a.raise_raft_floor(&report(100, 2), false)
        .expect("index only");
    let held = a.raft_floor.clone().expect("floor");
    assert_eq!((held.next_offset, held.offsets_end()), (None, 101));
    let with = |index, next| RaftFloorReport {
        next_offset: Some(next),
        ..report(index, 2)
    };
    assert_eq!(a.raise_raft_floor(&with(102, 97), false), Ok(true));
    assert_eq!(a.raft_floor.as_ref().and_then(|f| f.next_offset), Some(101));
    assert_eq!(a.raise_raft_floor(&with(110, 104), false), Ok(true));
    assert_eq!(a.raft_floor.as_ref().and_then(|f| f.next_offset), Some(104));
}

/// A later epoch starts its exact log id over but keeps the higher next
/// offset, as it keeps the offset floor.
#[test]
fn a_new_epoch_keeps_the_next_offset() {
    let mut a = switched();
    a.raise_raft_floor(
        &RaftFloorReport {
            next_offset: Some(90),
            ..report(100, 9)
        },
        false,
    )
    .expect("epoch 0");
    a.placed = Some(PlacedInEpoch {
        epoch: 1,
        brokers: Default::default(),
    });
    let in_epoch_1 = |index, next| RaftFloorReport {
        epoch: 1,
        next_offset: Some(next),
        ..report(index, 1)
    };
    assert_eq!(a.raise_raft_floor(&in_epoch_1(3, 2), false), Ok(true));
    assert_eq!(a.raft_floor.as_ref().and_then(|f| f.next_offset), Some(90));
    assert_eq!(a.raise_raft_floor(&in_epoch_1(120, 130), false), Ok(true));
    assert_eq!(a.raft_floor.as_ref().and_then(|f| f.next_offset), Some(130));
}
