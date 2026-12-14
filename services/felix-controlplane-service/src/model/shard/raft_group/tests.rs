//! The record's JSON is the flat `raft_*` fields an assignment always had.
use super::super::tests::assignment;
use super::super::{RaftFloor, RaftLeader, RaftOrdered, RaftTarget, ShardAssignment};
use super::*;

/// What the assignment below serialized to before the record existed.
/// Peers on the old shape must read and write this exact JSON.
const WITH_GROUP: &str = include_str!("assignment_with_group.json");

fn with_group() -> ShardAssignment {
    use super::super::{RaftBases, RaftEpochBase, RaftLogId, RaftSeed};
    let members = |id: &str, copy: u64| BTreeMap::from([(id.to_string(), copy)]);
    let mut a = assignment();
    a.raft = RaftGroupRecord {
        copy_ids: BTreeMap::from([("broker-a".to_string(), 3), ("broker-b".to_string(), 4)]),
        target: Some(RaftTarget {
            counter: 5,
            members: members("broker-a", 3),
        }),
        target_counter: 6,
        floor: Some(RaftFloor {
            incarnation: 1,
            offset_floor: 99,
            next_offset: Some(100),
            epoch: 2,
            index: 3,
            term: 4,
        }),
        formed: Some(RaftFormed {
            incarnation: 1,
            epoch: 2,
        }),
        voters: Some(RaftVoters {
            incarnation: 1,
            epoch: 2,
            index: 3,
            members: members("broker-b", 4),
        }),
        ordered: Some(RaftOrdered {
            incarnation: 1,
            epoch: 2,
            targets: vec![RaftTarget {
                counter: 1,
                members: members("broker-a", 3),
            }],
            lost: true,
        }),
        seed: Some(RaftSeed {
            incarnation: 1,
            epoch: 2,
            members: members("broker-a", 3),
            starts: Default::default(),
        }),
        bases: Some(RaftBases {
            incarnation: 1,
            bases: vec![RaftEpochBase {
                base_last: Some(RaftLogId {
                    index: 1,
                    epoch: 2,
                    term: 3,
                }),
                first_index: 4,
                first_offset: Some(5),
                lost_end: Some(7),
            }],
        }),
        leader: Some(RaftLeader {
            incarnation: 1,
            epoch: 2,
            term: 3,
            node: "broker-a".to_string(),
        }),
    };
    a
}

#[test]
fn a_record_serializes_to_the_same_bytes_as_the_flat_fields() {
    assert_eq!(
        serde_json::to_string(&with_group()).expect("json"),
        WITH_GROUP.trim_end()
    );
}

#[test]
fn the_flat_fields_read_back_into_a_record() {
    let read: ShardAssignment = serde_json::from_str(WITH_GROUP).expect("read");
    assert_eq!(read, with_group());
    assert!(!read.raft.is_empty());
}

#[test]
fn an_assignment_without_a_group_has_no_raft_fields() {
    let plain = serde_json::to_value(assignment()).expect("json");
    assert!(
        plain
            .as_object()
            .expect("object")
            .keys()
            .all(|key| !key.starts_with("raft_")),
        "{plain}"
    );
    let read: ShardAssignment = serde_json::from_value(plain).expect("read");
    assert!(read.raft.is_empty());
    assert_eq!(read, assignment());
}

#[test]
fn a_broker_view_drops_what_brokers_do_not_read() {
    let mut record = with_group().raft;
    let target = record.for_brokers().expect("the target comes out");
    assert_eq!(target.counter, 5);
    assert!(record.copy_ids().is_empty());
    assert!(record.target().is_none());
    assert!(record.ordered().is_none());
    assert!(record.leader().is_none());
    assert!(record.floor().is_some(), "the floor stays");
}
