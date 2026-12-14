use felix_storage::log::Index;
use std::collections::BTreeSet;

use bytes::{BufMut, Bytes, BytesMut};
use felix_storage::raft_log::CarriedEnd;
use openraft::entry::RaftEntry;
use openraft::raft::{
    AppendEntriesRequest, AppendError, ConflictHint, SnapshotResponse, TransferLeaderError,
    TransferLeaderRequest, VoteRequest, VoteResponse,
};
use openraft::type_config::alias::{CommittedLeaderIdOf, EntryOf, LogIdOf, SnapshotMetaOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use openraft::{EntryPayload, StoredMembership};

use super::*;
use crate::raft::membership::TargetVersion;
use crate::raft::network::{Addressee, RaftReply, RaftRequest, Refused, Reply, Request};
use crate::raft::types::{Command, GroupId, MemberId, Membership, ShardTypes};
use crate::{ShardKey, ShardKind};

fn group() -> GroupId {
    GroupId::new(
        ShardKey {
            tenant_id: "t".into(),
            namespace: "ns".into(),
            stream: "orders".into(),
            shard: 3,
            kind: ShardKind::Cache,
        },
        7,
    )
}

fn member(broker: &str) -> MemberId {
    MemberId::new(broker, 11)
}

fn vote(term: u64, committed: bool) -> VoteOf<ShardTypes> {
    let leader = openraft::impls::leader_id_std::LeaderId::new(term, member("a"));
    let vote = VoteOf::<ShardTypes>::from_leader_id(leader, committed);
    assert_eq!(vote.committed, committed);
    vote
}

fn log_id(term: u64, index: u64) -> LogIdOf<ShardTypes> {
    LogIdOf::<ShardTypes> {
        leader_id: CommittedLeaderIdOf::<ShardTypes> { term },
        index,
    }
}

fn membership() -> Membership {
    let voters: BTreeSet<MemberId> = [member("a"), member("b"), member("c")].into();
    let joint: BTreeSet<MemberId> = [member("a"), member("d")].into();
    let version = TargetVersion {
        incarnation: 2,
        counter: 9,
    };
    Membership::new(vec![voters, joint], [member("learner")].into(), version)
}

fn request(body: Request) -> RaftRequest {
    RaftRequest {
        group: group(),
        reform_epoch: 3,
        to: member("b"),
        beat: crate::raft::network::Beat {
            gap: 2_000,
            seq: 5,
            alone: false,
        },
        report: crate::raft::network::Ask::Nothing,
        deadline: std::time::Duration::from_millis(200),
        body,
    }
}

fn every_request() -> Vec<RaftRequest> {
    let entries: Vec<EntryOf<ShardTypes>> = vec![
        EntryOf::<ShardTypes>::new_blank(log_id(2, 5)),
        EntryOf::<ShardTypes>::new_normal(
            log_id(2, 6),
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 99,
                payload: Bytes::from_static(b"a record"),
                producer: None,
                expected: None,
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            },
        ),
        EntryOf::<ShardTypes>::new_membership(log_id(2, 7), membership()),
        EntryOf::<ShardTypes>::new_normal(
            log_id(2, 8),
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 100,
                payload: Bytes::from_static(b"a producer's batch"),
                producer: Some(ProducerMark {
                    producer_id: 0xA1B2_C3D4_E5F6_0718,
                    sequence: 41,
                    position: 0,
                    len: 1,
                }),
                expected: None,
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            },
        ),
        EntryOf::<ShardTypes>::new_normal(
            log_id(2, 9),
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 101,
                payload: Bytes::from_static(b"a piece of a batch"),
                producer: Some(ProducerMark {
                    producer_id: 0xA1B2_C3D4_E5F6_0718,
                    sequence: 42,
                    position: 2,
                    len: 5,
                }),
                expected: None,
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            },
        ),
        EntryOf::<ShardTypes>::new_normal(
            log_id(2, 10),
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 102,
                payload: Bytes::from_static(b"a conditional publish"),
                producer: None,
                expected: Some(10),
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            },
        ),
        EntryOf::<ShardTypes>::new_normal(
            log_id(2, 11),
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 103,
                payload: Bytes::from_static(b"a trim's headers"),
                producer: None,
                expected: None,
                trim: Some(7),
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            },
        ),
    ];
    vec![
        request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        })),
        request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: Some(log_id(1, 4)),
            entries,
            leader_commit: Some(log_id(1, 3)),
        })),
        request(Request::Vote(VoteRequest::new(
            vote(3, false),
            Some(log_id(2, 7)),
        ))),
        request(Request::PreVote(VoteRequest {
            vote: vote(3, false),
            last_log_id: None,
            leadership_transfer_from: Some(vote(2, true)),
        })),
        request(Request::Snapshot {
            vote: vote(2, true),
            meta: SnapshotMetaOf::<ShardTypes> {
                last_log_id: Some(log_id(2, 7)),
                last_membership: StoredMembership::new(Some(log_id(2, 7)), membership()),
            },
            data_len: 9,
            offset: 4,
            data: Bytes::from_static(b"state"),
        }),
        request(Request::TransferLeader(TransferLeaderRequest::new(
            vote(2, true),
            member("c"),
            Some(log_id(2, 7)),
        ))),
        request(Request::Written {
            from: member("c"),
            at: LogPoint {
                term: 2,
                index: Index::new(7),
            },
        }),
        RaftRequest {
            report: crate::raft::network::Ask::Written,
            ..request(Request::Append(AppendEntriesRequest {
                vote: vote(2, true),
                prev_log_id: Some(log_id(2, 7)),
                entries: vec![EntryOf::<ShardTypes>::new_blank(log_id(2, 8))],
                leader_commit: None,
            }))
        },
        request(Request::ReadIndex),
        request(Request::BasePull {
            from: member("c"),
            start: 12,
            max_bytes: 1 << 20,
            max_count: 64,
        }),
    ]
}

/// The entries of the append in [`every_request`], records among them.
fn some_entries() -> Vec<EntryOf<ShardTypes>> {
    match every_request().swap_remove(1).body {
        Request::Append(rpc) => rpc.entries,
        _ => unreachable!(),
    }
}

fn addressee() -> Box<Addressee> {
    Box::new(Addressee {
        group: group(),
        to: member("b"),
    })
}

fn every_reply() -> Vec<Result<RaftReply, Refused>> {
    vec![
        Ok(RaftReply(Reply::Append(Ok(None)))),
        Ok(RaftReply(Reply::Append(Ok(Some(log_id(2, 7)))))),
        Ok(RaftReply(Reply::Append(Err(AppendError::Conflict {
            log_id: log_id(1, 4),
            hint: None,
        })))),
        Ok(RaftReply(Reply::Append(Err(AppendError::Conflict {
            log_id: log_id(1, 4),
            hint: Some(ConflictHint::new(vec![log_id(1, 1), log_id(1, 2)])),
        })))),
        Ok(RaftReply(Reply::Append(Err(AppendError::HigherVote(
            vote(4, false),
        ))))),
        Ok(RaftReply(Reply::Vote(VoteResponse::new(
            vote(3, false),
            Some(log_id(2, 7)),
            true,
        )))),
        Ok(RaftReply(Reply::Snapshot(SnapshotResponse::new(vote(
            2, true,
        ))))),
        Ok(RaftReply(Reply::TransferLeader(Ok(())))),
        Ok(RaftReply(Reply::TransferLeader(Err(
            TransferLeaderError::VoteChanged {
                expected: vote(2, true),
                actual: vote(3, false),
            },
        )))),
        Ok(RaftReply(Reply::TransferLeader(Err(
            TransferLeaderError::LogNotFlushed {
                expected: Some(log_id(2, 7)),
                actual: None,
            },
        )))),
        Ok(RaftReply(Reply::Written)),
        Ok(RaftReply(Reply::ReadIndex { index: Some(42) })),
        Ok(RaftReply(Reply::ReadIndex { index: None })),
        Ok(RaftReply(Reply::Base {
            floor: 3,
            entries: some_entries(),
            start: CarriedEnd {
                end: some_entries()[0].log_id.index,
                switched: false,
            },
        })),
        Ok(RaftReply(Reply::Base {
            floor: 3,
            entries: some_entries(),
            start: CarriedEnd {
                end: 40,
                switched: true,
            },
        })),
        Ok(RaftReply(Reply::Base {
            floor: 9,
            entries: Vec::new(),
            start: CarriedEnd {
                end: 9,
                switched: false,
            },
        })),
        Err(Refused::Unreachable("down".into())),
        Err(Refused::NoSuchMember(addressee())),
        Err(Refused::Stopped(addressee(), "fatal".into())),
        Err(Refused::NoSnapshots(addressee())),
        Err(Refused::OtherCopy(addressee(), 0xfeed)),
        Err(Refused::Slow(addressee())),
    ]
}

/// openraft's messages do not all compare, so a round trip is checked as
/// the same bytes after decoding, plus the fields a mix-up would move.
#[test]
fn every_request_reads_back_as_written() {
    for written in every_request() {
        let bytes = encode_request(&written).expect("encode");
        let read = decode_request(bytes.clone()).expect("decode");
        assert_eq!(read.group, written.group);
        assert_eq!(read.to, written.to);
        assert_eq!(read.beat, written.beat);
        assert_eq!(read.report, written.report);
        assert_eq!(format!("{read:?}"), format!("{written:?}"));
        assert_eq!(encode_request(&read).expect("encode"), bytes, "{written:?}");
    }
}

#[test]
fn entries_read_back_with_their_payloads() {
    let written = &every_request()[1];
    let bytes = encode_request(written).expect("encode");
    let Request::Append(read) = decode_request(bytes.clone()).expect("decode").body else {
        panic!("not an append");
    };
    let Request::Append(sent) = &written.body else {
        unreachable!()
    };
    assert_eq!(read.entries.len(), 7);
    for (read, sent) in read.entries.iter().zip(&sent.entries) {
        assert_eq!(read.log_id, sent.log_id);
        assert!(read.payload == sent.payload, "{:?}", read.payload);
    }
    // The record is a slice of the frame, not a copy.
    let EntryPayload::Normal(command) = &read.entries[1].payload else {
        panic!("not a record");
    };
    let frame = bytes.as_ptr() as usize..bytes.as_ptr() as usize + bytes.len();
    assert!(frame.contains(&(command.payload.as_ptr() as usize)));
    assert_eq!(read.vote, sent.vote);
    assert_eq!(read.prev_log_id, sent.prev_log_id);
    assert_eq!(read.leader_commit, sent.leader_commit);
}

#[test]
fn every_reply_reads_back_as_written() {
    for written in every_reply() {
        let bytes = encode_reply(&written);
        let read = decode_reply(bytes.clone()).expect("decode");
        assert_eq!(encode_reply(&read), bytes);
        match (&read, &written) {
            (Ok(RaftReply(Reply::Append(a))), Ok(RaftReply(Reply::Append(b)))) => {
                assert_eq!(a, b)
            }
            (Ok(RaftReply(Reply::Vote(a))), Ok(RaftReply(Reply::Vote(b)))) => assert_eq!(a, b),
            (Ok(RaftReply(Reply::Snapshot(a))), Ok(RaftReply(Reply::Snapshot(b)))) => {
                assert_eq!(a, b)
            }
            (Ok(RaftReply(Reply::TransferLeader(a))), Ok(RaftReply(Reply::TransferLeader(b)))) => {
                assert_eq!(a, b)
            }
            (Ok(RaftReply(Reply::Written)), Ok(RaftReply(Reply::Written))) => {}
            (
                Ok(RaftReply(Reply::ReadIndex { index: a })),
                Ok(RaftReply(Reply::ReadIndex { index: b })),
            ) => assert_eq!(a, b),
            (
                Ok(RaftReply(Reply::Base {
                    floor: a,
                    entries: x,
                    start: s,
                })),
                Ok(RaftReply(Reply::Base {
                    floor: b,
                    entries: y,
                    start: t,
                })),
            ) => {
                assert_eq!(a, b);
                assert_eq!(s, t);
                assert_eq!(x.len(), y.len());
                for (x, y) in x.iter().zip(y) {
                    assert_eq!(x.log_id, y.log_id);
                    assert!(x.payload == y.payload, "{:?}", x.payload);
                }
            }
            (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string()),
            _ => panic!("an answer read back as another kind"),
        }
    }
}

/// A read index goes as request tag 8 with no body, and its answer as tag
/// 6 with an optional index. A tag this build does not know is refused.
#[test]
fn a_read_index_reads_back_under_its_tags() {
    let asked = encode_request(&request(Request::ReadIndex)).expect("encode");
    assert_eq!(&asked[..2], &[LAYOUT, 8]);
    assert!(matches!(
        decode_request(asked).expect("decode").body,
        Request::ReadIndex
    ));

    let answer = encode_reply(&Ok(RaftReply(Reply::ReadIndex { index: Some(7) })));
    assert_eq!(&answer[..], &[LAYOUT, 6, 1, 0, 0, 0, 0, 0, 0, 0, 7]);
    let none = encode_reply(&Ok(RaftReply(Reply::ReadIndex { index: None })));
    assert_eq!(&none[..], &[LAYOUT, 6, 0]);
    assert!(
        decode_reply(Bytes::from_static(&[LAYOUT, 6, 2])).is_err(),
        "an option tag other than 0 or 1 is refused"
    );

    // A build that predates the message refuses it by its tag, as this one
    // refuses the next tag.
    let mut unknown = encode_request(&request(Request::ReadIndex))
        .expect("encode")
        .to_vec();
    unknown[1] = 9;
    let refused = decode_request(Bytes::from(unknown)).expect_err("an unknown request tag");
    assert_eq!(refused.to_string(), "9 is not a Raft request");
}

/// The layout is pinned: a vote, byte by byte.
#[test]
fn a_vote_matches_its_golden_vector() {
    let written = request(Request::Vote(VoteRequest::new(vote(3, false), None)));
    let expected: Vec<u8> = [
        &[7, 3][..],
        // the deadline: 200 ms
        &[0, 0, 0, 200][..],
        // the group: tenant, namespace, stream, shard, kind, epoch
        &[0, 1, b't'][..],
        &[0, 2, b'n', b's'][..],
        &[0, 6][..],
        b"orders",
        &[0, 0, 0, 3][..],
        &[1][..],
        &[0, 0, 0, 0, 0, 0, 0, 7][..],
        // the sending copy's re-form epoch
        &[0, 0, 0, 0, 0, 0, 0, 3][..],
        // the member: broker, copy
        &[0, 1, b'b'][..],
        &[0, 0, 0, 0, 0, 0, 0, 11][..],
        // the gap and its send number
        &[0, 0, 0, 0, 0, 0, 0x07, 0xD0][..],
        &[0, 0, 0, 0, 0, 0, 0, 5][..],
        // no report asked for
        &[0][..],
        // the vote: term, voted for, committed
        &[0, 0, 0, 0, 0, 0, 0, 3][..],
        &[0, 1, b'a'][..],
        &[0, 0, 0, 0, 0, 0, 0, 11][..],
        &[0][..],
        // no last log id, no transfer
        &[0, 0][..],
    ]
    .concat();
    assert_eq!(encode_request(&written).expect("encode").as_ref(), expected);
}

#[test]
fn a_cut_message_is_refused_at_every_length() {
    for written in every_request() {
        let bytes = encode_request(&written).expect("encode");
        for cut in 0..bytes.len() {
            assert!(
                decode_request(bytes.slice(..cut)).is_err(),
                "{written:?} cut at {cut}"
            );
        }
    }
    for written in every_reply() {
        let bytes = encode_reply(&written);
        for cut in 0..bytes.len() {
            assert!(decode_reply(bytes.slice(..cut)).is_err(), "cut at {cut}");
        }
    }
}

#[test]
fn trailing_bytes_and_other_layouts_are_refused() {
    let bytes = encode_request(&every_request()[2]).expect("encode");
    let mut longer = BytesMut::from(&bytes[..]);
    longer.put_u8(0);
    assert!(decode_request(longer.freeze()).is_err());
    let mut other = BytesMut::from(&bytes[..]);
    other[0] = LAYOUT + 1;
    assert!(decode_request(other.freeze()).is_err());

    let reply = encode_reply(&every_reply()[0]);
    let mut other = BytesMut::from(&reply[..]);
    other[0] = LAYOUT + 1;
    assert!(decode_reply(other.freeze()).is_err());
}

/// A build from before the report byte writes layout 1 with a header one
/// byte shorter. It is refused by its layout, before any field is read, so
/// the error names the mismatch instead of a length.
#[test]
fn a_layout_1_header_is_refused_by_layout() {
    let sent = every_request().remove(2);
    let bytes = encode_request(&sent).expect("encode");
    // Layout 1 had the same fields up to the beat and no report byte.
    let mut head = BytesMut::new();
    put_group(&mut head, &sent.group).expect("group");
    put_member(&mut head, &sent.to).expect("member");
    let report_at = 2 + 4 + head.len() + 8;
    let mut old = bytes.to_vec();
    old[0] = 1;
    old.remove(report_at);
    let refused = decode_request(Bytes::from(old)).expect_err("refused");
    assert!(
        refused.to_string().contains("layout 1"),
        "refused for something else: {refused}"
    );

    let reply = encode_reply(&every_reply()[0]);
    let mut old = BytesMut::from(&reply[..]);
    old[0] = 1;
    let Err(refused) = decode_reply(old.freeze()) else {
        panic!("a layout 1 answer was read");
    };
    assert!(refused.to_string().contains("layout 1"), "{refused}");
}

/// A build from before snapshots carried data writes layout 2, whose
/// snapshot ends at the membership. It is refused by its layout: read as
/// this one it would only look cut short.
#[test]
fn a_layout_2_snapshot_is_refused_by_layout() {
    let sent = every_request().remove(4);
    let Request::Snapshot { data, .. } = &sent.body else {
        panic!("not the snapshot");
    };
    let bytes = encode_request(&sent).expect("encode");
    // The data's length, the piece's offset, its length and its bytes.
    let mut old = bytes[..bytes.len() - (8 + 8 + 4 + data.len())].to_vec();
    old[0] = 2;
    let refused = decode_request(Bytes::from(old)).expect_err("refused");
    assert!(
        refused.to_string().contains("layout 2"),
        "refused for something else: {refused}"
    );

    let reply = encode_reply(&every_reply()[0]);
    let mut old = BytesMut::from(&reply[..]);
    old[0] = 2;
    let Err(refused) = decode_reply(old.freeze()) else {
        panic!("a layout 2 answer was read");
    };
    assert!(refused.to_string().contains("layout 2"), "{refused}");
}

/// Layout 3 is what a build with snapshot data but no target version
/// writes. Its membership is shorter, so it is refused by layout rather
/// than misread.
#[test]
fn a_layout_3_body_is_refused_by_layout() {
    let bytes = encode_request(&every_request()[2]).expect("encode");
    let mut old = BytesMut::from(&bytes[..]);
    old[0] = 3;
    let refused = decode_request(old.freeze()).expect_err("refused");
    assert!(refused.to_string().contains("layout 3"), "{refused}");
}

/// Layout 4 is what a build without the piece entry writes. It would refuse
/// a piece by its tag in the middle of an append, so it is refused by layout
/// first.
#[test]
fn a_layout_4_body_is_refused_by_layout() {
    let bytes = encode_request(&every_request()[2]).expect("encode");
    let mut old = BytesMut::from(&bytes[..]);
    old[0] = 4;
    let refused = decode_request(old.freeze()).expect_err("refused");
    assert!(refused.to_string().contains("layout 4"), "{refused}");
}

/// The conditional entry is a new tag, not a new layout, so every other
/// frame is what a build without it writes. That build reads tags 0 to 4
/// and refuses any other by name, so it never stores a conditional record
/// as a plain one.
#[test]
fn a_conditional_entry_is_refused_by_its_tag_on_an_older_build() {
    let payload = Bytes::from_static(b"a conditional publish");
    let written = request(Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_normal(
            log_id(2, 10),
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 102,
                payload: payload.clone(),
                producer: None,
                expected: Some(10),
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            },
        )],
        leader_commit: None,
    }));
    let bytes = encode_request(&written).expect("encode");
    assert_eq!(bytes[0], 7, "the layout is unchanged");
    // The tag, then the expected offset, the append time, the length and the
    // record.
    let at = bytes.len() - payload.len() - 4 - 8 - 8 - 1;
    assert_eq!(bytes[at], ENTRY_CONDITIONAL);
    const { assert!(ENTRY_CONDITIONAL > ENTRY_PIECE) };
    // An older build takes 5 the way this one takes any tag it lacks.
    let mut unknown = BytesMut::from(&bytes[..]);
    unknown[at] = ENTRY_BATCH + 1;
    let refused = decode_request(unknown.freeze()).expect_err("refused");
    assert!(
        refused.to_string().contains("is not an entry payload"),
        "{refused}"
    );
}

/// A trim is a new tag too. A build without it refuses the entry by name
/// rather than store the trim's headers as a client record.
#[test]
fn a_trim_entry_is_refused_by_its_tag_on_an_older_build() {
    let payload = Bytes::from_static(b"a trim's headers");
    let trim = |expected, producer| Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 103,
        payload: payload.clone(),
        producer,
        expected,
        trim: Some(7),
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
        cond: None,
    };
    let append = |command| {
        request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: None,
            entries: vec![EntryOf::<ShardTypes>::new_normal(log_id(2, 11), command)],
            leader_commit: None,
        }))
    };
    let bytes = encode_request(&append(trim(None, None))).expect("encode");
    assert_eq!(bytes[0], 7, "the layout is unchanged");
    // The tag, then the floor, the append time, the length and the headers.
    let at = bytes.len() - payload.len() - 4 - 8 - 8 - 1;
    assert_eq!(bytes[at], ENTRY_TRIM);
    assert_eq!(bytes[at + 1..at + 9], 7u64.to_be_bytes());
    // Tags 0 to 5 are what the build before this one reads.
    const { assert!(ENTRY_TRIM == ENTRY_CONDITIONAL + 1) };
    let mut older = BytesMut::from(&bytes[..]);
    older[at] = ENTRY_BATCH + 1;
    let refused = decode_request(older.freeze()).expect_err("refused");
    assert!(
        refused.to_string().contains("is not an entry payload"),
        "{refused}"
    );
    // Entries read back from the log hold the outcome alone, so a trim with
    // its condition, or one naming a producer, is never sent.
    let producer = ProducerMark {
        producer_id: 1,
        sequence: 1,
        position: 0,
        len: 1,
    };
    for command in [trim(Some(11), None), trim(None, Some(producer))] {
        encode_request(&append(command)).expect_err("not sent");
    }
}

/// An atomic commit is a new tag. A build without it refuses the entry by
/// name rather than store the commit as a plain record whose state no view
/// reads. A commit read back from the log is never conditional and never a
/// producer's, so neither is sent.
#[test]
fn a_commit_entry_reads_back_and_is_refused_by_its_tag_on_an_older_build() {
    let payload = Bytes::from_static(b"an encoded commit");
    let commit = |expected, producer, publisher| Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 104,
        payload: payload.clone(),
        producer,
        expected,
        trim: None,
        commit: true,
        group: false,
        publisher,
        headers: None,
        written: None,
        cond: None,
    };
    let append = |command| {
        request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: None,
            entries: vec![EntryOf::<ShardTypes>::new_normal(log_id(2, 12), command)],
            leader_commit: None,
        }))
    };
    for publisher in [None, Some(Bytes::from_static(b"alice"))] {
        let written = commit(None, None, publisher);
        let bytes = encode_request(&append(written.clone())).expect("encode");
        assert_eq!(bytes[0], 7, "the layout is unchanged");
        let Request::Append(read) = decode_request(bytes.clone()).expect("decode").body else {
            panic!("not an append");
        };
        let EntryPayload::Normal(command) = &read.entries[0].payload else {
            panic!("not a record");
        };
        assert_eq!(*command, written);
        // The tag, then the append time, the length and the record.
        let at = bytes.len() - payload.len() - 4 - 8 - 1;
        assert_eq!(bytes[at], ENTRY_COMMIT);
        let mut older = BytesMut::from(&bytes[..]);
        older[at] = ENTRY_BATCH + 1;
        let refused = decode_request(older.freeze()).expect_err("refused");
        assert!(refused.to_string().contains("is not"), "{refused}");
    }
    let producer = ProducerMark {
        producer_id: 1,
        sequence: 1,
        position: 0,
        len: 1,
    };
    for command in [
        commit(Some(12), None, None),
        commit(None, Some(producer), None),
    ] {
        encode_request(&append(command)).expect_err("not sent");
    }
}

/// A consumer group's write is a new tag too. A build without it refuses the
/// entry by its tag rather than store the write as a client record that no
/// group table folds. Read back from the log it is never conditional and
/// names no producer, publisher or headers, so none of those is sent.
#[test]
fn a_group_entry_reads_back_and_is_refused_by_its_tag_on_an_older_build() {
    let payload = Bytes::from_static(b"an encoded group entry");
    let group = || Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 105,
        payload: payload.clone(),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: true,
        publisher: None,
        headers: None,
        written: None,
        cond: None,
    };
    let append = |command| {
        request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: None,
            entries: vec![EntryOf::<ShardTypes>::new_normal(log_id(2, 13), command)],
            leader_commit: None,
        }))
    };
    let written = group();
    let bytes = encode_request(&append(written.clone())).expect("encode");
    assert_eq!(bytes[0], 7, "the layout is unchanged");
    let Request::Append(read) = decode_request(bytes.clone()).expect("decode").body else {
        panic!("not an append");
    };
    let EntryPayload::Normal(command) = &read.entries[0].payload else {
        panic!("not a record");
    };
    assert_eq!(*command, written);
    assert!(command.group && !command.commit);
    // The tag, then the append time, the length and the entry.
    let at = bytes.len() - payload.len() - 4 - 8 - 1;
    assert_eq!(bytes[at], ENTRY_GROUP);
    // Tags 0 to 8 are what the build before this one reads.
    const { assert!(ENTRY_GROUP == ENTRY_COMMIT + 1) };
    let mut older = BytesMut::from(&bytes[..]);
    older[at] = ENTRY_BATCH + 1;
    let refused = decode_request(older.freeze()).expect_err("refused");
    assert!(
        refused.to_string().contains("is not an entry payload"),
        "{refused}"
    );
    // The same frame as a plain record differs only in its tag.
    let mut plain = group();
    plain.group = false;
    let plain = encode_request(&append(plain)).expect("encode");
    assert_eq!(plain[at], ENTRY_RECORD);
    assert_eq!(
        (&bytes[..at], &bytes[at + 1..]),
        (&plain[..at], &plain[at + 1..])
    );
    // A group write inside the publisher wrapper is never written.
    let mut wrapped = BytesMut::from(&bytes[..at]);
    wrapped.put_u8(ENTRY_ATTRIBUTED);
    wrapped.put_u8(HAS_PUBLISHER);
    wrapped.put_u32(1);
    wrapped.put_u8(b'a');
    wrapped.extend_from_slice(&bytes[at..]);
    let refused = decode_request(wrapped.freeze()).expect_err("refused");
    assert!(refused.to_string().contains("not a record"), "{refused}");
    let producer = ProducerMark {
        producer_id: 1,
        sequence: 1,
        position: 0,
        len: 1,
    };
    let refusals: [fn(&mut Command, ProducerMark); 6] = [
        |c, _| c.commit = true,
        |c, _| c.trim = Some(3),
        |c, p| c.producer = Some(p),
        |c, _| c.expected = Some(13),
        |c, _| c.publisher = Some(Bytes::from_static(b"alice")),
        |c, _| c.headers = Some(Box::new(Bytes::from_static(b"h"))),
    ];
    for refuse in refusals {
        let mut command = group();
        refuse(&mut command, producer);
        encode_request(&append(command)).expect_err("not sent");
    }
}

/// A record's publisher and headers ride a wrapper tag around the record's
/// own frame, so every frame without them is unchanged, and a build without
/// the wrapper refuses the entry by its tag rather than store the record
/// without them.
#[test]
fn an_attributed_entry_reads_back_and_is_refused_by_its_tag_on_an_older_build() {
    let payload = Bytes::from_static(b"an attributed record");
    let publisher = Bytes::from_static(b"svc-orders");
    let headers = Bytes::from_static(b"\x00\x01k\x00\x01v");
    let record = |producer, expected, publisher: Option<Bytes>, headers: Option<Bytes>| Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 104,
        payload: payload.clone(),
        producer,
        expected,
        trim: None,
        commit: false,
        group: false,
        publisher,
        headers: headers.map(Box::new),
        written: None,
        cond: None,
    };
    let append = |command| {
        request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: None,
            entries: vec![EntryOf::<ShardTypes>::new_normal(log_id(2, 12), command)],
            leader_commit: None,
        }))
    };
    let piece = ProducerMark {
        producer_id: 9,
        sequence: 3,
        position: 1,
        len: 2,
    };
    let attributes = [
        (Some(publisher.clone()), None),
        (None, Some(headers.clone())),
        (Some(publisher.clone()), Some(headers.clone())),
    ];
    for (who, what) in attributes {
        for (producer, expected) in [(None, None), (Some(piece), None), (None, Some(10))] {
            let written = record(producer, expected, who.clone(), what.clone());
            let bytes = encode_request(&append(written.clone())).expect("encode");
            assert_eq!(bytes[0], 7, "the layout is unchanged");
            let Request::Append(read) = decode_request(bytes.clone()).expect("decode").body else {
                panic!("not an append");
            };
            let EntryPayload::Normal(command) = &read.entries[0].payload else {
                panic!("not a record");
            };
            assert_eq!(*command, written);
            assert_eq!(command.publisher, written.publisher);
            assert_eq!(command.headers, written.headers);
            // The same record without them keeps the frame it always had.
            let plain =
                encode_request(&append(record(producer, expected, None, None))).expect("encode");
            let extra = 2
                + who.as_ref().map_or(0, |who| 4 + who.len())
                + what.as_ref().map_or(0, |what| 4 + what.len());
            assert_eq!(bytes.len(), plain.len() + extra);
            let at = plain.len()
                - payload.len()
                - 4
                - 8
                - 1
                - match (producer, expected) {
                    (Some(_), _) => 24,
                    (_, Some(_)) => 8,
                    _ => 0,
                };
            assert_eq!(bytes[at], ENTRY_ATTRIBUTED);
            assert_eq!(bytes[at + extra..], plain[at..]);
            // Tags 0 to 6 are what the build before this one reads.
            const { assert!(ENTRY_ATTRIBUTED == ENTRY_TRIM + 1) };
            let mut older = BytesMut::from(&bytes[..]);
            older[at] = ENTRY_BATCH + 1;
            let refused = decode_request(older.freeze()).expect_err("refused");
            assert!(
                refused.to_string().contains("is not an entry payload"),
                "{refused}"
            );
        }
    }
    // A wrapper with nothing in it, or around a trim or another wrapper, is
    // never written and is refused.
    let bytes =
        encode_request(&append(record(None, None, Some(publisher.clone()), None))).expect("encode");
    let at = bytes.len() - payload.len() - 4 - 8 - 1 - (4 + publisher.len()) - 2;
    assert_eq!(bytes[at], ENTRY_ATTRIBUTED);
    let mut empty = BytesMut::from(&bytes[..]);
    empty[at + 1] = 0;
    let refused = decode_request(empty.freeze()).expect_err("refused");
    assert!(refused.to_string().contains("attributes"), "{refused}");
    let inner = at + 2 + 4 + publisher.len();
    assert_eq!(bytes[inner], ENTRY_RECORD);
    for tag in [0, ENTRY_TRIM, ENTRY_ATTRIBUTED] {
        let mut nested = BytesMut::from(&bytes[..]);
        nested[inner] = tag;
        let refused = decode_request(nested.freeze()).expect_err("refused");
        assert!(refused.to_string().contains("not a record"), "{refused}");
    }
    let mut trim = record(None, None, Some(publisher), None);
    trim.trim = Some(7);
    encode_request(&append(trim)).expect_err("not sent");
}

/// A peer cannot make this broker reserve room for entries the body does
/// not hold.
#[test]
fn an_entry_count_past_the_body_is_refused() {
    let mut written = every_request().remove(1);
    let Request::Append(rpc) = &mut written.body else {
        unreachable!()
    };
    rpc.entries.truncate(1);
    let bytes = encode_request(&written).expect("encode");
    // The count sits just before the one blank entry, which is 17 bytes.
    let at = bytes.len() - 17 - 4;
    let mut forged = BytesMut::from(&bytes[..]);
    forged[at..at + 4].copy_from_slice(&u32::MAX.to_be_bytes());
    let refused = decode_request(forged.freeze()).expect_err("refused");
    assert!(refused.to_string().contains("more than"), "{refused}");
}

#[test]
fn single_byte_corruption_never_panics() {
    for written in every_request() {
        let bytes = encode_request(&written).expect("encode");
        for at in 0..bytes.len() {
            for bit in 0..8 {
                let mut corrupt = bytes.to_vec();
                corrupt[at] ^= 1 << bit;
                let _ = decode_request(Bytes::from(corrupt));
            }
        }
    }
}

#[test]
fn the_pool_reads_the_append_entries_tag_where_it_is() {
    let bytes = encode_request(&every_request()[1]).expect("encode");
    assert_eq!(bytes[1], crate::peer::RAFT_APPEND_ENTRIES);
    let heartbeat = encode_request(&every_request()[0]).expect("encode");
    assert_ne!(heartbeat[1], crate::peer::RAFT_APPEND_ENTRIES);
}

/// An append too big for one frame is cut, and openraft sends the rest
/// next: without the cut it would fail to encode on every retry.
#[test]
fn a_large_append_is_cut_to_fit_a_frame() {
    let record = Bytes::from(vec![7u8; 1024 * 1024]);
    let entries = (1..=100)
        .map(|index| {
            EntryOf::<ShardTypes>::new_normal(
                log_id(2, index),
                Command {
                    offset_rule: false,
                    packed: 0,
                    timestamp_micros: 1,
                    payload: record.clone(),
                    producer: None,
                    expected: None,
                    trim: None,
                    commit: false,
                    group: false,
                    publisher: None,
                    headers: None,
                    written: None,
                    cond: None,
                },
            )
        })
        .collect();
    let mut written = request(Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: None,
        entries,
        leader_commit: None,
    }));
    fit(&mut written);
    let Request::Append(rpc) = &written.body else {
        unreachable!()
    };
    assert!(
        (1..100).contains(&rpc.entries.len()),
        "{}",
        rpc.entries.len()
    );
    let encoded = encode_request(&written).expect("encode");
    assert!(encoded.len() < felix_wire::internal::MAX_BODY_BYTES as usize);

    // One record is always sent, however large.
    let mut one = written.clone_append(1);
    fit(&mut one);
    let Request::Append(rpc) = &one.body else {
        unreachable!()
    };
    assert_eq!(rpc.entries.len(), 1);
}

/// An append is cut to what crosses a 1 Gbit/s link in a quarter of its
/// deadline, so a cut plus a follower's fsync fits the deadline. A 32 MiB
/// cut takes about 270 ms on that link, past the 200 ms heartbeat.
#[test]
fn an_append_is_cut_to_what_crosses_a_gigabit_link_in_time() {
    let record = Bytes::from(vec![7u8; 1024 * 1024]);
    let entries: Vec<_> = (1..=100)
        .map(|index| {
            EntryOf::<ShardTypes>::new_normal(
                log_id(2, index),
                Command {
                    offset_rule: false,
                    packed: 0,
                    timestamp_micros: 1,
                    payload: record.clone(),
                    producer: None,
                    expected: None,
                    trim: None,
                    commit: false,
                    group: false,
                    publisher: None,
                    headers: None,
                    written: None,
                    cond: None,
                },
            )
        })
        .collect();
    let append = |deadline| {
        let mut written = request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: None,
            entries: entries.clone(),
            leader_commit: None,
        }));
        written.deadline = deadline;
        fit(&mut written);
        encode_request(&written).expect("encode").len()
    };
    let heartbeat = std::time::Duration::from_millis(200);
    let on_the_wire = append(heartbeat) as f64 / 125_000_000.0;
    assert!(on_the_wire <= 0.05, "{on_the_wire} s of a 0.2 s deadline");
    // However long the deadline, the cut stays inside a frame.
    let long = append(std::time::Duration::from_secs(3600));
    assert!(
        long < felix_wire::internal::MAX_BODY_BYTES as usize,
        "{long}"
    );
}

/// The listener reads the sender's deadline from fixed bytes, without
/// decoding the message, and holds it to its own limit.
#[test]
fn the_listener_reads_the_deadline_where_it_is() {
    for written in every_request() {
        let mut written = written;
        written.deadline = std::time::Duration::from_millis(1234);
        let bytes = encode_request(&written).expect("encode");
        assert_eq!(
            crate::peer::raft_deadline(&bytes),
            std::time::Duration::from_millis(1234)
        );
        let read = decode_request(bytes).expect("decode");
        assert_eq!(read.deadline, written.deadline);
    }
    let mut forever = every_request().remove(0);
    forever.deadline = std::time::Duration::from_secs(u64::MAX / 2000);
    let bytes = encode_request(&forever).expect("encode");
    assert_eq!(
        crate::peer::raft_deadline(&bytes),
        crate::peer::RAFT_MAX_DEADLINE
    );
    assert_eq!(
        crate::peer::raft_deadline(b"\x01\x01"),
        crate::peer::RAFT_MAX_DEADLINE
    );
}

/// A forged entry count passes the check against the bytes left whenever
/// each entry could be 17 bytes, but an entry in memory is larger, so room
/// for the count is held to what the bytes left would take in memory.
#[test]
fn room_for_entries_is_held_to_the_bytes_left() {
    let left = 32 * 1024 * 1024;
    let forged = left / MIN_ENTRY_BYTES;
    let room = entry_room(forged, left);
    assert!(
        room * size_of::<EntryOf<ShardTypes>>() <= left,
        "{room} entries reserved from {left} bytes"
    );
    assert_eq!(entry_room(3, left), 3);
}

#[test]
fn a_membership_entry_with_no_voters_is_refused() {
    let empty = Membership::new(
        vec![BTreeSet::new()],
        BTreeSet::new(),
        TargetVersion::default(),
    );
    let written = request(Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_membership(log_id(2, 1), empty)],
        leader_commit: None,
    }));
    let bytes = encode_request(&written).expect("encode");
    let refused = decode_request(bytes).expect_err("refused");
    assert!(refused.to_string().contains("no voters"), "{refused}");
}

/// Tag 4 was a record continuing a batch of several. Nothing sends one, and
/// read as a plain record it would lose its producer.
#[test]
fn an_entry_that_continues_a_batch_is_refused() {
    let record = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 100,
        payload: Bytes::from_static(b"a record"),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
        cond: None,
    };
    let written = request(Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_normal(log_id(2, 1), record)],
        leader_commit: None,
    }));
    let mut bytes = BytesMut::from(&encode_request(&written).expect("encode")[..]);
    let payload = bytes.windows(8).position(|at| at == b"a record");
    // The tag, the timestamp and the length come before the payload.
    let tag = payload.expect("the record") - 4 - 8 - 1;
    assert_eq!(bytes[tag], 1, "not the entry's tag");
    bytes[tag] = 4;
    assert!(decode_request(bytes.freeze()).is_err());
}

impl RaftRequest {
    /// The first `n` entries of an append, with the rest of the request.
    fn clone_append(&self, n: usize) -> RaftRequest {
        let Request::Append(rpc) = &self.body else {
            unreachable!()
        };
        request(Request::Append(AppendEntriesRequest {
            vote: rpc.vote.clone(),
            prev_log_id: rpc.prev_log_id,
            entries: rpc.entries[..n].to_vec(),
            leader_commit: rpc.leader_commit,
        }))
    }
}

fn piece_entry(expected: Option<u64>, position: u32, len: u32) -> Request {
    Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_normal(
            log_id(2, 11),
            Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 103,
                payload: Bytes::from_static(b"a piece"),
                producer: None,
                expected,
                trim: None,
                commit: false,
                group: false,
                publisher: Some(Bytes::from_static(b"alice")),
                headers: None,
                written: None,
                cond: Some(CondPlace { position, len }),
            },
        )],
        leader_commit: None,
    })
}

/// **A conditional piece crosses the wire with its place and, when the
/// leader sends it before its append, the batch's offset.** A follower
/// decides the piece's blank from them as the leader did, so a frame that
/// dropped either would let the two logs differ.
#[test]
fn a_conditional_piece_keeps_its_place_and_offset_on_the_wire() {
    for expected in [Some(10), None] {
        let sent = request(piece_entry(expected, 1, 3));
        let bytes = encode_request(&sent).expect("encode");
        let Request::Append(read) = decode_request(bytes).expect("decode").body else {
            panic!("not an append");
        };
        let Request::Append(sent) = &sent.body else {
            unreachable!()
        };
        assert!(read.entries[0].payload == sent.entries[0].payload);
    }
}

/// **A piece no conditional batch has is refused at encode.** The log's
/// codec would refuse it at the follower's append, holding replication there.
#[test]
fn a_piece_of_no_batch_is_refused_on_the_wire() {
    for (position, len) in [(0, 1), (3, 3), (0, 0)] {
        let sent = request(piece_entry(Some(10), position, len));
        let refused = encode_request(&sent).expect_err("refused");
        assert!(
            refused.to_string().contains("no conditional batch"),
            "{refused}"
        );
    }
}

fn heartbeat(shard: u32, to: &str) -> RaftRequest {
    let mut beat = request(Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: Some(log_id(2, 7)),
        entries: Vec::new(),
        leader_commit: Some(log_id(2, 6)),
    }));
    let mut key = (*beat.group.shard).clone();
    key.shard = shard;
    beat.group = GroupId::new(key, beat.group.epoch);
    beat.to = member(to);
    beat
}

#[test]
fn heartbeats_read_back_as_written_in_order() {
    let written: Vec<_> = (0..5).map(|n| heartbeat(n, "b")).collect();
    let wait = std::time::Duration::from_micros(1_500);
    let bytes = encode_beats(&written, wait).expect("encode");
    assert!(is_beats(&bytes));
    // Layout, tag, then the deadline where a listener reads every body's.
    assert_eq!(&bytes[..2], &[LAYOUT, BEATS]);
    assert_eq!(crate::peer::raft_deadline(&bytes), written[0].deadline);
    assert_eq!(&bytes[6..10], &1_500u32.to_be_bytes());
    assert_eq!(&bytes[10..12], &5u16.to_be_bytes());
    let (read, read_wait, read_deadline) = decode_beats(bytes.clone()).expect("decode");
    assert_eq!(read_wait, wait);
    assert_eq!(read_deadline, written[0].deadline);
    assert_eq!(read.len(), written.len());
    for (read, written) in read.iter().zip(&written) {
        assert_eq!(read.group, written.group);
        assert_eq!(
            encode_request(read).expect("encode"),
            encode_request(written).expect("encode")
        );
    }
    assert_eq!(encode_beats(&read, wait).expect("encode"), bytes);
}

#[test]
fn only_heartbeats_go_in_a_heartbeats_body() {
    let wait = std::time::Duration::from_millis(1);
    assert!(encode_beats(&[], wait).is_err());
    let many: Vec<_> = (0..=MAX_BEATS as u32).map(|n| heartbeat(n, "b")).collect();
    assert!(encode_beats(&many, wait).is_err());
    assert!(encode_beats(&many[..MAX_BEATS], wait).is_ok());
    let mut with_vote = vec![heartbeat(0, "b")];
    with_vote.push(every_request().remove(2));
    assert!(encode_beats(&with_vote, wait).is_err());

    // A body written by hand with a vote inside is refused whole.
    let inner = encode_request(&every_request()[2]).expect("encode");
    let mut body = BytesMut::new();
    body.put_u8(LAYOUT);
    body.put_u8(BEATS);
    body.put_u32(200);
    body.put_u32(1_000);
    body.put_u16(1);
    body.put_u32(inner.len() as u32);
    body.extend_from_slice(&inner);
    assert!(decode_beats(body.freeze()).is_err());
}

#[test]
fn a_cut_heartbeats_body_is_refused_at_every_length() {
    let written: Vec<_> = (0..3).map(|n| heartbeat(n, "b")).collect();
    let bytes = encode_beats(&written, std::time::Duration::from_millis(1)).expect("encode");
    for len in 0..bytes.len() {
        assert!(decode_beats(bytes.slice(..len)).is_err(), "{len}");
    }
    let mut longer = BytesMut::from(&bytes[..]);
    longer.put_u8(0);
    assert!(decode_beats(longer.freeze()).is_err());
}

#[test]
fn heartbeat_answers_read_back_in_order_and_only_at_their_count() {
    let written = every_reply();
    let bytes = encode_beats_reply(&written);
    let read = decode_beats_reply(bytes.clone(), written.len()).expect("decode");
    assert_eq!(read.len(), written.len());
    for (read, written) in read.iter().zip(&written) {
        assert_eq!(encode_reply(read), encode_reply(written));
    }
    assert!(decode_beats_reply(bytes.clone(), written.len() - 1).is_err());
    assert!(decode_beats_reply(bytes.clone(), written.len() + 1).is_err());
    for len in 0..bytes.len() {
        assert!(
            decode_beats_reply(bytes.slice(..len), written.len()).is_err(),
            "{len}"
        );
    }
}

/// A listener that could not read the body answers once for all of it.
#[test]
fn a_refusal_of_the_whole_body_refuses_every_heartbeat() {
    let refused = encode_reply(&Err(Refused::Unreachable("does not read".into())));
    let read = decode_beats_reply(refused, 3).expect("decode");
    assert_eq!(read.len(), 3);
    assert!(
        read.iter()
            .all(|answer| matches!(answer, Err(Refused::Unreachable(_))))
    );
    // An answer for one message is not an answer for many.
    let one = encode_reply(&Ok(RaftReply(Reply::Written)));
    assert!(decode_beats_reply(one, 3).is_err());
}

/// **The sender takes the highest layout it shares with the peer**, reads a
/// peer that states none as layout 6, and refuses when they share none.
#[test]
fn a_sender_chooses_a_layout_the_peer_reads() {
    let range =
        |lowest, highest| felix_wire::internal::RaftLayouts::new(lowest, highest).expect("range");
    assert_eq!(super::choose_layout(LAYOUTS, Some(LAYOUTS)), Some(LAYOUT));
    assert_eq!(
        super::choose_layout(range(6, 8), Some(range(4, 7))),
        Some(7)
    );
    assert_eq!(
        super::choose_layout(range(4, 7), Some(range(6, 8))),
        Some(7)
    );
    assert_eq!(super::choose_layout(range(6, 8), Some(range(9, 9))), None);
    assert_eq!(super::choose_layout(range(4, 8), None), Some(6));
    assert_eq!(super::choose_layout(range(7, 8), None), None);
    assert_eq!(
        super::UNSTATED_LAYOUTS,
        range(6, 6),
        "the unstated layout is frozen"
    );
}

/// **The layouts the handshake states are exactly what this build writes
/// and reads**, so a layout bump that forgets the range fails here rather
/// than refusing every peer.
#[test]
fn the_stated_layouts_are_the_ones_written_and_read() {
    let mut written: Vec<Bytes> = every_request()
        .iter()
        .map(|request| encode_request(request).expect("encode"))
        .collect();
    written.extend(every_reply().iter().map(encode_reply));
    let beats: Vec<RaftRequest> = every_request()
        .into_iter()
        .filter(|r| matches!(&r.body, Request::Append(rpc) if rpc.entries.is_empty()))
        .collect();
    assert!(!beats.is_empty(), "no heartbeat to send together");
    written.push(encode_beats(&beats, std::time::Duration::from_millis(1)).expect("beats"));
    written.push(encode_beats_reply(&every_reply()[..1]));
    for body in &written {
        assert!(LAYOUTS.contains(body[0]), "wrote layout {}", body[0]);
    }
    for layout in 0..=u8::MAX {
        let mut body = Bytes::copy_from_slice(&[layout]);
        assert_eq!(
            expect_layout(&mut body).is_ok(),
            LAYOUTS.contains(layout),
            "layout {layout}"
        );
    }
}

/// A base pull goes as request tag 11 and its answer as tag 9. An answer
/// naming more entries than a chunk may hold is refused before any is read.
#[test]
fn a_base_pull_reads_back_under_its_tags_and_its_cap() {
    let asked = encode_request(&request(Request::BasePull {
        from: member("c"),
        start: 12,
        max_bytes: 7,
        max_count: 5,
    }))
    .expect("encode");
    assert_eq!(asked[1], 11);
    let Request::BasePull {
        from,
        start,
        max_bytes,
        max_count,
    } = decode_request(asked).expect("decode").body
    else {
        panic!("not a base pull");
    };
    assert_eq!((from, start, max_bytes, max_count), (member("c"), 12, 7, 5));

    let answer = encode_reply(&Ok(RaftReply(Reply::Base {
        floor: 3,
        entries: Vec::new(),
        start: CarriedEnd {
            end: 3,
            switched: false,
        },
    })));
    assert_eq!(answer[1], 9);
    // Only a chunk that starts apart from its index names where.
    let at = encode_reply(&Ok(RaftReply(Reply::Base {
        floor: 3,
        entries: some_entries(),
        start: CarriedEnd {
            end: 40,
            switched: false,
        },
    })));
    assert_eq!(at[1], 10);
    let blank = EntryOf::<ShardTypes>::new_blank(log_id(2, 8));
    let mut body = BytesMut::new();
    body.put_u8(LAYOUT);
    body.put_u8(9);
    body.put_u64(3);
    let over = crate::raft::base_pull::MAX_BASE_ENTRIES + 1;
    body.put_u32(over);
    for _ in 0..over {
        put_entry(&mut body, &blank).expect("entry");
    }
    let err = decode_reply(body.freeze()).err().expect("refused");
    assert!(err.to_string().contains("base entries"), "{err}");
}

/// **Appends that carry entries to one member of one group share an order
/// key, whatever else differs; nothing else has one.**
#[test]
fn an_append_with_entries_is_ordered_by_its_group_and_member() {
    let append = |to: &str, seq: u64, prev: u64| {
        let mut request = request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: Some(log_id(2, prev)),
            leader_commit: None,
            entries: some_entries(),
        }));
        request.to = member(to);
        request.beat.seq = seq;
        super::order_key(&super::encode_request(&request).expect("encodes"))
    };
    let key = append("b", 5, 3).expect("an append with entries has a key");
    assert_eq!(append("b", 9, 7), Some(key));
    assert_ne!(append("c", 5, 3), Some(key));
    let heartbeat = request(Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: Some(log_id(2, 3)),
        leader_commit: None,
        entries: Vec::new(),
    }));
    assert_eq!(
        super::order_key(&super::encode_request(&heartbeat).expect("encodes")),
        None
    );
}

/// Sizing the buffers up front must not move a byte: every request, reply
/// and heartbeats body hashes to what the encoder wrote before it sized them.
#[test]
fn encodings_match_their_golden_digest() {
    fn fnv(hash: &mut u64, bytes: &[u8]) {
        for byte in bytes {
            *hash ^= u64::from(*byte);
            *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
    let mut hash = 0xcbf2_9ce4_8422_2325;
    for written in every_request() {
        fnv(&mut hash, &encode_request(&written).expect("encode"));
    }
    for written in every_reply() {
        fnv(&mut hash, &encode_reply(&written));
    }
    let beats: Vec<RaftRequest> = every_request()
        .into_iter()
        .chain(every_request())
        .filter(|beat| matches!(&beat.body, Request::Append(rpc) if rpc.entries.is_empty()))
        .collect();
    fnv(
        &mut hash,
        &encode_beats(&beats, Duration::from_micros(250)).expect("encode"),
    );
    fnv(&mut hash, &encode_beats_reply(&every_reply()));
    assert_eq!(hash, 0x9131_abe9_9296_b490, "digest {hash:#018x}");
}

/// **The offset-rule marker is a new tag.** It round-trips as a bare
/// marker, a build that predates it refuses the entry by its tag rather
/// than store an empty record that takes an offset, and a marker that
/// names anything else is neither sent nor read.
#[test]
fn an_offset_rule_marker_is_its_own_tag_and_carries_nothing_else() {
    let append = |command| {
        request(Request::Append(AppendEntriesRequest {
            vote: vote(2, true),
            prev_log_id: None,
            entries: vec![EntryOf::<ShardTypes>::new_normal(log_id(2, 13), command)],
            leader_commit: None,
        }))
    };
    let marker = Command::offset_rule_marker();
    let bytes = encode_request(&append(marker.clone())).expect("encode");
    assert_eq!(bytes[0], 7, "the layout is unchanged");
    let Request::Append(read) = decode_request(bytes.clone()).expect("decode").body else {
        panic!("not an append");
    };
    let EntryPayload::Normal(command) = &read.entries[0].payload else {
        panic!("not a normal entry");
    };
    assert_eq!(*command, marker);
    assert!(command.offset_rule && command.is_bare_marker());
    // The tag, then a zero time and a zero length.
    let at = bytes.len() - 4 - 8 - 1;
    assert_eq!(bytes[at], ENTRY_OFFSET_RULE);
    const { assert!(ENTRY_OFFSET_RULE == ENTRY_COND_PIECE + 1) };
    let mut older = BytesMut::from(&bytes[..]);
    older[at] = ENTRY_BATCH + 1;
    let refused = decode_request(older.freeze()).expect_err("refused");
    assert!(
        refused.to_string().contains("is not an entry payload"),
        "{refused}"
    );
    // A marker with a record is never sent, and never read.
    let mut loaded = marker.clone();
    loaded.payload = Bytes::from_static(b"x");
    assert!(encode_request(&append(loaded)).is_err());
    let mut forged = BytesMut::from(&bytes[..bytes.len() - 4]);
    forged.put_u32(1);
    forged.put_u8(b'x');
    let refused = decode_request(forged.freeze()).expect_err("refused");
    assert!(
        refused.to_string().contains("names something else"),
        "{refused}"
    );
}

/// A batch entry of `count` records, numbered for `producer` or expected
/// at `expected`.
fn batch_entry(count: u32, producer: Option<u64>, expected: Option<u64>) -> Command {
    let mut packed =
        felix_storage::segment::frame::PackedRecords::with_capacity(count as usize, 64);
    for n in 0..count {
        let headers = (n == 1).then_some(&b"h"[..]);
        packed.push(200 + u64::from(n), b"record", headers, Some(&b"pub"[..]));
    }
    let (packed, payload) = packed.finish();
    Command {
        offset_rule: false,
        packed,
        timestamp_micros: 200,
        payload,
        producer: producer.map(|sequence| crate::raft::types::ProducerMark {
            producer_id: 7,
            sequence,
            position: 0,
            len: count,
        }),
        expected,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
        cond: None,
    }
}

fn batch_append(command: Command) -> RaftRequest {
    request(Request::Append(AppendEntriesRequest {
        vote: vote(2, true),
        prev_log_id: None,
        entries: vec![EntryOf::<ShardTypes>::new_normal(log_id(2, 14), command)],
        leader_commit: None,
    }))
}

/// **A batch entry reads back as written, plain, numbered or conditional,
/// and a build without its tag refuses it by name** rather than store the
/// packed records as one record.
#[test]
fn a_batch_entry_reads_back_and_is_refused_by_its_tag_on_an_older_build() {
    for command in [
        batch_entry(3, None, None),
        batch_entry(2, Some(4), None),
        batch_entry(4, None, Some(30)),
    ] {
        let written = batch_append(command.clone());
        let bytes = encode_request(&written).expect("encode");
        let Request::Append(read) = decode_request(bytes.clone()).expect("decode").body else {
            panic!("not an append");
        };
        assert!(
            read.entries[0].payload == EntryPayload::Normal(command.clone()),
            "{:?}",
            read.entries[0].payload
        );
        // The tag, the count, the flags, the numbering and the expected
        // offset, the time, the length and the packed records.
        let numbered = if command.producer.is_some() { 16 } else { 0 };
        let expected = if command.expected.is_some() { 8 } else { 0 };
        let at = bytes.len() - command.payload.len() - 4 - 8 - expected - numbered - 1 - 4 - 1;
        assert_eq!(bytes[at], ENTRY_BATCH);
        let mut unknown = BytesMut::from(&bytes[..]);
        unknown[at] = ENTRY_BATCH + 1;
        let refused = decode_request(unknown.freeze()).expect_err("refused");
        assert!(
            refused.to_string().contains("is not an entry payload"),
            "{refused}"
        );
    }
}

/// **A batch entry no leader proposes is refused on both sides of the
/// wire**: one record, a count its records do not match, a flag this build
/// lacks, or a publisher outside its records.
#[test]
fn a_malformed_batch_entry_is_refused() {
    let mut one = batch_entry(2, None, None);
    one.packed = 1;
    assert!(encode_request(&batch_append(one)).is_err());
    let mut attributed = batch_entry(2, None, None);
    attributed.publisher = Some(Bytes::from_static(b"p"));
    assert!(encode_request(&batch_append(attributed)).is_err());
    let mut both = batch_entry(2, Some(1), Some(3));
    both.expected = Some(3);
    assert!(encode_request(&batch_append(both)).is_err());

    let bytes = encode_request(&batch_append(batch_entry(3, None, None))).expect("encode");
    let payload = batch_entry(3, None, None).payload;
    let at = bytes.len() - payload.len() - 4 - 8 - 1 - 4;
    for (count, flags) in [(2, 0), (4, 0), (3, 4)] {
        let mut changed = BytesMut::from(&bytes[..]);
        changed[at..at + 4].copy_from_slice(&u32::to_be_bytes(count));
        changed[at + 4] = flags;
        assert!(
            decode_request(changed.freeze()).is_err(),
            "{count} records, flags {flags}"
        );
    }
}

/// **A control listener carries what keeps leaders and leases in place, and
/// nothing a write waits on or that moves bulk.** A written report sent
/// there would add a hop between runtimes to every `Quorum` write.
#[test]
fn the_control_listener_carries_heartbeats_and_votes_only() {
    let body = |tag| [LAYOUT, tag, 0, 0, 0, 0];
    for tag in [APPEND, VOTE, PRE_VOTE, TRANSFER_LEADER, READ_INDEX, BEATS] {
        assert!(for_control_listener(&body(tag)), "tag {tag}");
    }
    for tag in [APPEND_ENTRIES, SNAPSHOT, WRITTEN, WATCHED, BASE_PULL] {
        assert!(!for_control_listener(&body(tag)), "tag {tag}");
    }
    assert!(!for_control_listener(&[LAYOUT]));
}
