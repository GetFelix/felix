use super::*;
use crate::log::{BatchPiece, CondPiece};
use crate::raft_log::tests::{Codec, TestEntry, Types, blank, membership, normal};

type MembershipOf = <Types as openraft::RaftTypeConfig>::Membership;

fn round_trip(entry: &TestEntry, base_offset: Offset) -> Frame {
    let frame = frame_from_entry::<Types, Codec>(&Codec, entry, base_offset, 7).expect("frame");
    let back = entry_from_frame::<Types, Codec>(&Codec, frame.clone(), 1).expect("entry");
    assert_eq!(&back, entry);
    frame
}

#[test]
fn every_kind_of_entry_round_trips_as_its_frame() {
    let cases = [
        (blank(2, 5), FrameKind::Blank, 0),
        (membership(2, 6), FrameKind::Membership, 0),
        (normal(2, 7, "trim:3"), FrameKind::Trim { floor: 3 }, 0),
        (
            normal(2, 8, "record"),
            FrameKind::Data { producer: None },
            1,
        ),
        (
            normal(2, 9, "headers:h"),
            FrameKind::Data { producer: None },
            1,
        ),
    ];
    for (entry, kind, count) in cases {
        let frame = round_trip(&entry, 40);
        assert_eq!((frame.kind, frame.count()), (kind, count), "{entry:?}");
        assert_eq!(
            (frame.index, frame.generation, frame.base_offset),
            (entry.log_id.index, 3, 40)
        );
    }
}

#[test]
fn a_conditional_that_misses_its_index_is_a_blank() {
    let frame = round_trip(&blank(2, 5), 5);
    let missed =
        frame_from_entry::<Types, Codec>(&Codec, &normal(2, 5, "at:4"), 5, 7).expect("frame");
    assert_eq!(missed, frame);
}

#[test]
fn a_frame_below_the_first_index_or_with_a_foreign_blank_is_refused() {
    let frame = frame_from_entry::<Types, Codec>(&Codec, &blank(2, 5), 5, 7).expect("frame");
    entry_from_frame::<Types, Codec>(&Codec, frame.clone(), 6).expect_err("purged");
    let foreign = Frame {
        generation: 4,
        ..frame
    };
    entry_from_frame::<Types, Codec>(&Codec, foreign, 1).expect_err("another generation");
}

/// [`Codec`] with every command's record marked `mark`.
#[derive(Clone, Copy)]
struct Marked(RecordMark);

impl EntryCodec<Types> for Marked {
    fn encode_data(&self, data: &String) -> io::Result<AppendRecord> {
        let mut record = Codec.encode_data(data)?;
        record.mark = self.0;
        Ok(record)
    }

    fn decode_data(&self, record: LogRecord) -> io::Result<String> {
        Codec.decode_data(record)
    }

    fn encode_membership(&self, membership: &MembershipOf) -> io::Result<Bytes> {
        Codec.encode_membership(membership)
    }

    fn decode_membership(&self, payload: &[u8]) -> io::Result<MembershipOf> {
        Codec.decode_membership(payload)
    }

    fn encode_node_id(&self, node_id: &u64) -> String {
        Codec.encode_node_id(node_id)
    }

    fn decode_node_id(&self, leader: &str) -> io::Result<u64> {
        Codec.decode_node_id(leader)
    }
}

#[test]
fn a_mark_a_frame_has_no_place_for_is_refused() {
    let batch = ProducerBatch {
        producer_id: 9,
        sequence: 4,
        len: 2,
    };
    let piece = BatchPiece {
        producer_id: 9,
        sequence: 4,
        position: 1,
        len: 2,
    };
    let cond = CondPiece {
        position: 0,
        len: 2,
    };
    for mark in [
        RecordMark::Opens(batch),
        RecordMark::Continues,
        RecordMark::Piece(piece),
        RecordMark::CondPiece(cond),
        RecordMark::CounterDelta,
    ] {
        frame_from_entry::<Types, Marked>(&Marked(mark), &normal(1, 1, "x"), 1, 7)
            .expect_err("no place for it");
    }
    // A producer's batch of one record keeps its producer, and so do the
    // other marks a frame has a kind for.
    let single = RecordMark::Opens(ProducerBatch { len: 1, ..batch });
    for mark in [single, RecordMark::Commit, RecordMark::Group] {
        let codec = Marked(mark);
        let entry = normal(1, 1, "x");
        let frame = frame_from_entry::<Types, Marked>(&codec, &entry, 1, 7).expect("frame");
        let back = entry_from_frame::<Types, Marked>(&codec, frame, 1).expect("entry");
        assert_eq!(back, entry, "{mark:?}");
    }
}
