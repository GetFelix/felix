use super::*;
use crate::log::Index;
use crate::log::{BatchPiece, CondPiece};
use crate::raft_log::tests::{Codec, TestEntry, Types, blank, membership, normal};

type MembershipOf = <Types as openraft::RaftTypeConfig>::Membership;

fn round_trip(entry: &TestEntry, base_offset: Offset) -> Frame {
    let frame =
        frame_from_entry::<Types, Codec>(&Codec, entry, base_offset, false, 7).expect("frame");
    let back =
        entry_from_frame::<Types, Codec>(&Codec, frame.clone(), Index::new(1)).expect("entry");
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
            (Index::new(entry.log_id.index), 3, 40)
        );
    }
}

#[test]
fn a_conditional_that_misses_its_index_is_a_blank() {
    let frame = round_trip(&blank(2, 5), 5);
    let missed = frame_from_entry::<Types, Codec>(&Codec, &normal(2, 5, "at:4"), 5, false, 7)
        .expect("frame");
    assert_eq!(missed, frame);
}

/// **A conditional is decided at the entry's base offset, not its index.**
/// Entry 9 based at offset 4: `expected` 4 lands, `expected` 9 does not.
/// Deciding at the index would store a record at an offset the publisher
/// did not ask for and refuse the one it did.
#[test]
fn a_conditional_is_decided_at_its_base_offset_not_its_index() {
    let landed = frame_from_entry::<Types, Codec>(&Codec, &normal(2, 9, "at:4"), 4, false, 7)
        .expect("frame");
    assert_eq!(landed.kind, FrameKind::Data { producer: None });
    assert_eq!((landed.index, landed.base_offset), (Index::new(9), 4));
    let missed = frame_from_entry::<Types, Codec>(&Codec, &normal(2, 9, "at:9"), 4, false, 7)
        .expect("frame");
    assert_eq!(missed.kind, FrameKind::Blank);
}

#[test]
fn a_frame_below_the_first_index_or_with_a_foreign_blank_is_refused() {
    let frame = frame_from_entry::<Types, Codec>(&Codec, &blank(2, 5), 5, false, 7).expect("frame");
    entry_from_frame::<Types, Codec>(&Codec, frame.clone(), Index::new(6)).expect_err("purged");
    let foreign = Frame {
        generation: 4,
        ..frame
    };
    entry_from_frame::<Types, Codec>(&Codec, foreign, Index::new(1))
        .expect_err("another generation");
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

/// The mark the frame for a command marked `mark` reads back with.
fn mark_read_back(mark: RecordMark) -> io::Result<RecordMark> {
    let frame = frame_from_entry::<Types, Marked>(&Marked(mark), &normal(1, 1, "x"), 1, false, 7)?;
    let back = entry_from_frame::<Types, Marked>(&Marked(mark), frame.clone(), Index::new(1))?;
    assert_eq!(back, normal(1, 1, "x"));
    let record = record_of(frame.kind, frame.body, frame.index, 1, frame.generation)?;
    Ok(record.mark)
}

#[test]
fn every_mark_the_raft_path_writes_reads_back_the_same() {
    let batch = ProducerBatch {
        producer_id: 9,
        sequence: 4,
        len: 3,
    };
    let piece = BatchPiece {
        producer_id: 9,
        sequence: 4,
        position: 2,
        len: 3,
    };
    // Every piece of a conditional batch keeps its place, so a reader still
    // holds the batch back until its last piece is in.
    let conds = (0..3).map(|position| RecordMark::CondPiece(CondPiece { position, len: 3 }));
    let single = RecordMark::Opens(ProducerBatch { len: 1, ..batch });
    let marks = [
        RecordMark::None,
        RecordMark::Commit,
        RecordMark::Group,
        RecordMark::Trim { floor: 0 },
        single,
        RecordMark::Opens(batch),
        RecordMark::Piece(piece),
    ];
    for mark in marks.into_iter().chain(conds) {
        assert_eq!(mark_read_back(mark).expect("frame"), mark);
    }
    let frame = frame_from_entry::<Types, Marked>(
        &Marked(RecordMark::Piece(piece)),
        &normal(1, 1, "x"),
        1,
        false,
        7,
    )
    .expect("frame");
    assert!(matches!(frame.kind, FrameKind::Piece(_)));
    assert_eq!(frame.count(), 1);
}

#[test]
fn a_mark_nothing_writes_on_a_raft_log_is_refused() {
    for mark in [
        RecordMark::Continues,
        RecordMark::CounterDelta,
        RecordMark::CounterCheckpoint,
    ] {
        mark_read_back(mark).expect_err("no place for it");
    }
}

#[test]
fn a_piece_frame_outside_its_batch_is_refused() {
    let frame =
        frame_from_entry::<Types, Codec>(&Codec, &normal(1, 1, "x"), 1, false, 7).expect("frame");
    let piece = PieceTag {
        producer_id: 9,
        sequence: 4,
        position: 3,
        len: 3,
        flags: 0,
    };
    let bad = Frame {
        kind: FrameKind::Piece(piece),
        ..frame
    };
    entry_from_frame::<Types, Codec>(&Codec, bad.clone(), Index::new(1))
        .expect_err("past its batch");
    let with_producer = PieceTag {
        position: 0,
        flags: crate::segment::frame::PIECE_CONDITIONAL,
        ..piece
    };
    let bad = Frame {
        kind: FrameKind::Piece(with_producer),
        ..bad
    };
    entry_from_frame::<Types, Codec>(&Codec, bad, Index::new(1))
        .expect_err("a conditional piece has no producer");
}

/// **An append writes the same bytes from a borrowed record as from a built
/// frame**, so writing without building one leaves the on-disk format as
/// it was.
#[test]
fn a_borrowed_frame_encodes_as_the_frame_built_from_its_record() {
    use crate::segment::frame::{WriteFrame, encode_frame};

    let batch = ProducerBatch {
        producer_id: 9,
        sequence: 4,
        len: 3,
    };
    let marks = [
        RecordMark::None,
        RecordMark::Commit,
        RecordMark::Group,
        RecordMark::GenerationStart,
        RecordMark::Membership,
        RecordMark::Trim { floor: 2 },
        RecordMark::Opens(ProducerBatch { len: 1, ..batch }),
        RecordMark::Opens(batch),
        RecordMark::Piece(BatchPiece {
            producer_id: 9,
            sequence: 4,
            position: 1,
            len: 3,
        }),
        RecordMark::CondPiece(CondPiece {
            position: 1,
            len: 3,
        }),
    ];
    // A record-holding mark goes once with headers and a publisher, once
    // with neither.
    for (mark, bare) in marks
        .into_iter()
        .flat_map(|mark| [(mark, false), (mark, true)])
    {
        let holds_record = matches!(
            mark,
            RecordMark::None
                | RecordMark::Commit
                | RecordMark::Opens(_)
                | RecordMark::Piece(_)
                | RecordMark::CondPiece(_)
        );
        let record = AppendRecord {
            payload: Bytes::from_static(b"payload"),
            timestamp_micros: 77,
            mark,
            publisher: (holds_record && !bare).then(|| Bytes::from_static(b"me")),
            headers: (holds_record && !bare).then(|| Box::new(Bytes::from_static(b"hdr"))),
        };
        let built = frame_from_record(record.clone(), 3, Index::new(11), 40, false).expect("frame");
        let borrowed = frame_ref(&record, 3, Index::new(11), 40, false).expect("frame");
        assert_eq!(borrowed.check(), Ok(()), "{mark:?} bare {bare}");
        assert_eq!(
            (borrowed.count(), WriteFrame::encoded_len(&borrowed)),
            (built.count(), built.encoded_len()),
            "{mark:?}"
        );
        let (mut want, mut got) = (Vec::new(), Vec::new());
        encode_frame(&mut want, &built);
        borrowed.encode(&mut got);
        assert_eq!(got, want, "{mark:?} bare {bare}");
    }
}

/// Three records packed as a batch entry's payload, the second with headers
/// and a publisher.
fn packed_three() -> (u32, Bytes) {
    let mut packed = crate::segment::frame::PackedRecords::with_capacity(3, 64);
    packed.push(10, b"zero", None, None);
    packed.push(11, b"one", Some(b"hdr"), Some(b"me"));
    packed.push(12, b"two", None, None);
    packed.finish()
}

fn batch_record(sequenced: bool) -> AppendRecord {
    let (count, payload) = packed_three();
    AppendRecord {
        payload,
        timestamp_micros: 10,
        mark: RecordMark::Batch(EntryBatch {
            count,
            sequenced,
            producer_id: if sequenced { 9 } else { 0 },
            sequence: if sequenced { 4 } else { 0 },
        }),
        publisher: None,
        headers: None,
    }
}

/// **A batch entry is one data frame of all its records**, written from the
/// packed payload as is, and read back as the same packed record. A read of
/// the frame's records gives each at its own offset, a producer's batch as
/// its opening record and its pieces.
#[test]
fn a_batch_entry_is_one_data_frame_of_its_records() {
    use crate::segment::frame::{WriteFrame, encode_frame};

    for sequenced in [false, true] {
        let record = batch_record(sequenced);
        let built = frame_from_record(record.clone(), 3, Index::new(11), 40, true).expect("frame");
        let borrowed = frame_ref(&record, 3, Index::new(11), 40, true).expect("frame");
        assert_eq!(borrowed.check(), Ok(()));
        assert_eq!((built.count(), borrowed.count()), (3, 3));
        assert_eq!(built.end_offset(), Some(43));
        let producer = sequenced.then_some(ProducerTag {
            producer_id: 9,
            first_sequence: 4,
        });
        assert_eq!(built.kind, FrameKind::Data { producer });
        let (mut want, mut got) = (Vec::new(), Vec::new());
        encode_frame(&mut want, &built);
        borrowed.encode(&mut got);
        assert_eq!(got, want, "sequenced {sequenced}");

        let back = record_from_frame(built.clone()).expect("record");
        assert_eq!(
            (back.offset, back.mark, &back.payload),
            (40, record.mark, &record.payload)
        );
        let records = records_from_frame(built).expect("records");
        let offsets: Vec<_> = records.iter().map(|record| record.offset).collect();
        assert_eq!(offsets, [40, 41, 42]);
        assert_eq!(records[1].payload, Bytes::from_static(b"one"));
        assert_eq!(records[1].publisher, Some(Bytes::from_static(b"me")));
        assert_eq!(
            records[1].headers.as_deref(),
            Some(&Bytes::from_static(b"hdr"))
        );
        let marks: Vec<_> = records.iter().map(|record| record.mark).collect();
        if sequenced {
            assert_eq!(
                marks[0],
                RecordMark::Opens(ProducerBatch {
                    producer_id: 9,
                    sequence: 4,
                    len: 3
                })
            );
            assert!(matches!(marks[2], RecordMark::Piece(piece) if piece.position == 2));
        } else {
            assert!(marks.iter().all(|mark| *mark == RecordMark::None));
        }
    }
}

/// A batch entry that does not hold what its mark says is refused before
/// it is written: a frame of it would carry offsets no member agrees on.
#[test]
fn a_malformed_batch_entry_is_refused() {
    use crate::segment::frame::WriteFrame;

    let mut short = batch_record(true);
    short.payload = short.payload.slice(..short.payload.len() - 1);
    let mut miscounted = batch_record(false);
    if let RecordMark::Batch(batch) = &mut miscounted.mark {
        batch.count = 4;
    }
    for record in [short, miscounted] {
        let borrowed = frame_ref(&record, 3, Index::new(11), 40, false).expect("frame");
        borrowed.check().expect_err("does not unpack");
        frame_from_record(record, 3, Index::new(11), 40, false).expect_err("does not unpack");
    }
    let mut one = batch_record(false);
    if let RecordMark::Batch(batch) = &mut one.mark {
        batch.count = 1;
    }
    frame_ref(&one, 3, Index::new(11), 40, false).expect_err("a batch of one is its record");
    let mut named = batch_record(false);
    named.publisher = Some(Bytes::from_static(b"me"));
    frame_ref(&named, 3, Index::new(11), 40, false).expect_err("records carry their own");
    let mut stray = batch_record(false);
    if let RecordMark::Batch(batch) = &mut stray.mark {
        batch.producer_id = 9;
    }
    frame_ref(&stray, 3, Index::new(11), 40, false).expect_err("no producer to name");
}
