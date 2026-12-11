use crate::log::Index;
use std::path::Path;

use bytes::Bytes;

use super::*;
use crate::segment::format::SegmentHeader;
use crate::segment::frame::scan::{FrameScan, scan_frames};
use crate::segment::scan::TailRepair;

pub(super) fn record(i: u64) -> FrameRecord {
    FrameRecord {
        timestamp_micros: i.wrapping_add(1_000),
        payload: Bytes::from(format!("payload-{i}")),
        headers: (i % 3 == 1).then(|| Bytes::from(format!("h{i}"))),
        publisher: (i % 2 == 1).then(|| Bytes::from_static(b"alice")),
    }
}

pub(super) fn data(index: u64, base_offset: Offset, count: u64) -> Frame {
    Frame {
        switched: false,
        kind: FrameKind::Data { producer: None },
        index: Index::new(index),
        generation: 2,
        base_offset,
        body: FrameBody::Records(
            (0..count)
                .map(|i| record(base_offset.wrapping_add(i)))
                .collect(),
        ),
    }
}

pub(super) fn blank(index: u64, base_offset: Offset) -> Frame {
    Frame {
        switched: false,
        kind: FrameKind::Blank,
        index: Index::new(index),
        generation: 2,
        base_offset,
        body: FrameBody::Opaque(Bytes::new()),
    }
}

pub(super) fn segment_header(first_index: u64, base_offset: Offset) -> FrameSegmentHeader {
    FrameSegmentHeader {
        switched: false,
        base_offset,
        first_index: Index::new(first_index),
        created_at_micros: 7,
    }
}

/// Write a segment holding `frames` and return its bytes and where each
/// frame starts and ends.
pub(super) fn write_segment(
    path: &Path,
    header: FrameSegmentHeader,
    frames: &[Frame],
) -> (Vec<u8>, Vec<(u64, u64)>) {
    let mut bytes = header.encode().to_vec();
    let mut spans = Vec::new();
    for frame in frames {
        let start = bytes.len() as u64;
        encode_frame(&mut bytes, frame);
        spans.push((start, bytes.len() as u64));
    }
    std::fs::write(path, &bytes).expect("write");
    (bytes, spans)
}

pub(super) fn scan(path: &Path, checksum_tail: bool) -> crate::Result<FrameScan> {
    scan_frames(
        path,
        0,
        "t/ns/s/0",
        64,
        TailRepair {
            checksum_tail,
            unsynced_from: None,
        },
    )
}

fn round_trip(frame: &Frame) {
    let mut bytes = Vec::new();
    let len = encode_frame(&mut bytes, frame);
    assert_eq!(len, bytes.len() as u64);
    assert_eq!(len, frame.encoded_len());
    // The checksum is carried on from the header's hash: it must match one
    // taken over the bytes afresh.
    let mut fresh = bytes.clone();
    reseal(&mut fresh);
    assert_eq!(fresh, bytes, "the checksums differ from a fresh hash");
    let (decoded, used) = decode_frame(&bytes).expect("decode");
    assert_eq!(&decoded, frame);
    assert_eq!(used, len);
}

#[test]
fn every_kind_of_frame_round_trips() {
    let opaque = |kind| Frame {
        switched: false,
        kind,
        index: Index::new(9),
        generation: 4,
        base_offset: 30,
        body: FrameBody::Opaque(Bytes::from_static(b"engine bytes")),
    };
    round_trip(&data(1, 10, 5));
    round_trip(&Frame {
        kind: FrameKind::Data {
            producer: Some(ProducerTag {
                producer_id: 77,
                first_sequence: 1 << 40,
            }),
        },
        ..data(2, 15, 3)
    });
    round_trip(&Frame {
        kind: FrameKind::Commit,
        ..data(3, 18, 1)
    });
    round_trip(&Frame {
        kind: FrameKind::Cache,
        ..data(4, 19, 2)
    });
    for (producer_id, sequence, flags) in [(77, 1 << 40, 0), (0, 0, super::PIECE_CONDITIONAL)] {
        round_trip(&Frame {
            kind: FrameKind::Piece(super::PieceTag {
                producer_id,
                sequence,
                position: 2,
                len: 3,
                flags,
            }),
            ..data(4, 19, 1)
        });
    }
    let two = Frame {
        kind: FrameKind::Piece(super::PieceTag {
            producer_id: 77,
            sequence: 1,
            position: 0,
            len: 2,
            flags: 0,
        }),
        ..data(4, 19, 2)
    };
    assert!(two.check().is_err(), "a piece frame holds one record");
    round_trip(&blank(5, 21));
    for kind in [
        FrameKind::Membership,
        FrameKind::Group,
        FrameKind::Trim { floor: 12 },
        FrameKind::Refused { expected: 29 },
    ] {
        round_trip(&opaque(kind));
    }
}

#[test]
fn records_keep_their_parts_and_take_their_offsets_from_the_frame() {
    let frame = Frame {
        body: FrameBody::Records(vec![
            FrameRecord {
                timestamp_micros: 1,
                payload: Bytes::new(),
                headers: Some(Bytes::new()),
                publisher: Some(Bytes::new()),
            },
            FrameRecord {
                timestamp_micros: 2,
                payload: Bytes::from_static(b"p"),
                headers: Some(Bytes::from_static(b"key")),
                publisher: Some(Bytes::from(vec![b'x'; MAX_PUBLISHER_BYTES])),
            },
            record(0),
        ]),
        ..data(1, 100, 0)
    };
    round_trip(&frame);
    assert_eq!(frame.end_offset(), Some(103));
    assert_eq!(frame.records_from(101), &frame.records()[1..]);
    assert_eq!(frame.records_from(99), frame.records());
    assert!(frame.records_from(103).is_empty());
}

#[test]
fn the_smallest_record_takes_twenty_bytes() {
    // The restore time line's burst bound counts the offsets one entry can
    // hold with this as the smallest record.
    let empty = FrameRecord {
        timestamp_micros: 0,
        payload: Bytes::new(),
        headers: None,
        publisher: None,
    };
    assert_eq!(empty.encoded_len(), 20);
}

#[test]
fn every_prefix_of_a_frame_is_truncated() {
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, &data(1, 0, 4));
    for cut in 0..bytes.len() {
        let err = decode_frame(&bytes[..cut]).expect_err("prefix");
        assert!(
            matches!(err.kind, CorruptionKind::Truncated { .. }),
            "cut at {cut}: {err}"
        );
    }
}

#[test]
fn a_changed_byte_anywhere_is_refused() {
    let frame = Frame {
        kind: FrameKind::Data {
            producer: Some(ProducerTag {
                producer_id: 1,
                first_sequence: 2,
            }),
        },
        ..data(1, 0, 3)
    };
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, &frame);
    let header_len = (FRAME_HEADER_LEN + 16) as usize;
    for at in 0..bytes.len() {
        let mut bad = bytes.clone();
        bad[at] ^= 0x10;
        let err = decode_frame(&bad).expect_err("flipped");
        let expected = if at < 4 {
            // The kind and length word: an unknown kind, a header that no
            // longer verifies, or a length that no longer fits.
            matches!(
                err.kind,
                CorruptionKind::FrameKind { .. }
                    | CorruptionKind::FrameHeaderChecksum { .. }
                    | CorruptionKind::Truncated { .. }
            )
        } else if at < header_len - 4 {
            matches!(err.kind, CorruptionKind::FrameHeaderChecksum { .. })
        } else {
            matches!(err.kind, CorruptionKind::FrameChecksum { .. })
        };
        assert!(expected, "flip at {at}: {err}");
    }
}

/// Re-stamp both checksums, so a test can build a frame that verifies but
/// was written wrong.
pub(super) fn reseal(bytes: &mut [u8]) {
    let header_len = header_len_of(read_u32(bytes, 0)).expect("kind") as usize;
    let crc = crc32(&[&bytes[..header_len - 8]]);
    bytes[header_len - 8..header_len - 4].copy_from_slice(&crc.to_be_bytes());
    let sum = crc32(&[&bytes[..header_len - 4], &bytes[header_len..]]);
    bytes[header_len - 4..header_len].copy_from_slice(&sum.to_be_bytes());
}

#[test]
fn a_verified_frame_of_the_wrong_shape_is_refused() {
    let mut good = Vec::new();
    encode_frame(&mut good, &data(1, 0, 2));
    let shape = |bytes: &[u8]| {
        matches!(
            decode_frame(bytes).expect_err("shape").kind,
            CorruptionKind::FrameShape { .. }
        )
    };

    // Another stream's frame.
    let mut bad = good.clone();
    bad[32..36].copy_from_slice(&3u32.to_be_bytes());
    reseal(&mut bad);
    assert!(shape(&bad));

    // A count the records do not fill, and a data frame with none.
    for count in [0u32, 1, 3] {
        let mut bad = good.clone();
        bad[28..32].copy_from_slice(&count.to_be_bytes());
        reseal(&mut bad);
        assert!(shape(&bad), "count {count}");
    }

    // A record out of place.
    let mut bad = good.clone();
    let second = (FRAME_HEADER_LEN + record(0).encoded_len()) as usize;
    bad[second + 8..second + 12].copy_from_slice(&5u32.to_be_bytes());
    reseal(&mut bad);
    assert!(shape(&bad));

    // A blank frame claiming a record.
    let mut bad = Vec::new();
    encode_frame(&mut bad, &blank(1, 0));
    bad[28..32].copy_from_slice(&1u32.to_be_bytes());
    reseal(&mut bad);
    assert!(shape(&bad));
}

#[test]
fn a_frame_that_cannot_be_written_is_caught_before_it_is() {
    assert!(data(1, 0, 0).check().is_err());
    assert!(
        Frame {
            kind: FrameKind::Commit,
            ..data(1, 0, 2)
        }
        .check()
        .is_err()
    );
    assert!(
        Frame {
            body: FrameBody::Opaque(Bytes::new()),
            ..data(1, 0, 1)
        }
        .check()
        .is_err()
    );
    assert!(
        Frame {
            body: FrameBody::Records(vec![record(0)]),
            ..blank(1, 0)
        }
        .check()
        .is_err()
    );
    let mut long = record(1);
    long.publisher = Some(Bytes::from(vec![0; MAX_PUBLISHER_BYTES + 1]));
    assert!(
        Frame {
            body: FrameBody::Records(vec![long]),
            ..data(1, 0, 0)
        }
        .check()
        .is_err()
    );
}

#[test]
fn a_frame_segment_and_a_record_segment_refuse_each_other() {
    let header = segment_header(5, 40);
    assert_eq!(FrameSegmentHeader::decode(&header.encode()), Ok(header));
    // A build that reads only records refuses the flag.
    assert!(matches!(
        SegmentHeader::decode(&header.encode())
            .expect_err("flag")
            .kind,
        CorruptionKind::SegmentFlags { found: FRAMES_FLAG }
    ));
    let records = SegmentHeader::new(40, 7).encode();
    let mut longer = records.to_vec();
    longer.extend_from_slice(&[0; 4]);
    assert!(matches!(
        FrameSegmentHeader::decode(&longer)
            .expect_err("records")
            .kind,
        CorruptionKind::SegmentFlags { found: 0 }
    ));
    let mut bad = header.encode();
    bad[20] ^= 1;
    assert!(matches!(
        FrameSegmentHeader::decode(&bad).expect_err("crc").kind,
        CorruptionKind::SegmentHeaderChecksum { .. }
    ));
}

#[test]
fn a_piece_tag_that_is_not_a_place_in_a_batch_is_refused() {
    let tag = |producer_id, sequence, position, len, flags| super::PieceTag {
        producer_id,
        sequence,
        position,
        len,
        flags,
    };
    let conditional = super::PIECE_CONDITIONAL;
    for bad in [
        // Flags this build does not know.
        tag(9, 1, 0, 2, 2),
        tag(9, 1, 0, 2, 1 << 31),
        tag(0, 0, 0, 2, conditional | 4),
        // A conditional batch has no producer or sequence.
        tag(9, 0, 0, 2, conditional),
        tag(0, 1, 0, 2, conditional),
        // A place outside the batch.
        tag(9, 1, 2, 2, 0),
        tag(0, 0, 3, 3, conditional),
        // A producer's batch of one record is a data frame.
        tag(9, 1, 0, 1, 0),
    ] {
        let frame = Frame {
            kind: FrameKind::Piece(bad),
            ..data(4, 19, 1)
        };
        assert!(frame.check().is_err(), "{bad:?} written");
        // Written by another build: the read refuses it.
        let good = Frame {
            kind: FrameKind::Piece(tag(9, 1, 0, 2, 0)),
            ..frame
        };
        let mut bytes = Vec::new();
        encode_frame(&mut bytes, &good);
        let mut raw = Vec::new();
        raw.extend_from_slice(&bad.producer_id.to_be_bytes());
        raw.extend_from_slice(&bad.sequence.to_be_bytes());
        raw.extend_from_slice(&bad.position.to_be_bytes());
        raw.extend_from_slice(&bad.len.to_be_bytes());
        raw.extend_from_slice(&bad.flags.to_be_bytes());
        bytes[36..64].copy_from_slice(&raw);
        reseal(&mut bytes);
        let err = super::decode_frame(&bytes).expect_err("read");
        assert!(
            matches!(err.kind, CorruptionKind::FrameShape { .. }),
            "{bad:?}: {err:?}"
        );
    }
    for good in [
        tag(9, 1, 1, 2, 0),
        tag(0, 0, 2, 3, conditional),
        tag(0, 0, 0, 1, conditional),
    ] {
        let frame = Frame {
            kind: FrameKind::Piece(good),
            ..data(4, 19, 1)
        };
        round_trip(&frame);
    }
}

#[test]
fn a_frame_after_the_marker_keeps_its_bit_and_takes_only_its_records() {
    let marker = Frame {
        kind: FrameKind::OffsetRule,
        body: FrameBody::Opaque(Bytes::from_static(b"rule")),
        ..blank(4, 4)
    };
    round_trip(&marker);
    let after = Frame {
        switched: true,
        ..blank(5, 5)
    };
    round_trip(&after);
    let mut bytes = Vec::new();
    encode_frame(&mut bytes, &after);
    assert_eq!(bytes[32..36], FRAME_SWITCHED.to_be_bytes());
    // Before the marker every frame takes at least one offset; after it an
    // empty frame takes none and a frame of records takes one per record.
    assert_eq!(offset_after(5, 0, false), Some(6));
    assert_eq!(offset_after(5, 0, true), Some(5));
    assert_eq!(offset_after(5, 3, true), Some(8));
    assert_eq!(offset_after(5, 3, false), Some(8));
}

#[test]
fn a_switched_segment_keeps_its_flag_and_an_unknown_one_is_refused() {
    let header = FrameSegmentHeader {
        switched: true,
        ..segment_header(5, 40)
    };
    let bytes = header.encode();
    assert_eq!(
        u16::from_be_bytes([bytes[6], bytes[7]]),
        FRAMES_FLAG | SEGMENT_SWITCHED_FLAG
    );
    assert_eq!(FrameSegmentHeader::decode(&bytes), Ok(header));
    let mut unknown = header;
    unknown.switched = false;
    let mut bytes = unknown.encode();
    bytes[6..8].copy_from_slice(&(FRAMES_FLAG | 1 << 3).to_be_bytes());
    let crc = crc32(&[&bytes[0..32]]);
    bytes[32..36].copy_from_slice(&crc.to_be_bytes());
    assert!(matches!(
        FrameSegmentHeader::decode(&bytes).expect_err("flag").kind,
        CorruptionKind::SegmentFlags { .. }
    ));
}
