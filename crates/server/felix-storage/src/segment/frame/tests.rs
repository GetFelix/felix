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
        seal: None,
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
    let two = Frame {
        kind: FrameKind::Commit,
        ..data(4, 19, 2)
    };
    assert!(two.check().is_err(), "a commit frame holds one record");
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

/// A piece frame (code 9) as a build before batch entries wrote it: one
/// record at `base_offset`, the record's place in its batch in a 28-byte tag.
pub(crate) fn retired_piece(index: u64, base_offset: Offset) -> Vec<u8> {
    let mut one = Vec::new();
    encode_frame(&mut one, &data(index, base_offset, 1));
    let body = &one[FRAME_HEADER_LEN as usize..];
    let mut tag = Vec::new();
    tag.extend_from_slice(&77u64.to_be_bytes());
    tag.extend_from_slice(&5u64.to_be_bytes());
    tag.extend_from_slice(&1u32.to_be_bytes());
    tag.extend_from_slice(&2u32.to_be_bytes());
    tag.extend_from_slice(&0u32.to_be_bytes());
    let total = FRAME_HEADER_LEN as usize + tag.len() + body.len();
    let mut bytes = Vec::with_capacity(total);
    bytes.extend_from_slice(&((9u32 << KIND_SHIFT) | (total as u32 - 4)).to_be_bytes());
    bytes.extend_from_slice(&one[4..36]);
    bytes.extend_from_slice(&tag);
    bytes.extend_from_slice(&[0; 8]);
    bytes.extend_from_slice(body);
    reseal(&mut bytes);
    bytes
}

/// A verified piece header is refused by name, whole or with its body cut
/// short. One that does not verify is ordinary damage.
#[test]
fn a_retired_piece_frame_is_refused_by_name() {
    let bytes = retired_piece(6, 40);
    let retired = |err: Corruption| matches!(err.kind, CorruptionKind::RetiredPiece { index: 6 });
    assert!(retired(decode_frame(&bytes).expect_err("whole")));
    let header_len = header_len_of(read_u32(&bytes, 0)).expect("code 9 is known") as usize;
    assert_eq!(header_len, 72);
    assert!(retired(
        decode_frame_header(&bytes[..header_len]).expect_err("header")
    ));
    assert!(retired(
        decode_frame(&bytes[..header_len + 1]).expect_err("cut body")
    ));
    let text = decode_frame(&bytes).expect_err("whole").to_string();
    assert!(text.contains("entry 6 is a batch piece"), "{text}");
    assert!(text.contains("start again on empty directories"), "{text}");

    let mut rotted = bytes.clone();
    rotted[10] ^= 1;
    assert!(matches!(
        decode_frame(&rotted).expect_err("rotted").kind,
        CorruptionKind::FrameHeaderChecksum { .. }
    ));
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
        seal: None,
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
    bytes[6..8].copy_from_slice(&(FRAMES_FLAG | 1 << 4).to_be_bytes());
    let crc = crc32(&[&bytes[0..32]]);
    bytes[32..36].copy_from_slice(&crc.to_be_bytes());
    assert!(matches!(
        FrameSegmentHeader::decode(&bytes).expect_err("flag").kind,
        CorruptionKind::SegmentFlags { .. }
    ));
}

mod sealed {
    use felix_keys::HybridPrivateKey;

    use super::*;
    use crate::encryption::{Keyring, OpenKeyring};

    const SCOPE: &[u8] = b"cluster-a/tenant-1";

    fn keyring() -> OpenKeyring {
        let tenant = HybridPrivateKey::generate().unwrap();
        Keyring::create(SCOPE, tenant.public_key(), 0).unwrap().1
    }

    fn seal_of(keys: &OpenKeyring, byte: u8) -> SegmentSeal {
        SegmentSeal {
            key_id: keys.newest().0,
            salt: SegmentSalt::from_bytes([byte; SALT_LEN]),
        }
    }

    fn key_for(keys: &OpenKeyring, seal: SegmentSeal, first: u64) -> SegmentKey {
        SegmentKey::derive(keys, seal.key_id, first, &seal.salt).unwrap()
    }

    fn sealed_header(keys: &OpenKeyring) -> FrameSegmentHeader {
        FrameSegmentHeader {
            seal: Some(seal_of(keys, 9)),
            ..segment_header(5, 40)
        }
    }

    /// Encode `frame` at byte `position` of a segment and seal it, both in
    /// one pass and by sealing the plain frame, which must agree.
    fn sealed_frame(frame: &Frame, position: u64, key: &SegmentKey) -> Vec<u8> {
        let mut bytes = Vec::new();
        encode_frame(&mut bytes, frame);
        let len = seal_frame(&mut bytes, 0, position, key).expect("seal");
        assert_eq!(len, bytes.len() as u64);
        assert_eq!(len, frame.encoded_len() + SEAL_TAG_LEN);
        let mut once = vec![0xa5; 3];
        let once_len = encode_sealed_frame(&mut once, frame, position, key).expect("seal");
        assert_eq!(once_len, len);
        assert_eq!(&once[3..], bytes.as_slice());
        bytes
    }

    fn rewrite_crc(bytes: &mut [u8], at: usize) {
        let crc = crc32(&[&bytes[0..at]]);
        bytes[at..at + 4].copy_from_slice(&crc.to_be_bytes());
    }

    #[test]
    fn a_sealed_header_round_trips_and_takes_sixty_bytes() {
        let keys = keyring();
        let header = sealed_header(&keys);
        let bytes = header.encode();
        assert_eq!(bytes.len() as u64, SEALED_FRAME_SEGMENT_HEADER_LEN);
        assert_eq!(header.encoded_len(), SEALED_FRAME_SEGMENT_HEADER_LEN);
        assert_eq!(
            u16::from_be_bytes([bytes[4], bytes[5]]),
            SEALED_FORMAT_VERSION
        );
        assert_eq!(
            u16::from_be_bytes([bytes[6], bytes[7]]),
            FRAMES_FLAG | SEALED_FLAG
        );
        assert_eq!(FrameSegmentHeader::len_of(&bytes), Ok(60));
        assert_eq!(FrameSegmentHeader::decode(&bytes), Ok(header));
        let switched = FrameSegmentHeader {
            switched: true,
            ..header
        };
        assert_eq!(FrameSegmentHeader::decode(&switched.encode()), Ok(switched));
    }

    #[test]
    fn a_plaintext_header_is_still_version_nine_byte_for_byte() {
        let header = segment_header(5, 40);
        let bytes = header.encode();
        assert_eq!(bytes.len() as u64, FRAME_SEGMENT_HEADER_LEN);
        assert_eq!(u16::from_be_bytes([bytes[4], bytes[5]]), FORMAT_VERSION);
        assert_eq!(FrameSegmentHeader::len_of(&bytes), Ok(36));
        let mut expected = Vec::new();
        expected.extend_from_slice(&SEGMENT_MAGIC.to_be_bytes());
        expected.extend_from_slice(&FORMAT_VERSION.to_be_bytes());
        expected.extend_from_slice(&FRAMES_FLAG.to_be_bytes());
        expected.extend_from_slice(&40u64.to_be_bytes());
        expected.extend_from_slice(&7u64.to_be_bytes());
        expected.extend_from_slice(&5u64.to_be_bytes());
        let crc = crc32(&[&expected]);
        expected.extend_from_slice(&crc.to_be_bytes());
        assert_eq!(bytes, expected);
    }

    #[test]
    fn a_sealed_header_that_does_not_fit_its_version_is_refused() {
        let keys = keyring();
        let good = sealed_header(&keys).encode();
        let refused = |edit: &dyn Fn(&mut Vec<u8>)| {
            let mut bytes = good.clone();
            edit(&mut bytes);
            FrameSegmentHeader::decode(&bytes)
                .expect_err("refused")
                .kind
        };

        // The sealed flag on a version 9 header.
        let mut plain = segment_header(5, 40).encode();
        plain[6..8].copy_from_slice(&(FRAMES_FLAG | SEALED_FLAG).to_be_bytes());
        rewrite_crc(&mut plain, 32);
        assert!(matches!(
            FrameSegmentHeader::decode(&plain).expect_err("flag").kind,
            CorruptionKind::SegmentFlags { .. }
        ));
        // Version 10 without the sealed flag.
        assert!(matches!(
            refused(&|b| {
                b[6..8].copy_from_slice(&FRAMES_FLAG.to_be_bytes());
                rewrite_crc(b, 56);
            }),
            CorruptionKind::SegmentFlags { .. }
        ));
        // A suite this build does not know, or reserved bytes set.
        assert!(matches!(
            refused(&|b| {
                b[36..38].copy_from_slice(&2u16.to_be_bytes());
                rewrite_crc(b, 56);
            }),
            CorruptionKind::SealSuite { found: 2, .. }
        ));
        assert!(matches!(
            refused(&|b| {
                b[39] = 1;
                rewrite_crc(b, 56);
            }),
            CorruptionKind::SealSuite { reserved: 1, .. }
        ));
        // Any changed byte without a new checksum.
        for at in 0..56 {
            let mut bytes = good.clone();
            bytes[at] ^= 0x10;
            assert!(FrameSegmentHeader::decode(&bytes).is_err(), "flip at {at}");
        }
        // Every prefix.
        for len in 0..good.len() {
            assert!(
                FrameSegmentHeader::decode(&good[..len]).is_err(),
                "len {len}"
            );
        }
    }

    #[test]
    fn every_kind_of_frame_opens_where_it_was_sealed() {
        let keys = keyring();
        let seal = seal_of(&keys, 3);
        let key = key_for(&keys, seal, 5);
        let opaque = |kind| Frame {
            switched: false,
            kind,
            index: Index::new(9),
            generation: 4,
            base_offset: 30,
            body: FrameBody::Opaque(Bytes::from_static(b"engine bytes")),
        };
        let frames = [
            data(1, 10, 5),
            Frame {
                kind: FrameKind::Data {
                    producer: Some(ProducerTag {
                        producer_id: 77,
                        first_sequence: 1 << 40,
                    }),
                },
                ..data(2, 15, 3)
            },
            Frame {
                kind: FrameKind::Commit,
                ..data(3, 18, 1)
            },
            Frame {
                body: FrameBody::Packed {
                    records: vec![record(1), record(2), record(3)],
                    bytes: pack_records(&[record(1), record(2), record(3)]),
                },
                ..data(4, 1, 0)
            },
            blank(5, 21),
            opaque(FrameKind::Membership),
            opaque(FrameKind::Trim { floor: 12 }),
            Frame {
                switched: true,
                ..data(6, 40, 2)
            },
        ];
        let mut position = SEALED_FRAME_SEGMENT_HEADER_LEN;
        for frame in &frames {
            let bytes = sealed_frame(frame, position, &key);
            // The header stays readable without the key.
            let header = decode_frame_header(&bytes).expect("header");
            assert_eq!(header.index, frame.index);
            assert_eq!(header.base_offset, frame.base_offset);
            assert_eq!(header.total_len, bytes.len() as u64);
            // And a plaintext read of the body does not decode.
            let expected = decode_frame(&{
                let mut plain = Vec::new();
                encode_frame(&mut plain, frame);
                plain
            })
            .expect("plain")
            .0;
            let (opened, used) = decode_sealed_frame(&bytes, position, &key).expect("open");
            assert_eq!(opened, expected);
            assert_eq!(used, bytes.len() as u64);
            position += used;
        }
    }

    #[test]
    fn records_are_not_left_in_the_clear() {
        let keys = keyring();
        let key = key_for(&keys, seal_of(&keys, 3), 5);
        let bytes = sealed_frame(&data(1, 10, 3), 60, &key);
        let needle = b"payload-10";
        assert!(!bytes.windows(needle.len()).any(|w| w == needle));
    }

    #[test]
    fn a_moved_or_changed_frame_does_not_open() {
        let keys = keyring();
        let seal = seal_of(&keys, 3);
        let key = key_for(&keys, seal, 5);
        let frame = data(1, 10, 3);
        let good = sealed_frame(&frame, 60, &key);
        let body_auth = |result: DecodeResult<(Frame, u64)>| {
            matches!(
                result.expect_err("refused").kind,
                CorruptionKind::BodyAuthentication { .. }
            )
        };

        assert!(body_auth(decode_sealed_frame(&good, 61, &key)));
        // Another salt, or the same salt for another segment.
        assert!(body_auth(decode_sealed_frame(
            &good,
            60,
            &key_for(&keys, seal_of(&keys, 4), 5)
        )));
        assert!(body_auth(decode_sealed_frame(
            &good,
            60,
            &key_for(&keys, seal, 6)
        )));
        // The index, generation or base offset changed, with both checksums
        // taken again.
        for at in [11, 19, 27] {
            let mut bytes = good.clone();
            bytes[at] ^= 1;
            reseal(&mut bytes);
            assert!(
                body_auth(decode_sealed_frame(&bytes, 60, &key)),
                "byte {at}"
            );
        }
        // Any changed bit, with or without the checksums taken again, and
        // any prefix.
        for at in 0..good.len() {
            for bit in [0, 7] {
                let mut bytes = good.clone();
                bytes[at] ^= 1 << bit;
                assert!(decode_sealed_frame(&bytes, 60, &key).is_err(), "{at}:{bit}");
                // Taking the checksums again puts a changed checksum back.
                let checksums = FRAME_HEADER_LEN as usize - 8..FRAME_HEADER_LEN as usize;
                if !checksums.contains(&at)
                    && header_len_of(read_u32(&bytes, 0)).is_ok_and(|len| len == FRAME_HEADER_LEN)
                {
                    reseal(&mut bytes);
                    assert!(
                        decode_sealed_frame(&bytes, 60, &key).is_err(),
                        "{at}:{bit} resealed"
                    );
                }
            }
        }
        for len in 0..good.len() {
            assert!(
                decode_sealed_frame(&good[..len], 60, &key).is_err(),
                "len {len}"
            );
        }
        // A changed body byte with the checksums taken again.
        let mut bytes = good.clone();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        reseal(&mut bytes);
        assert!(body_auth(decode_sealed_frame(&bytes, 60, &key)));
        // Without a new checksum the frame fails its checksum first, as any
        // damaged frame does.
        let mut bytes = good.clone();
        bytes[last] ^= 1;
        assert!(matches!(
            decode_sealed_frame(&bytes, 60, &key).expect_err("sum").kind,
            CorruptionKind::FrameChecksum { .. }
        ));
    }

    #[test]
    fn a_frame_too_large_to_seal_is_refused_before_anything_changes() {
        let keys = keyring();
        let key = key_for(&keys, seal_of(&keys, 3), 5);
        let body = vec![0u8; MAX_FRAME_BYTES as usize - 40 - 8];
        let frame = Frame {
            switched: false,
            kind: FrameKind::Membership,
            index: Index::new(9),
            generation: 4,
            base_offset: 30,
            body: FrameBody::Opaque(Bytes::from(body)),
        };
        let mut bytes = Vec::new();
        encode_frame(&mut bytes, &frame);
        let before = bytes.clone();
        assert!(seal_frame(&mut bytes, 0, 60, &key).is_err());
        assert_eq!(bytes, before);
    }
}
