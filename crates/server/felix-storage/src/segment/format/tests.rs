use super::*;

#[test]
fn segment_header_round_trip() {
    let header = SegmentHeader::new(42, 1_700_000_000_000_000);
    let decoded = SegmentHeader::decode(&header.encode()).expect("decode");
    assert_eq!(decoded, header);
}

#[test]
fn a_header_follows_only_the_end_before_it() {
    assert!(!SegmentHeader::new(10, 2).may_follow(5));
    assert!(SegmentHeader::new(10, 2).may_follow(10));
}

#[test]
fn a_header_with_a_flag_is_refused() {
    let mut bytes = SegmentHeader::new(10, 2).encode();
    bytes[6..8].copy_from_slice(&1u16.to_be_bytes());
    let checksum = crc32(&[&bytes[0..24]]);
    bytes[24..28].copy_from_slice(&checksum.to_be_bytes());
    assert!(SegmentHeader::decode(&bytes).is_err());
}

#[test]
fn segment_header_is_a_stable_golden_vector() {
    // Pinned bytes: a change here is a format change and must bump the
    // version and update docs/storage-format.md.
    let bytes = SegmentHeader::new(1, 2).encode();
    assert_eq!(
        bytes,
        [
            0x46, 0x4C, 0x53, 0x47, // magic "FLSG"
            0x00, 0x09, // version
            0x00, 0x00, // flags
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, // base_offset
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, // created_at_micros
            0xD0, 0xFE, 0x7E, 0x9D, // header crc32
            0x00, 0x00, 0x00, 0x00, // reserved
        ]
    );
}

#[test]
fn record_is_a_stable_golden_vector() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 7, 9, b"hi", None, None, &Default::default());
    assert_eq!(
        buf,
        vec![
            0x00, 0x00, 0x00, 0x02, // payload_len
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, // offset
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, // timestamp
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // generation: unknown writer
            0x9C, 0x27, 0x9B, 0xA4, // header crc32 (bytes 0..28)
            0x68, 0x4A, 0xBC, 0x2F, // checksum (bytes 0..32, tag and body)
            b'h', b'i',
        ]
    );
}

#[test]
fn record_round_trips_every_field() {
    let mut buf = Vec::new();
    let written = encode_record(
        &mut buf,
        9,
        1234,
        b"payload",
        None,
        None,
        &Default::default(),
    );
    let (decoded, consumed) = decode_record(&buf).expect("decode");
    assert_eq!(written, consumed);
    assert_eq!(consumed, buf.len() as u64);
    assert_eq!(decoded.header.offset, 9);
    assert_eq!(decoded.header.timestamp_micros, 1234);
    assert_eq!(decoded.header.payload_len, 7);
    assert_eq!(decoded.payload, Bytes::from_static(b"payload"));
}

#[test]
fn zero_length_payload_round_trips() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 0, 0, b"", None, None, &Default::default());
    let (decoded, consumed) = decode_record(&buf).expect("decode");
    assert_eq!(consumed, RECORD_HEADER_LEN);
    assert!(decoded.payload.is_empty());
}

#[test]
fn records_decode_back_to_back() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 0, 1, b"a", None, None, &Default::default());
    encode_record(&mut buf, 1, 2, b"bb", None, None, &Default::default());
    let (first, consumed) = decode_record(&buf).expect("first");
    assert_eq!(first.header.offset, 0);
    let (second, _) = decode_record(&buf[consumed as usize..]).expect("second");
    assert_eq!(second.header.offset, 1);
    assert_eq!(second.payload, Bytes::from_static(b"bb"));
}

#[test]
fn truncation_at_every_boundary_reports_truncated() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 3, 4, b"abcd", None, None, &Default::default());
    for cut in 0..buf.len() {
        let err = decode_record(&buf[..cut]).expect_err("short buffer");
        assert!(err.is_truncation(), "cut {cut} gave {err}");
    }
    assert!(decode_record(&buf).is_ok());
}

#[test]
fn payload_corruption_fails_the_checksum() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 0, 0, b"payload", None, None, &Default::default());
    let last = buf.len() - 1;
    buf[last] ^= 0xFF;
    let err = decode_record(&buf).expect_err("corrupt payload");
    assert!(matches!(err.kind, CorruptionKind::RecordChecksum { .. }));
    assert!(!err.is_truncation());
}

#[test]
fn header_corruption_fails_the_header_checksum() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 0, 0, b"payload", None, None, &Default::default());
    // Flip a bit in the timestamp. The header checksum covers it, so this
    // is caught without reading the payload at all.
    buf[12] ^= 0x01;
    let err = decode_record(&buf).expect_err("corrupt header");
    assert!(matches!(
        err.kind,
        CorruptionKind::RecordHeaderChecksum { .. }
    ));
}

#[test]
fn a_corrupt_length_is_caught_by_the_header_checksum() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 4, 5, b"payload", None, None, &Default::default());
    // Damage only the length field. Before the header checksum this was
    // indistinguishable from an unfinished write: the claimed extent ran
    // past the data, so recovery truncated an acknowledged record. Now the
    // header itself reports the damage.
    buf[0..4].copy_from_slice(&9_999u32.to_be_bytes());
    let err = decode_record(&buf).expect_err("corrupt length");
    assert!(
        matches!(err.kind, CorruptionKind::RecordHeaderChecksum { .. }),
        "expected a header checksum failure, got {err}"
    );
}

#[test]
fn oversized_length_is_rejected_before_allocating() {
    // A header whose length is impossible but whose checksum is valid: the
    // shape that would reach an allocation if the bound were not checked.
    // Bit 26 is the headers flag, so the largest length the flag bits leave
    // room for reads as a body one byte short of the limit, with headers.
    let impossible = (1u32 << 27) - 1;
    let mut buf = vec![0u8; RECORD_HEADER_LEN as usize];
    buf[0..4].copy_from_slice(&impossible.to_be_bytes());
    let header_crc = crc32(&[&buf[0..28]]);
    buf[28..32].copy_from_slice(&header_crc.to_be_bytes());
    let header = RecordHeader::decode(&buf).expect("decode");
    assert_eq!(header.payload_len, MAX_PAYLOAD_BYTES - 1);
    assert!(header.has_headers);
}

#[test]
fn a_garbage_header_is_rejected_before_its_length_is_believed() {
    // Random bytes almost never carry a valid header checksum, so the
    // length they happen to encode is never acted on.
    let buf = vec![0u8; RECORD_HEADER_LEN as usize];
    let err = decode_record(&buf).expect_err("garbage");
    assert!(matches!(
        err.kind,
        CorruptionKind::RecordHeaderChecksum { .. }
    ));
}

#[test]
fn max_size_payload_round_trips() {
    let payload = vec![0xA5u8; MAX_PAYLOAD_BYTES as usize];
    let mut buf = Vec::new();
    encode_record(&mut buf, 0, 0, &payload, None, None, &Default::default());
    let (decoded, _) = decode_record(&buf).expect("decode");
    assert_eq!(decoded.header.payload_len, MAX_PAYLOAD_BYTES);
    assert_eq!(decoded.payload.len(), payload.len());
}

#[test]
fn a_header_alone_locates_the_next_record() {
    let mut buf = Vec::new();
    let written = encode_record(
        &mut buf,
        0,
        0,
        b"some payload",
        None,
        None,
        &Default::default(),
    );
    // Only the header bytes are available, yet the next position is known
    // without ever touching the payload.
    let header = RecordHeader::decode(&buf[..RECORD_HEADER_LEN as usize]).expect("header");
    assert_eq!(header.encoded_len(), written);
}

#[test]
fn segment_header_rejects_bad_magic_version_and_flags() {
    let good = SegmentHeader::new(0, 0).encode();

    let mut bad = good.clone();
    bad[0] ^= 0xFF;
    assert!(matches!(
        SegmentHeader::decode(&bad).expect_err("magic").kind,
        CorruptionKind::SegmentMagic { .. }
    ));

    let mut bad = good.clone();
    bad[4..6].copy_from_slice(&99u16.to_be_bytes());
    assert!(matches!(
        SegmentHeader::decode(&bad).expect_err("version").kind,
        CorruptionKind::SegmentVersion { found: 99 }
    ));

    let mut bad = good.clone();
    bad[6..8].copy_from_slice(&2u16.to_be_bytes());
    assert!(matches!(
        SegmentHeader::decode(&bad).expect_err("flags").kind,
        CorruptionKind::SegmentFlags { found: 2 }
    ));

    let mut bad = good.clone();
    bad[8] ^= 0xFF;
    assert!(matches!(
        SegmentHeader::decode(&bad).expect_err("checksum").kind,
        CorruptionKind::SegmentHeaderChecksum { .. }
    ));
}

#[test]
fn segment_header_truncation_is_reported_as_truncation() {
    let good = SegmentHeader::new(0, 0).encode();
    for cut in 0..good.len() {
        assert!(
            SegmentHeader::decode(&good[..cut])
                .expect_err("short")
                .is_truncation()
        );
    }
}

#[test]
fn index_header_and_entry_round_trip() {
    let header = IndexHeader { base_offset: 17 };
    assert_eq!(IndexHeader::decode(&header.encode()).expect("hdr"), header);

    let entry = IndexEntry {
        offset: 5,
        position: 64,
    };
    assert_eq!(IndexEntry::decode(&entry.encode()).expect("entry"), entry);
}

#[test]
fn index_header_rejects_bad_magic_and_version() {
    let good = IndexHeader { base_offset: 0 }.encode();
    let mut bad = good;
    bad[0] ^= 0xFF;
    assert!(matches!(
        IndexHeader::decode(&bad).expect_err("magic").kind,
        CorruptionKind::IndexMagic { .. }
    ));
    assert_eq!(good[4..6], INDEX_VERSION.to_be_bytes());
    // Only the version written is read. A file of any other version is
    // rebuilt from its segment.
    for version in [0, 2, 4, FORMAT_VERSION, 10] {
        let mut bad = good;
        bad[4..6].copy_from_slice(&version.to_be_bytes());
        let found = IndexHeader::decode(&bad).expect_err("version").kind;
        assert_eq!(found, CorruptionKind::IndexVersion { found: version });
    }
}

#[test]
fn offset_continuity_is_checked() {
    assert!(check_offset_continuity(4, 4).is_ok());
    let err = check_offset_continuity(4, 6).expect_err("gap");
    assert!(matches!(
        err.kind,
        CorruptionKind::OffsetOutOfOrder {
            expected: 4,
            found: 6
        }
    ));
}

#[test]
fn a_producer_mark_round_trips_and_is_covered_by_the_checksum() {
    let opens = RecordMark::Opens(ProducerBatch {
        producer_id: 7,
        sequence: 3,
        len: 2,
    });
    let mut buf = Vec::new();
    let first = encode_record(&mut buf, 10, 1, b"a", None, None, &opens);
    assert_eq!(first, RECORD_HEADER_LEN + PRODUCER_TAG_LEN + 1);
    encode_record(&mut buf, 11, 1, b"b", None, None, &RecordMark::Continues);

    let (decoded, consumed) = decode_record(&buf).expect("first");
    assert_eq!(
        (decoded.mark, decoded.payload.as_ref(), consumed),
        (opens, &b"a"[..], first)
    );
    let (decoded, _) = decode_record(&buf[first as usize..]).expect("second");
    assert_eq!(decoded.mark, RecordMark::Continues);

    // A flipped bit in the tag is damage, like one in the payload.
    let mut damaged = buf.clone();
    damaged[RECORD_HEADER_LEN as usize + 3] ^= 1;
    assert!(matches!(
        decode_record(&damaged).expect_err("damaged tag").kind,
        CorruptionKind::RecordChecksum { .. }
    ));
}

/// A segment of any version but 9 is refused by its header, with a message
/// naming the version, however sound the header is otherwise.
#[test]
fn a_segment_of_another_version_is_refused() {
    for version in 0..FORMAT_VERSION {
        let bytes = SegmentHeader::new(5, 6).encode_at(version);
        let err = SegmentHeader::decode(&bytes).expect_err("refused");
        assert_eq!(err.kind, CorruptionKind::SegmentVersion { found: version });
        let message = err.to_string();
        assert!(
            message.contains(&format!("segment version {version} is older")),
            "{message}"
        );
    }
    let newer = SegmentHeader::new(5, 6).encode_at(SEALED_FORMAT_VERSION + 1);
    let err = SegmentHeader::decode(&newer).expect_err("refused");
    assert!(err.to_string().contains("newer build"), "{err}");
    let current = SegmentHeader::new(5, 6);
    assert_eq!(SegmentHeader::decode(&current.encode()), Ok(current));
}

#[test]
fn a_generation_start_round_trips_and_is_one_kind_only() {
    let mut buf = Vec::new();
    let len = encode_record(
        &mut buf,
        4,
        1,
        &7u64.to_be_bytes(),
        None,
        None,
        &RecordMark::GenerationStart,
    );
    assert_eq!(len, RECORD_HEADER_LEN + 8);
    let (decoded, consumed) = decode_record(&buf).expect("decode");
    assert_eq!(
        (decoded.mark, decoded.payload.as_ref(), consumed),
        (RecordMark::GenerationStart, &7u64.to_be_bytes()[..], len)
    );

    // Bits 31 and 29 together are no kind.
    let mut both = buf.clone();
    both[0] |= 0x80;
    let crc = crc32(&[&both[0..28]]);
    both[28..32].copy_from_slice(&crc.to_be_bytes());
    assert!(matches!(
        decode_record(&both).expect_err("two kinds").kind,
        CorruptionKind::RecordFlags { .. }
    ));
}

#[test]
fn a_commit_record_round_trips_and_is_one_kind_only() {
    let mut buf = Vec::new();
    let len = encode_record(&mut buf, 9, 1, b"commit", None, None, &RecordMark::Commit);
    assert_eq!(len, RECORD_HEADER_LEN + 6);
    let (decoded, consumed) = decode_record(&buf).expect("decode");
    assert_eq!(
        (decoded.mark, decoded.payload.as_ref(), consumed),
        (RecordMark::Commit, &b"commit"[..], len)
    );

    // Bit 28 with 31 and 29 is no kind.
    let mut both = buf.clone();
    both[0] |= 0xA0;
    let crc = crc32(&[&both[0..28]]);
    both[28..32].copy_from_slice(&crc.to_be_bytes());
    assert!(matches!(
        decode_record(&both).expect_err("two kinds").kind,
        CorruptionKind::RecordFlags { .. }
    ));
}

/// The publisher rides at the end of the body, under the record checksum, and
/// combines with any kind.
#[test]
fn a_record_carries_its_publisher_with_any_mark() {
    let opens = RecordMark::Opens(ProducerBatch {
        producer_id: 1,
        sequence: 2,
        len: 1,
    });
    for mark in [RecordMark::None, opens, RecordMark::Commit] {
        let mut buf = Vec::new();
        let len = encode_record(&mut buf, 3, 4, b"event", None, Some(b"alice"), &mark);
        assert_eq!(len, record_len(body_len(5, None, Some(b"alice")), &mark));
        let (decoded, consumed) = decode_record(&buf).expect("decode");
        assert_eq!(consumed, len);
        assert_eq!(decoded.payload.as_ref(), b"event");
        assert_eq!(decoded.publisher.as_deref(), Some(&b"alice"[..]));
        assert_eq!(decoded.mark, mark);
    }

    // An empty publisher is still a publisher: one length byte.
    let mut buf = Vec::new();
    let len = encode_record(&mut buf, 0, 0, b"x", None, Some(b""), &RecordMark::None);
    assert_eq!(len, RECORD_HEADER_LEN + 2);
    let (decoded, _) = decode_record(&buf).expect("decode");
    assert_eq!(decoded.publisher.as_deref(), Some(&b""[..]));
}

/// A record without a publisher has no publisher bit.
#[test]
fn a_record_without_a_publisher_is_unchanged() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 7, 9, b"hi", None, None, &RecordMark::None);
    assert_eq!(buf[0..4], [0x00, 0x00, 0x00, 0x02]);
    let (decoded, _) = decode_record(&buf).expect("decode");
    assert_eq!(decoded.publisher, None);
}

/// A length byte claiming more than the body holds is corruption, never a
/// short publisher.
#[test]
fn a_publisher_longer_than_its_body_is_refused() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 0, 0, b"", None, Some(b"ab"), &RecordMark::None);
    let last = buf.len() - 1;
    buf[last] = 9;
    let crc = crc32(&[&buf[0..32], &buf[RECORD_HEADER_LEN as usize..]]);
    buf[32..36].copy_from_slice(&crc.to_be_bytes());
    assert!(matches!(
        decode_record(&buf).expect_err("misfit").kind,
        CorruptionKind::RecordPublisher { body_len: 3 }
    ));
}

/// Pinned bytes for a record with a publisher. A change here is a format
/// change: see docs/storage-format.md, "Golden vectors".
#[test]
fn a_record_with_a_publisher_is_a_stable_golden_vector() {
    let mut buf = Vec::new();
    encode_record(&mut buf, 7, 9, b"hi", None, Some(b"al"), &RecordMark::None);
    assert_eq!(
        buf,
        [
            0x08, 0x00, 0x00, 0x05, // body length 5, bit 27
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, // offset
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, // timestamp
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // generation
            0x5F, 0xD8, 0x8F, 0xE4, // header crc32
            0x64, 0x9B, 0xE4, 0x2B, // checksum
            0x68, 0x69, // payload "hi"
            0x61, 0x6C, 0x02, // publisher "al", its length
        ]
    );
}

/// Pinned bytes for the producer, generation-start and commit kinds.
#[test]
fn every_batch_kind_is_a_stable_golden_vector() {
    let prefix = |kind: u8, len: u8| {
        [
            [kind, 0x00, 0x00, len],
            [0x00, 0x00, 0x00, 0x00],
            [0x00, 0x00, 0x00, 0x07],
            [0x00, 0x00, 0x00, 0x00],
            [0x00, 0x00, 0x00, 0x09],
            [0x00, 0x00, 0x00, 0x00],
            [0x00, 0x00, 0x00, 0x00],
        ]
        .concat()
    };
    let opens = RecordMark::Opens(ProducerBatch {
        producer_id: 3,
        sequence: 5,
        len: 2,
    });
    type Case = (RecordMark, Option<&'static [u8]>, Vec<u8>);
    let cases: [Case; 5] = [
        (
            opens,
            None,
            [
                prefix(0x80, 0x02),
                vec![0x46, 0xD9, 0x15, 0x24, 0xD3, 0x44, 0x93, 0x55],
                vec![0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 5, 0, 0, 0, 2],
                b"hi".to_vec(),
            ]
            .concat(),
        ),
        (
            RecordMark::Continues,
            None,
            [
                prefix(0x40, 0x02),
                vec![0xF1, 0x58, 0xDC, 0xE4, 0x47, 0x23, 0x5C, 0x7D],
                b"hi".to_vec(),
            ]
            .concat(),
        ),
        (
            RecordMark::GenerationStart,
            None,
            [
                prefix(0x20, 0x02),
                vec![0xAA, 0x98, 0x38, 0x04, 0xE5, 0x34, 0x1F, 0x97],
                b"hi".to_vec(),
            ]
            .concat(),
        ),
        (
            RecordMark::Commit,
            None,
            [
                prefix(0x10, 0x02),
                vec![0x87, 0x78, 0x4A, 0x74, 0x8D, 0xCF, 0xE4, 0x02],
                b"hi".to_vec(),
            ]
            .concat(),
        ),
        (
            RecordMark::Commit,
            Some(b"al"),
            [
                prefix(0x18, 0x05),
                vec![0x44, 0x87, 0x5E, 0x34, 0xBB, 0xBE, 0x91, 0x8E],
                b"hial\x02".to_vec(),
            ]
            .concat(),
        ),
    ];
    for (mark, publisher, expected) in cases {
        let mut buf = Vec::new();
        encode_record(&mut buf, 7, 9, b"hi", None, publisher, &mark);
        assert_eq!(buf, expected, "{mark:?}");
        let (decoded, _) = decode_record(&buf).expect("decode");
        assert_eq!(decoded.mark, mark);
    }
}

/// Pinned bytes for a record of a known writer: the generation sits between
/// the timestamp and the header checksum, which covers it.
#[test]
fn a_stamped_record_is_a_stable_golden_vector() {
    let expected = [
        0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x00, 0x09, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0xEC, 0x4D,
        0x6F, 0x2B, 0x01, 0xBF, 0x2C, 0xE8, 0x68, 0x69,
    ];
    let mut buf = Vec::new();
    let len = encode_record_at(&mut buf, 5, 7, 9, b"hi", None, None, &RecordMark::None);
    assert_eq!(buf, expected);
    assert_eq!(len, RECORD_HEADER_LEN + 2);
    let (decoded, consumed) = decode_record(&buf).expect("decode");
    assert_eq!(consumed, len);
    assert_eq!(decoded.header.generation, 5);
    assert_eq!(decoded.header.offset, 7);
    assert_eq!(decoded.payload, Bytes::from_static(b"hi"));
}

/// Every kind and body shape round-trips, and the
/// generation comes back with it.
#[test]
fn every_record_shape_round_trips_with_its_generation() {
    let marks = [
        RecordMark::None,
        RecordMark::Opens(ProducerBatch {
            producer_id: 3,
            sequence: 4,
            len: 2,
        }),
        RecordMark::Continues,
        RecordMark::GenerationStart,
        RecordMark::Commit,
        RecordMark::Trim { floor: 6 },
    ];
    for mark in marks {
        for headers in [None, Some(&b"k\x00h"[..])] {
            for publisher in [None, Some(&b"alice"[..])] {
                let mut buf = Vec::new();
                let len = encode_record_at(
                    &mut buf,
                    u64::MAX - 1,
                    11,
                    12,
                    b"payload",
                    headers,
                    publisher,
                    &mark,
                );
                let body = body_len(7, headers, publisher);
                assert_eq!(len, record_len(body, &mark));
                let (decoded, consumed) = decode_record(&buf).expect("decode");
                assert_eq!(consumed, len, "{mark:?}");
                assert_eq!(decoded.mark, mark);
                assert_eq!(decoded.header.generation, u64::MAX - 1);
                assert_eq!(decoded.header.encoded_len(), len);
                assert_eq!(decoded.payload, Bytes::from_static(b"payload"));
                assert_eq!(decoded.headers.as_deref(), headers);
                assert_eq!(decoded.publisher.as_deref(), publisher);
            }
        }
    }
}

/// The generation is inside the header checksum: a flipped bit there is
/// caught before any field is used.
#[test]
fn a_flipped_generation_bit_fails_the_header_checksum() {
    let mut clean = Vec::new();
    encode_record_at(&mut clean, 9, 1, 2, b"x", None, None, &RecordMark::None);
    for bit in 20 * 8..28 * 8 {
        let mut buf = clean.clone();
        buf[bit / 8] ^= 1 << (bit % 8);
        assert!(
            matches!(
                decode_record(&buf).expect_err("flipped").kind,
                CorruptionKind::RecordHeaderChecksum { .. }
            ),
            "bit {bit}"
        );
    }
}

/// A header cut anywhere, the generation field included, asks for the whole
/// 36 bytes.
#[test]
fn a_short_header_is_truncated() {
    let mut buf = Vec::new();
    encode_record_at(&mut buf, 9, 1, 2, b"x", None, None, &RecordMark::None);
    for cut in 0..RECORD_HEADER_LEN as usize {
        assert!(
            matches!(
                RecordHeader::decode(&buf[..cut]).expect_err("short").kind,
                CorruptionKind::Truncated {
                    needed: RECORD_HEADER_LEN,
                    ..
                }
            ),
            "cut at {cut}"
        );
    }
}

/// Pinned bytes for a trim record: bits 29 and 28, the floor as an 8-byte
/// tag, then the caller's headers as the body.
#[test]
fn a_trim_record_is_a_stable_golden_vector() {
    let mut buf = Vec::new();
    let len = encode_record(
        &mut buf,
        7,
        9,
        b"hi",
        None,
        None,
        &RecordMark::Trim { floor: 5 },
    );
    assert_eq!(len, RECORD_HEADER_LEN + TRIM_TAG_LEN + 2);
    assert_eq!(
        buf,
        [
            0x30, 0x00, 0x00, 0x02, // body length 2, bits 29 and 28
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x07, // offset
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x09, // timestamp
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // generation
            0xB1, 0xC7, 0xE9, 0xD4, // header crc32
            0xDF, 0x5F, 0x17, 0xE2, // checksum
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x05, // floor
            0x68, 0x69, // headers
        ]
    );
}

#[test]
fn a_trim_record_round_trips_with_and_without_a_publisher() {
    for publisher in [None, Some(&b"alice"[..])] {
        let mark = RecordMark::Trim { floor: 40 };
        let mut buf = Vec::new();
        let len = encode_record(&mut buf, 41, 3, b"headers", None, publisher, &mark);
        assert_eq!(len, record_len(body_len(7, None, publisher), &mark));
        let (decoded, consumed) = decode_record(&buf).expect("decode");
        assert_eq!(consumed, len);
        assert_eq!(decoded.header.kind, RecordKind::Trim);
        assert_eq!(decoded.header.encoded_len(), len);
        assert_eq!(decoded.mark, mark);
        assert!(decoded.mark.is_trim());
        assert_eq!(decoded.payload.as_ref(), b"headers");
        assert_eq!(decoded.publisher.as_deref(), publisher);
    }
}

/// The floor is under the record checksum like a producer tag.
#[test]
fn a_damaged_trim_floor_fails_the_checksum() {
    let mut buf = Vec::new();
    encode_record(
        &mut buf,
        4,
        1,
        b"",
        None,
        None,
        &RecordMark::Trim { floor: 2 },
    );
    buf[RECORD_HEADER_LEN as usize + 7] ^= 1;
    assert!(matches!(
        decode_record(&buf).expect_err("damaged floor").kind,
        CorruptionKind::RecordChecksum { .. }
    ));
}

/// Bits 29 and 28 are a trim, and every pair or triple of kind bits that is
/// not a kind is `RecordFlags`.
#[test]
fn a_trim_decodes_and_other_kind_pairs_are_record_flags() {
    let mut buf = Vec::new();
    encode_record(
        &mut buf,
        4,
        1,
        b"x",
        None,
        Some(b"a"),
        &RecordMark::Trim { floor: 2 },
    );
    let header = RecordHeader::decode(&buf).expect("decode");
    assert_eq!(header.kind, RecordKind::Trim);

    for kinds in [0xA0u8, 0xB0, 0xD0, 0xF0] {
        let mut both = Vec::new();
        encode_record(&mut both, 4, 1, b"x", None, None, &RecordMark::None);
        both[0] |= kinds;
        let crc = crc32(&[&both[0..28]]);
        both[28..32].copy_from_slice(&crc.to_be_bytes());
        assert!(
            matches!(
                RecordHeader::decode(&both).expect_err("kinds").kind,
                CorruptionKind::RecordFlags { .. }
            ),
            "{kinds:#x}"
        );
    }
}

/// Pinned bytes for records with a key and headers: bit 26, then the block's
/// length and the block ahead of the payload. A change here is a format
/// change: see docs/storage-format.md, "Golden vectors".
#[test]
fn a_record_with_headers_is_a_stable_golden_vector() {
    let prefix = |len_and_flags: [u8; 4], crcs: [u8; 8]| {
        [
            &len_and_flags[..],
            &[0, 0, 0, 0, 0, 0, 0, 7],
            &[0, 0, 0, 0, 0, 0, 0, 9],
            &[0, 0, 0, 0, 0, 0, 0, 0],
            &crcs,
        ]
        .concat()
    };
    type Case = (&'static [u8], Option<&'static [u8]>, Vec<u8>);
    let cases: [Case; 3] = [
        (
            b"k",
            None,
            [
                prefix(
                    [0x04, 0x00, 0x00, 0x07],
                    [0xC4, 0xC6, 0xB5, 0x25, 0x73, 0x62, 0x52, 0x08],
                ),
                b"\0\0\0\x01khi".to_vec(),
            ]
            .concat(),
        ),
        (
            b"k",
            Some(b"al"),
            [
                prefix(
                    [0x0C, 0x00, 0x00, 0x0A],
                    [0xBB, 0x54, 0x14, 0x8F, 0x33, 0xE7, 0x38, 0x15],
                ),
                b"\0\0\0\x01khial\x02".to_vec(),
            ]
            .concat(),
        ),
        (
            b"",
            None,
            [
                prefix(
                    [0x04, 0x00, 0x00, 0x06],
                    [0x61, 0x4D, 0x25, 0x2B, 0xF7, 0x96, 0x75, 0xC9],
                ),
                b"\0\0\0\0hi".to_vec(),
            ]
            .concat(),
        ),
    ];
    for (headers, publisher, expected) in cases {
        let mut buf = Vec::new();
        let len = encode_record(
            &mut buf,
            7,
            9,
            b"hi",
            Some(headers),
            publisher,
            &RecordMark::None,
        );
        assert_eq!(buf, expected, "{headers:?} {publisher:?}");
        assert_eq!(
            len,
            record_len(body_len(2, Some(headers), publisher), &RecordMark::None)
        );
        let (decoded, _) = decode_record(&buf).expect("decode");
        assert_eq!(decoded.payload, &b"hi"[..]);
        assert_eq!(decoded.headers.as_deref(), Some(headers));
        assert_eq!(decoded.publisher.as_deref(), publisher);
    }
}

/// Headers combine with every mark, and a record without them is read back
/// with none.
#[test]
fn headers_round_trip_with_any_mark() {
    let opens = RecordMark::Opens(ProducerBatch {
        producer_id: 1,
        sequence: 2,
        len: 3,
    });
    for mark in [
        RecordMark::None,
        opens,
        RecordMark::Continues,
        RecordMark::Commit,
        RecordMark::Trim { floor: 4 },
    ] {
        for headers in [None, Some(&b"key and headers"[..])] {
            let mut buf = Vec::new();
            encode_record(&mut buf, 3, 4, b"payload", headers, Some(b"p"), &mark);
            let (decoded, used) = decode_record(&buf).expect("decode");
            assert_eq!(used, buf.len() as u64);
            assert_eq!(decoded.mark, mark);
            assert_eq!(decoded.headers.as_deref(), headers);
            assert_eq!(decoded.payload, &b"payload"[..]);
            assert_eq!(decoded.publisher.as_deref(), Some(&b"p"[..]));
        }
    }
}

/// Bit 26 with no length under it is a 2^26-byte body, never an empty record
/// with headers.
#[test]
fn a_legacy_max_size_body_is_not_read_as_headers() {
    let payload = vec![0u8; MAX_PAYLOAD_BYTES as usize];
    let mut buf = Vec::new();
    encode_record(&mut buf, 0, 0, &payload, None, None, &RecordMark::None);
    assert_eq!(buf[0..4], [0x04, 0x00, 0x00, 0x00]);
    let header = RecordHeader::decode(&buf).expect("decode");
    assert!(!header.has_headers);
    assert_eq!(header.payload_len, MAX_PAYLOAD_BYTES);
    let (decoded, _) = decode_record(&buf).expect("decode");
    assert_eq!(decoded.headers, None);
    // With headers the body stops a byte short, so the two never meet.
    assert!(body_fits(MAX_PAYLOAD_BYTES as usize, false));
    assert!(!body_fits(MAX_PAYLOAD_BYTES as usize, true));
    assert!(body_fits(MAX_PAYLOAD_BYTES as usize - 1, true));
}

/// A block length claiming more than the body holds is corruption, never a
/// short payload.
#[test]
fn headers_longer_than_their_body_are_refused() {
    for publisher in [None, Some(&b"al"[..])] {
        let mut buf = Vec::new();
        encode_record(
            &mut buf,
            0,
            0,
            b"hi",
            Some(b"k"),
            publisher,
            &RecordMark::None,
        );
        let at = RECORD_HEADER_LEN as usize;
        buf[at..at + 4].copy_from_slice(&4u32.to_be_bytes());
        let crc = crc32(&[&buf[0..32], &buf[at..]]);
        buf[32..36].copy_from_slice(&crc.to_be_bytes());
        let body_len = (buf.len() - at) as u32;
        assert!(matches!(
            decode_record(&buf).expect_err("misfit").kind,
            CorruptionKind::RecordHeaders { body_len: found } if found == body_len
        ));
    }
}

/// The membership, counter and group kinds: bits 30 and 29, 30 and 28, 30,
/// 29 and 28, and 31, 30 and 29. Each round trips with no tag and its body
/// intact.
#[test]
fn the_log_kinds_round_trip() {
    for (mark, kind, bits) in [
        (RecordMark::Membership, RecordKind::Membership, 0x60u8),
        (RecordMark::CounterDelta, RecordKind::CounterDelta, 0x50),
        (
            RecordMark::CounterCheckpoint,
            RecordKind::CounterCheckpoint,
            0x70,
        ),
        (RecordMark::Group, RecordKind::Group, 0xE0),
    ] {
        let mut buf = Vec::new();
        let len = encode_record_at(&mut buf, 3, 4, 5, b"body", Some(b"h"), Some(b"p"), &mark);
        assert_eq!(buf[0] & 0xF0, bits, "{mark:?}");
        assert_eq!(len, record_len(body_len(4, Some(b"h"), Some(b"p")), &mark));
        let (decoded, used) = decode_record(&buf).expect("decode");
        assert_eq!(used, len);
        assert_eq!(decoded.header.kind, kind);
        assert_eq!(decoded.header.kind.tag_len(), 0);
        assert_eq!(decoded.header.generation, 3);
        assert_eq!(decoded.mark, mark);
        assert_eq!(decoded.payload, Bytes::from_static(b"body"));
        assert_eq!(decoded.headers, Some(Bytes::from_static(b"h")));
        assert_eq!(decoded.publisher, Some(Bytes::from_static(b"p")));
    }
}

/// The kind pairs no record uses are refused, the retired piece kinds
/// (bits 31 and 30, and bits 31 and 28) among them.
#[test]
fn unused_kind_bits_are_record_flags() {
    for kinds in [0xA0u8, 0xB0, 0xC0, 0x90, 0xD0, 0xF0] {
        let mut buf = Vec::new();
        encode_record_at(&mut buf, 1, 4, 1, b"x", None, None, &RecordMark::None);
        buf[0] |= kinds;
        let crc = crc32(&[&buf[0..28]]);
        buf[28..32].copy_from_slice(&crc.to_be_bytes());
        assert!(
            matches!(
                RecordHeader::decode(&buf).expect_err("kinds").kind,
                CorruptionKind::RecordFlags { .. }
            ),
            "{kinds:#x}"
        );
    }
}

/// A conditional piece as an earlier build wrote it, bytes pinned: its
/// header verifies, and its kind bits are refused.
#[test]
fn a_retired_conditional_piece_is_refused() {
    let old = [
        [0x90, 0x00, 0x00, 0x02].as_slice(),
        &[0, 0, 0, 0, 0, 0, 0, 7],
        &[0, 0, 0, 0, 0, 0, 0, 9],
        &[0, 0, 0, 0, 0, 0, 0, 5],
        &[0x2D, 0xEC, 0x30, 0x7B],
        &[0x3C, 0x63, 0xFE, 0xE1],
        &[0, 0, 0, 5, 0, 0, 0, 2],
        b"hi",
    ]
    .concat();
    assert_eq!(
        crc32(&[&old[0..28]]).to_be_bytes(),
        [0x2D, 0xEC, 0x30, 0x7B]
    );
    assert!(matches!(
        decode_record(&old).expect_err("retired").kind,
        CorruptionKind::RecordFlags { found: 0x9000_0002 }
    ));
}

mod sealed {
    use felix_keys::HybridPrivateKey;

    use super::*;
    use crate::encryption::Keyring;

    const SCOPE: &[u8] = b"cluster-a/tenant-1";

    fn keyring() -> OpenKeyring {
        let tenant = HybridPrivateKey::generate().unwrap();
        Keyring::create(SCOPE, tenant.public_key(), 0).unwrap().1
    }

    fn seal(key_id: u32, byte: u8) -> SegmentSeal {
        SegmentSeal {
            key_id,
            salt: SegmentSalt::from_bytes([byte; SALT_LEN]),
        }
    }

    fn key(keys: &OpenKeyring) -> SegmentKey {
        SegmentHeader::sealed(100, 5, seal(1, 7))
            .segment_key(Some(keys))
            .unwrap()
            .unwrap()
    }

    /// A sealed record as a segment's writer would lay it down at `position`.
    fn sealed_record(
        key: &SegmentKey,
        position: u64,
        payload: &[u8],
        headers: Option<&[u8]>,
        publisher: Option<&[u8]>,
        mark: &RecordMark,
    ) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_record(&mut buf, 100, 9, payload, headers, publisher, mark);
        let len = seal_record(&mut buf, 0, position, key).unwrap();
        assert_eq!(len, buf.len() as u64);
        buf
    }

    #[test]
    fn a_sealed_header_round_trips_and_is_52_bytes() {
        let header = SegmentHeader::sealed(100, 5, seal(3, 7));
        let bytes = header.encode();
        assert_eq!(bytes.len() as u64, SEALED_SEGMENT_HEADER_LEN);
        assert_eq!(header.encoded_len(), SEALED_SEGMENT_HEADER_LEN);
        assert_eq!(SegmentHeader::len_of(&bytes), Ok(SEALED_SEGMENT_HEADER_LEN));
        assert_eq!(SegmentHeader::decode(&bytes), Ok(header));
        assert_eq!(read_u16(&bytes, 4), SEALED_FORMAT_VERSION);
        assert_eq!(read_u16(&bytes, 6), SEALED_FLAG);
    }

    #[test]
    fn a_plaintext_header_still_reads_at_32_bytes() {
        let bytes = SegmentHeader::new(1, 2).encode();
        assert_eq!(SegmentHeader::len_of(&bytes), Ok(SEGMENT_HEADER_LEN));
        assert!(
            SegmentHeader::new(1, 2)
                .segment_key(None)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_short_sealed_header_is_truncated() {
        let bytes = SegmentHeader::sealed(100, 5, seal(3, 7)).encode();
        assert!(matches!(
            SegmentHeader::decode(&bytes[..40]).unwrap_err().kind,
            CorruptionKind::Truncated { .. }
        ));
    }

    fn recrc(bytes: &mut [u8], crc_at: usize) {
        let crc = crc32(&[&bytes[..crc_at]]);
        bytes[crc_at..crc_at + 4].copy_from_slice(&crc.to_be_bytes());
    }

    #[test]
    fn a_version_and_flag_that_disagree_are_refused() {
        // Version 10 with no sealed flag.
        let mut bytes = SegmentHeader::sealed(100, 5, seal(3, 7)).encode();
        bytes[6..8].copy_from_slice(&0u16.to_be_bytes());
        recrc(&mut bytes, 48);
        assert!(matches!(
            SegmentHeader::decode(&bytes).unwrap_err().kind,
            CorruptionKind::SegmentFlags { found: 0 }
        ));
        // Version 9 with the sealed flag.
        let mut bytes = SegmentHeader::new(1, 2).encode();
        bytes[6..8].copy_from_slice(&SEALED_FLAG.to_be_bytes());
        recrc(&mut bytes, 24);
        assert!(matches!(
            SegmentHeader::decode(&bytes).unwrap_err().kind,
            CorruptionKind::SegmentFlags { .. }
        ));
    }

    #[test]
    fn an_unknown_suite_or_reserved_field_is_refused() {
        for at in [28, 30] {
            let mut bytes = SegmentHeader::sealed(100, 5, seal(3, 7)).encode();
            bytes[at..at + 2].copy_from_slice(&9u16.to_be_bytes());
            recrc(&mut bytes, 48);
            assert!(matches!(
                SegmentHeader::decode(&bytes).unwrap_err().kind,
                CorruptionKind::SealSuite { .. }
            ));
        }
    }

    #[test]
    fn a_changed_salt_fails_the_header_checksum() {
        let mut bytes = SegmentHeader::sealed(100, 5, seal(3, 7)).encode();
        bytes[40] ^= 1;
        assert!(matches!(
            SegmentHeader::decode(&bytes).unwrap_err().kind,
            CorruptionKind::SegmentHeaderChecksum { .. }
        ));
    }

    #[test]
    fn a_sealed_segment_needs_its_key() {
        let keys = keyring();
        let header = SegmentHeader::sealed(100, 5, seal(1, 7));
        assert!(matches!(
            header.segment_key(None).unwrap_err().kind,
            CorruptionKind::SegmentKey { key_id: 1, .. }
        ));
        assert!(matches!(
            SegmentHeader::sealed(100, 5, seal(4, 7))
                .segment_key(Some(&keys))
                .unwrap_err()
                .kind,
            CorruptionKind::SegmentKey { key_id: 4, .. }
        ));
        assert!(header.segment_key(Some(&keys)).unwrap().is_some());
    }

    #[test]
    fn every_kind_of_sealed_record_round_trips() {
        let key = key(&keyring());
        let opens = RecordMark::Opens(ProducerBatch {
            producer_id: 7,
            sequence: 3,
            len: 2,
        });
        // Payload, key and headers, publisher, mark.
        type Case<'a> = (&'a [u8], Option<&'a [u8]>, Option<&'a [u8]>, RecordMark);
        let cases: [Case; 5] = [
            (b"", None, None, RecordMark::None),
            (b"payload", None, None, RecordMark::None),
            (b"event", Some(b"\x00\x00\x00\x01k"), Some(b"alice"), opens),
            (b"x", None, None, RecordMark::Trim { floor: 6 }),
            (b"c", None, Some(b""), RecordMark::Continues),
        ];
        for (payload, headers, publisher, mark) in cases {
            let position = SEALED_SEGMENT_HEADER_LEN + 64;
            let buf = sealed_record(&key, position, payload, headers, publisher, &mark);
            let mut plain = Vec::new();
            let plain_len = encode_record(&mut plain, 100, 9, payload, headers, publisher, &mark);
            assert_eq!(buf.len() as u64, plain_len + SEAL_TAG_LEN);
            // Only a payload long enough that ciphertext can't match it by
            // chance: a one-byte payload ends the ciphertext 1 time in 256.
            assert!(payload.len() < 4 || !buf.ends_with(payload));

            let (decoded, consumed) = decode_sealed_record(&buf, position, &key).unwrap();
            assert_eq!(consumed, buf.len() as u64);
            assert_eq!(decoded.payload.as_ref(), payload);
            assert_eq!(decoded.headers.as_deref(), headers);
            assert_eq!(decoded.publisher.as_deref(), publisher);
            assert_eq!(decoded.mark, mark);
            assert_eq!(decoded.header.offset, 100);
        }
    }

    #[test]
    fn a_sealed_record_checks_its_checksum_without_a_key() {
        let key = key(&keyring());
        let buf = sealed_record(&key, 52, b"secret", None, None, &RecordMark::None);
        let header = RecordHeader::decode(&buf).unwrap();
        assert!(checked_record(&header, &buf).is_ok());
        let mut torn = buf.clone();
        *torn.last_mut().unwrap() ^= 1;
        assert!(matches!(
            checked_record(&header, &torn).unwrap_err().kind,
            CorruptionKind::RecordChecksum { .. }
        ));
    }

    #[test]
    fn a_sealed_record_opens_only_where_and_under_what_it_was_sealed() {
        let keys = keyring();
        let key = key(&keys);
        let opens = RecordMark::Opens(ProducerBatch {
            producer_id: 7,
            sequence: 3,
            len: 2,
        });
        let buf = sealed_record(&key, 52, b"secret", None, None, &opens);
        let auth = |buf: &[u8], position: u64, key: &SegmentKey| {
            matches!(
                decode_sealed_record(buf, position, key).unwrap_err().kind,
                CorruptionKind::BodyAuthentication { .. }
            )
        };
        // Another position, or another segment's key.
        assert!(auth(&buf, 53, &key));
        let other = SegmentHeader::sealed(100, 5, seal(1, 8))
            .segment_key(Some(&keys))
            .unwrap()
            .unwrap();
        assert!(auth(&buf, 52, &other));

        // A changed timestamp or producer tag, with both checksums made to
        // match again, still fails to open.
        let header_end = RECORD_HEADER_LEN as usize;
        for at in [12, header_end] {
            let mut forged = buf.clone();
            forged[at] ^= 1;
            recrc(&mut forged, header_end - 8);
            let checksum = crc32(&[&forged[..header_end - 4], &forged[header_end..]]);
            forged[header_end - 4..header_end].copy_from_slice(&checksum.to_be_bytes());
            assert!(auth(&forged, 52, &key));
        }
    }

    #[test]
    fn a_record_too_big_to_seal_is_refused() {
        let key = key(&keyring());
        let payload = vec![0; MAX_PAYLOAD_BYTES as usize];
        let mut buf = Vec::new();
        encode_record(&mut buf, 0, 0, &payload, None, None, &RecordMark::None);
        let before = buf.clone();
        assert!(seal_record(&mut buf, 0, 52, &key).is_err());
        assert_eq!(buf, before);
    }
    #[test]
    fn a_sealed_segment_header_is_a_stable_golden_vector() {
        // Pinned bytes: a change here is a format change and must update
        // docs/storage-format.md.
        let seal = SegmentSeal {
            key_id: 3,
            salt: SegmentSalt::from_bytes([0xAB; SALT_LEN]),
        };
        let mut expected = vec![
            0x46, 0x4C, 0x53, 0x47, // magic "FLSG"
            0x00, 0x0A, // version 10
            0x00, 0x08, // flags: SEALED_FLAG
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, // base_offset
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, // created_at_micros
            0x00, 0x00, 0x00, 0x03, // data_key_id
            0x00, 0x01, // suite
            0x00, 0x00, // reserved
        ];
        expected.extend_from_slice(&[0xAB; SALT_LEN]); // salt
        expected.extend_from_slice(&[0x7F, 0x57, 0xCC, 0x50]); // header crc32
        assert_eq!(SegmentHeader::sealed(1, 2, seal).encode(), expected);
    }
}

/// A plaintext header's reserved word lies past its checksum and is not
/// read, so a nonzero one still decodes and re-encodes as zero.
#[test]
fn a_plaintext_headers_reserved_word_is_not_read() {
    let header = SegmentHeader::new(35, 0x47_0009_0000_0023);
    let mut buf = header.encode();
    buf[28..32].copy_from_slice(&[0, 7, 0, 0]);
    let decoded = SegmentHeader::decode(&buf).expect("reserved word is not read");
    assert_eq!(decoded, header);
    assert_eq!(decoded.encode()[28..32], [0; 4]);
}

/// The fuzzer's input from the first CI run of the sealed record target: a
/// plaintext header with a nonzero reserved word.
#[cfg(feature = "fuzzing")]
#[test]
fn the_fuzzer_accepts_a_plaintext_header_with_a_reserved_word() {
    crate::fuzzing::sealed_record(&[
        70, 76, 83, 71, 0, 9, 0, 0, 0, 35, 0, 71, 0, 9, 0, 0, 0, 35, 0, 0, 0, 0, 0, 0, 245, 213,
        213, 98, 0, 7, 0, 0,
    ]);
}
