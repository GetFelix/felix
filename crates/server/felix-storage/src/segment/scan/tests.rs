use bytes::Bytes;
use tempfile::tempdir;

use super::*;
use crate::segment::cursor::READ_CHUNK_BYTES;
use crate::segment::format::{
    OLDEST_READABLE_VERSION, RECORD_HEADER_LEN, TRIM_TAG_LEN, TRIM_VERSION, encode_record,
};
use crate::segment::test_support::{read_all, scan, write_segment};

#[test]
fn scan_of_a_healthy_segment_reports_every_record() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    write_segment(&path, 10, 5);

    let outcome = scan(&path).expect("scan");
    assert_eq!(outcome.record_count, 5);
    assert_eq!(outcome.next_offset, 15);
    assert_eq!(outcome.last_offset(), Some(14));
    assert!(outcome.torn_tail.is_none());
    assert_eq!(
        outcome.valid_bytes,
        std::fs::metadata(&path).expect("meta").len()
    );
}

#[test]
fn scan_of_an_empty_segment_is_valid() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    write_segment(&path, 3, 0);

    let outcome = scan(&path).expect("scan");
    assert_eq!(outcome.record_count, 0);
    assert_eq!(outcome.next_offset, 3);
    assert_eq!(outcome.last_offset(), None);
    assert_eq!(outcome.valid_bytes, SEGMENT_HEADER_LEN);
}

#[test]
fn truncation_at_every_byte_of_the_tail_record_is_repairable() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let full = write_segment(&path, 0, 3);

    let mut prefix = SegmentHeader::new(0, 1).encode().to_vec();
    encode_record(
        &mut prefix,
        0,
        100,
        b"payload-0",
        None,
        None,
        &Default::default(),
    );
    encode_record(
        &mut prefix,
        1,
        101,
        b"payload-1",
        None,
        None,
        &Default::default(),
    );
    let third_start = prefix.len() as u64;

    // Start one byte in: cutting exactly at the boundary leaves a healthy
    // two-record segment, not a torn one.
    for cut in (third_start as usize + 1)..full.len() {
        std::fs::write(&path, &full[..cut]).expect("write");
        let outcome = scan(&path).expect("scan should repair");
        assert_eq!(outcome.record_count, 2, "cut at {cut}");
        assert_eq!(outcome.next_offset, 2);
        assert_eq!(outcome.valid_bytes, third_start);
        let tail = outcome.torn_tail.expect("torn tail");
        assert_eq!(tail.position, third_start);
        assert_eq!(tail.discarded_bytes, cut as u64 - third_start);
    }
}

#[test]
fn a_corrupt_final_record_is_treated_as_a_torn_tail() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 3);
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("write");

    let outcome = scan(&path).expect("scan should repair");
    assert_eq!(outcome.record_count, 2);
    let tail = outcome.torn_tail.expect("torn tail");
    assert!(matches!(tail.cause, CorruptionKind::RecordChecksum { .. }));
}

#[test]
fn interior_payload_corruption_is_a_hard_error() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 4);
    let inside = SEGMENT_HEADER_LEN as usize + RECORD_HEADER_LEN as usize + 1;
    bytes[inside] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("write");

    let err = scan(&path).expect_err("interior corruption");
    let StorageError::Corruption(detail) = err else {
        panic!("expected corruption");
    };
    assert!(matches!(detail.kind, CorruptionKind::RecordChecksum { .. }));
    assert_eq!(detail.site.shard.as_deref(), Some("t/ns/s/0"));
    assert_eq!(detail.site.segment, Some(0));
    assert_eq!(detail.site.position, Some(SEGMENT_HEADER_LEN));
}

#[test]
fn an_offset_gap_in_committed_data_is_a_hard_error() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = SegmentHeader::new(0, 1).encode().to_vec();
    encode_record(&mut bytes, 0, 1, b"a", None, None, &Default::default());
    encode_record(&mut bytes, 5, 2, b"b", None, None, &Default::default());
    encode_record(&mut bytes, 6, 3, b"c", None, None, &Default::default());
    std::fs::write(&path, &bytes).expect("write");

    let err = scan(&path).expect_err("offset gap");
    let StorageError::Corruption(detail) = err else {
        panic!("expected corruption");
    };
    assert!(matches!(
        detail.kind,
        CorruptionKind::OffsetOutOfOrder {
            expected: 1,
            found: 5
        }
    ));
}

#[test]
fn a_corrupt_segment_header_is_never_repaired() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 2);
    bytes[8] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("write");

    assert!(matches!(
        scan(&path).expect_err("bad header"),
        StorageError::Corruption(_)
    ));
}

#[test]
fn a_truncated_segment_header_is_reported_with_context() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    std::fs::write(&path, b"FLS").expect("write");

    let err = scan(&path).expect_err("short header");
    let StorageError::Corruption(detail) = err else {
        panic!("expected corruption");
    };
    assert!(detail.is_truncation());
    assert_eq!(detail.site.segment, Some(0));
}

#[test]
fn a_garbage_header_at_the_tail_is_not_repaired_by_default() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 1);
    // Debris that happens to encode a huge length. Its header checksum does
    // not verify, so the length means nothing — and a record whose header
    // cannot be trusted might equally be a complete, acknowledged record
    // that rotted. Recovery refuses to decide.
    bytes.extend_from_slice(&u32::MAX.to_be_bytes());
    bytes.extend_from_slice(&[0u8; (RECORD_HEADER_LEN - 4) as usize]);
    std::fs::write(&path, &bytes).expect("write");

    // Explicitly the default policy, not the permissive test helper.
    let err = scan_segment(&path, 0, "t/ns/s/0", 4096, ScanStart::Full, false)
        .expect_err("ambiguous tail must not be truncated silently");
    let StorageError::Corruption(detail) = err else {
        panic!("expected corruption");
    };
    assert!(matches!(
        detail.kind,
        CorruptionKind::RecordHeaderChecksum { .. }
    ));
}

#[test]
fn an_operator_can_opt_in_to_repairing_an_ambiguous_tail() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 1);
    bytes.extend_from_slice(&u32::MAX.to_be_bytes());
    bytes.extend_from_slice(&[0u8; (RECORD_HEADER_LEN - 4) as usize]);
    std::fs::write(&path, &bytes).expect("write");

    let outcome =
        scan_segment(&path, 0, "t/ns/s/0", 4096, ScanStart::Full, true).expect("opt-in repair");
    assert_eq!(outcome.record_count, 1);
    assert!(matches!(
        outcome.torn_tail.expect("tail").cause,
        CorruptionKind::RecordHeaderChecksum { .. }
    ));
}

#[test]
fn a_payload_cut_short_by_a_crash_is_still_repaired_automatically() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let full = write_segment(&path, 0, 3);
    // Cut inside the last record's payload: the header is intact and
    // verifies, so its length is trustworthy and the shortfall is provably
    // an unfinished write. This is the ordinary crash case and must not
    // require operator intervention.
    std::fs::write(&path, &full[..full.len() - 3]).expect("write");

    let outcome = scan_segment(&path, 0, "t/ns/s/0", 4096, ScanStart::Full, false)
        .expect("a torn payload is provably incomplete");
    assert_eq!(outcome.record_count, 2);
    assert!(matches!(
        outcome.torn_tail.expect("tail").cause,
        CorruptionKind::Truncated { .. }
    ));
}

#[test]
fn scan_rebuilds_an_index_that_matches_the_records() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    write_segment(&path, 0, 20);

    let outcome = scan_segment(&path, 0, "t/ns/s/0", 64, ScanStart::Full, true).expect("scan");
    assert!(outcome.index.len() > 1);
    for entry in outcome.index.entries() {
        assert!(entry.position >= SEGMENT_HEADER_LEN);
        assert!(entry.position < outcome.valid_bytes);
    }
    // Every indexed position must actually start the record it claims.
    for entry in outcome.index.entries() {
        let found = read_all(&path, &outcome, entry.offset);
        assert_eq!(found[0].offset, entry.offset);
    }
}

#[test]
fn scan_reads_records_larger_than_the_read_ahead_window() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let big = vec![7u8; READ_CHUNK_BYTES * 2 + 11];
    let mut bytes = SegmentHeader::new(0, 1).encode().to_vec();
    encode_record(&mut bytes, 0, 1, &big, None, None, &Default::default());
    encode_record(&mut bytes, 1, 2, b"small", None, None, &Default::default());
    std::fs::write(&path, &bytes).expect("write");

    let outcome = scan(&path).expect("scan");
    assert_eq!(outcome.record_count, 2);
    let records = read_all(&path, &outcome, 0);
    assert_eq!(records[0].payload.len(), big.len());
    assert_eq!(records[1].payload, Bytes::from_static(b"small"));
}

#[test]
fn repairable_tail_rules() {
    // Provably incomplete: repaired regardless of policy.
    assert!(is_repairable_tail(
        &CorruptionKind::Truncated {
            needed: 10,
            available: 2
        },
        100,
        None,
        (102, RECORD_HEADER_LEN),
        false
    ));
    // A complete-but-unverifiable tail: repaired only when opted in,
    // because it is indistinguishable from rot on acknowledged data.
    assert!(is_repairable_tail(
        &CorruptionKind::RecordChecksum {
            expected: 1,
            found: 2
        },
        100,
        Some(50),
        (150, RECORD_HEADER_LEN),
        true
    ));
    assert!(!is_repairable_tail(
        &CorruptionKind::RecordChecksum {
            expected: 1,
            found: 2
        },
        100,
        Some(50),
        (150, RECORD_HEADER_LEN),
        false
    ));
    // Committed records follow it, so it is interior damage either way.
    assert!(!is_repairable_tail(
        &CorruptionKind::RecordChecksum {
            expected: 1,
            found: 2
        },
        100,
        Some(50),
        (300, RECORD_HEADER_LEN),
        true
    ));
    assert!(!is_repairable_tail(
        &CorruptionKind::SegmentMagic { found: 0 },
        0,
        None,
        (100, RECORD_HEADER_LEN),
        true
    ));
}

/// The default policy, as recovery calls it for the active segment.
fn scan_strict(path: &std::path::Path) -> Result<ScanOutcome> {
    scan_segment(path, 0, "t/ns/s/0", 4096, ScanStart::Full, false)
}

/// Power loss can keep a file's new size while the blocks it covers come back
/// as zeros. That is a torn tail, and it must not need `repair_checksum_tail`.
#[test]
fn a_zero_filled_tail_is_torn_under_the_default_policy() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 3);
    let valid = bytes.len() as u64;
    bytes.resize(bytes.len() + 8192, 0);
    std::fs::write(&path, &bytes).expect("write");

    let outcome = scan_strict(&path).expect("a zeroed tail is repairable");
    assert_eq!(outcome.record_count, 3);
    assert_eq!(outcome.valid_bytes, valid);
    assert_eq!(outcome.torn_tail.expect("tail").discarded_bytes, 8192);
}

/// The header block of the last record reached the disk and the block after
/// it did not: the zeros start at a sector boundary inside the record.
#[test]
fn a_record_zeroed_from_a_sector_boundary_is_torn() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 2);
    let valid = bytes.len();
    encode_record(
        &mut bytes,
        2,
        102,
        &[0xAB; 1500],
        None,
        None,
        &Default::default(),
    );
    let lost_from = valid.next_multiple_of(512) + 512;
    assert!(lost_from < bytes.len());
    bytes[lost_from..].fill(0);
    bytes.resize(bytes.len() + 1024, 0);
    std::fs::write(&path, &bytes).expect("write");

    let outcome = scan_strict(&path).expect("a zeroed sector is a torn write");
    assert_eq!(outcome.record_count, 2);
    assert_eq!(outcome.valid_bytes, valid as u64);
    assert!(matches!(
        outcome.torn_tail.expect("tail").cause,
        CorruptionKind::RecordChecksum { .. }
    ));
}

/// Zeros that end before the file does are interior damage: a later record
/// made it to disk, so an fsync may have acknowledged what the zeros replaced.
#[test]
fn zeros_followed_by_a_valid_record_are_a_hard_error() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 2);
    let damaged = bytes.len();
    encode_record(&mut bytes, 2, 102, b"lost", None, None, &Default::default());
    encode_record(&mut bytes, 3, 103, b"kept", None, None, &Default::default());
    let second = bytes.len();
    encode_record(&mut bytes, 4, 104, b"last", None, None, &Default::default());
    bytes[damaged..second].fill(0);
    std::fs::write(&path, &bytes).expect("write");

    let err = scan_strict(&path).expect_err("interior zeros must not be truncated");
    let StorageError::Corruption(detail) = err else {
        panic!("expected corruption");
    };
    assert_eq!(detail.site.position, Some(damaged as u64));
}

/// A final record whose last few bytes are zero, not from a sector boundary,
/// is a complete record that rotted: still refused by default.
#[test]
fn zeros_starting_mid_sector_in_the_last_record_are_not_a_torn_tail() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = write_segment(&path, 0, 3);
    let len = bytes.len();
    bytes[len - 3..].fill(0);
    std::fs::write(&path, &bytes).expect("write");

    scan_strict(&path).expect_err("rot on a complete record is not a torn write");
}

/// A v7 segment of `before` plain records, then a trim with floor 1, then
/// `after` plain records. Returns the bytes and where the trim starts.
fn write_trim_segment(path: &std::path::Path, version: u16, after: u64) -> (Vec<u8>, u64) {
    let mut bytes = SegmentHeader::at_version(0, 1, version).encode().to_vec();
    encode_record(
        &mut bytes,
        0,
        100,
        b"payload-0",
        None,
        None,
        &Default::default(),
    );
    encode_record(
        &mut bytes,
        1,
        101,
        b"payload-1",
        None,
        None,
        &Default::default(),
    );
    let trim_at = bytes.len() as u64;
    encode_record(
        &mut bytes,
        2,
        102,
        b"headers",
        None,
        None,
        &RecordMark::Trim { floor: 1 },
    );
    for i in 0..after {
        encode_record(
            &mut bytes,
            3 + i,
            103 + i,
            b"payload",
            None,
            None,
            &Default::default(),
        );
    }
    std::fs::write(path, &bytes).expect("write");
    (bytes, trim_at)
}

#[test]
fn a_trim_record_scans_like_any_other() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    write_trim_segment(&path, TRIM_VERSION, 1);
    let outcome = scan(&path).expect("scan");
    assert_eq!(outcome.record_count, 4);
    assert!(outcome.torn_tail.is_none());
    assert_eq!(
        outcome
            .marks
            .iter()
            .map(|(offset, mark, _)| (*offset, *mark))
            .collect::<Vec<_>>(),
        vec![(2, RecordMark::Trim { floor: 1 })]
    );
}

/// A trim record cut short anywhere, header included, is an unfinished
/// write and is repaired, under the strict policy too.
#[test]
fn a_torn_trim_record_is_repaired() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (full, trim_at) = write_trim_segment(&path, TRIM_VERSION, 0);
    for cut in (trim_at as usize + 1)..full.len() {
        std::fs::write(&path, &full[..cut]).expect("write");
        let outcome = scan_strict(&path).expect("repaired");
        assert_eq!(outcome.record_count, 2, "cut at {cut}");
        assert_eq!(outcome.valid_bytes, trim_at);
        let tail = outcome.torn_tail.expect("torn tail");
        assert_eq!(tail.position, trim_at);
        assert!(
            matches!(tail.cause, CorruptionKind::Truncated { .. }),
            "cut at {cut}: {:?}",
            tail.cause
        );
    }
}

/// A complete trim record whose floor or body rotted is committed data,
/// not a torn write: fatal when a record follows it, and fatal at the tail
/// unless the operator opted in to repairing a checksum tail.
#[test]
fn a_corrupt_trim_record_is_fatal() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    for damaged in [
        RECORD_HEADER_LEN + 7,                // the floor
        RECORD_HEADER_LEN + TRIM_TAG_LEN + 1, // the headers
    ] {
        let (mut bytes, trim_at) = write_trim_segment(&path, TRIM_VERSION, 1);
        bytes[(trim_at + damaged) as usize] ^= 0x01;
        std::fs::write(&path, &bytes).expect("write");
        let err = scan(&path).expect_err("interior");
        let StorageError::Corruption(corruption) = err else {
            panic!("expected corruption, got {err:?}");
        };
        assert!(matches!(
            corruption.kind,
            CorruptionKind::RecordChecksum { .. }
        ));

        let (mut bytes, trim_at) = write_trim_segment(&path, TRIM_VERSION, 0);
        bytes[(trim_at + damaged) as usize] ^= 0x01;
        std::fs::write(&path, &bytes).expect("write");
        assert!(scan_strict(&path).is_err(), "a whole trim at the tail");
    }
}

/// A segment older than v7 never held a trim. Its bits are the
/// `RecordFlags` an older build reported, and stay fatal even at the tail.
#[test]
fn a_trim_in_an_older_segment_is_fatal() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    for version in OLDEST_READABLE_VERSION..TRIM_VERSION {
        write_trim_segment(&path, version, 0);
        let err = scan(&path).expect_err("older segment");
        let StorageError::Corruption(corruption) = err else {
            panic!("expected corruption, got {err:?}");
        };
        assert!(
            matches!(corruption.kind, CorruptionKind::RecordFlags { .. }),
            "v{version}: {:?}",
            corruption.kind
        );
    }
}

/// The scan judges a v6 tail holding a trim's bits and an impossible
/// length as `RecordFlags`, fatal even with checksum-tail repair on, as a
/// v6 build did.
#[test]
fn an_oversized_trim_at_an_older_tail_is_not_repaired() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (mut bytes, trim_at) = write_trim_segment(&path, 6, 0);
    let at = trim_at as usize;
    let oversized = (crate::segment::format::MAX_PAYLOAD_BYTES + 1) | 0x3000_0000;
    bytes[at..at + 4].copy_from_slice(&oversized.to_be_bytes());
    let crc = crate::segment::format::crc32(&[&bytes[at..at + 20]]);
    bytes[at + 20..at + 24].copy_from_slice(&crc.to_be_bytes());
    std::fs::write(&path, &bytes).expect("write");
    let err = scan(&path).expect_err("fatal");
    let StorageError::Corruption(corruption) = err else {
        panic!("expected corruption, got {err:?}");
    };
    assert!(
        matches!(corruption.kind, CorruptionKind::RecordFlags { .. }),
        "{:?}",
        corruption.kind
    );
}

/// A v8 segment: two plain records, then one with a key and headers.
fn write_headers_segment(path: &std::path::Path) -> (Vec<u8>, u64) {
    let mut bytes = SegmentHeader::at_version(0, 1, 8).encode().to_vec();
    for offset in 0..2 {
        encode_record(
            &mut bytes,
            offset,
            100,
            b"plain",
            None,
            None,
            &Default::default(),
        );
    }
    let at = bytes.len() as u64;
    encode_record(
        &mut bytes,
        2,
        102,
        b"value",
        Some(b"key"),
        Some(b"al"),
        &Default::default(),
    );
    std::fs::write(path, &bytes).expect("write");
    (bytes, at)
}

/// A record with headers cut short anywhere, header included, is an
/// unfinished write and is repaired, under the strict policy too.
#[test]
fn a_torn_record_with_headers_is_repaired() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (full, at) = write_headers_segment(&path);
    assert_eq!(scan_strict(&path).expect("whole").record_count, 3);
    for cut in (at as usize + 1)..full.len() {
        std::fs::write(&path, &full[..cut]).expect("write");
        let outcome = scan_strict(&path).expect("repaired");
        assert_eq!(outcome.record_count, 2, "cut at {cut}");
        assert_eq!(outcome.valid_bytes, at);
        let tail = outcome.torn_tail.expect("torn tail");
        assert!(
            matches!(tail.cause, CorruptionKind::Truncated { .. }),
            "cut at {cut}: {:?}",
            tail.cause
        );
    }
}

/// A block that does not fit its body passed the checksum, so the record was
/// written that way: fatal even at the tail.
#[test]
fn headers_that_do_not_fit_their_body_are_fatal() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (mut bytes, at) = write_headers_segment(&path);
    let block = (at + RECORD_HEADER_LEN) as usize;
    bytes[block..block + 4].copy_from_slice(&64u32.to_be_bytes());
    let record = at as usize;
    let crc = crate::segment::format::crc32(&[
        &bytes[record..record + 24],
        &bytes[record + RECORD_HEADER_LEN as usize..],
    ]);
    bytes[record + 24..record + 28].copy_from_slice(&crc.to_be_bytes());
    std::fs::write(&path, &bytes).expect("write");
    for result in [scan_strict(&path), scan(&path)] {
        let err = result.expect_err("misfit");
        let StorageError::Corruption(corruption) = err else {
            panic!("expected corruption, got {err:?}");
        };
        assert!(matches!(
            corruption.kind,
            CorruptionKind::RecordHeaders { .. }
        ));
    }
}

mod generations;

/// Records of 1000-byte payloads past two read-ahead windows, and the byte
/// span of each.
fn segment_past_two_windows() -> (Vec<u8>, Vec<(u64, u64)>) {
    let mut bytes = SegmentHeader::new(0, 1).encode().to_vec();
    let mut spans = Vec::new();
    let mut offset = 0;
    while bytes.len() < READ_CHUNK_BYTES * 2 {
        let start = bytes.len() as u64;
        encode_record(
            &mut bytes,
            offset,
            1,
            &[5u8; 1000],
            None,
            None,
            &Default::default(),
        );
        spans.push((start, bytes.len() as u64));
        offset += 1;
    }
    (bytes, spans)
}

#[test]
fn a_tail_torn_at_a_read_ahead_edge_is_repaired_to_the_last_whole_record() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (bytes, spans) = segment_past_two_windows();
    let edge = (READ_CHUNK_BYTES + SEGMENT_HEADER_LEN as usize) as u64;
    // Cut at the second window's edge, and one byte into a record that
    // crosses it.
    for cut in [READ_CHUNK_BYTES as u64, edge, edge + 1] {
        let (whole, _) = spans
            .iter()
            .enumerate()
            .find(|(_, (start, end))| *start < cut && cut < *end)
            .map(|(i, span)| (i, *span))
            .expect("a record crosses the cut");
        std::fs::write(&path, &bytes[..cut as usize]).expect("write");
        let outcome = scan(&path).expect("scan should repair");
        assert_eq!(outcome.record_count, whole as u64, "cut at {cut}");
        assert_eq!(outcome.valid_bytes, spans[whole].0, "cut at {cut}");
        assert!(outcome.torn_tail.is_some(), "cut at {cut}");
    }
}

#[test]
fn a_small_segment_scanned_after_a_large_one_sees_only_its_own_bytes() {
    let dir = tempdir().expect("dir");
    let big = dir.path().join("big.log");
    let small = dir.path().join("small.log");
    let (bytes, spans) = segment_past_two_windows();
    std::fs::write(&big, &bytes).expect("write");
    // Fills this thread's spare window with the big segment's bytes.
    assert_eq!(scan(&big).expect("scan").record_count, spans.len() as u64);

    // The small one is torn inside its second record. Stale bytes from the
    // big scan past its end must not complete that record.
    std::fs::write(&small, &bytes[..spans[1].1 as usize - 1]).expect("write");
    let outcome = scan(&small).expect("scan should repair");
    assert_eq!(outcome.record_count, 1);
    assert_eq!(outcome.valid_bytes, spans[1].0);
    assert!(outcome.torn_tail.is_some());
}
