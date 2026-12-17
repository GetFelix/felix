use crate::log::Index;
use crate::segment::frame::FRAME_SEGMENT_HEADER_LEN;
use tempfile::tempdir;

use super::*;
use crate::segment::frame::tests::{
    blank, data, reseal, retired_piece, scan, segment_header, write_segment,
};
use crate::segment::frame::{Frame, FrameKind, encode_frame};

/// Three frames: a batch, a blank, and a batch of five records whose bytes
/// the torn-tail tests cut.
fn three(first_index: u64) -> Vec<Frame> {
    vec![
        data(first_index, 100, 3),
        blank(first_index + 1, 103),
        data(first_index + 2, 103, 5),
    ]
}

#[test]
fn a_segment_of_whole_batches_scans_clean() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (bytes, _) = write_segment(&path, segment_header(7, 100), &three(7));

    let scan = scan(&path, false).expect("scan");
    assert_eq!(scan.frame_count, 3);
    assert_eq!(scan.next_index, Index::new(10));
    assert_eq!(scan.next_offset, 108);
    assert_eq!(scan.valid_bytes, bytes.len() as u64);
    assert_eq!(scan.last_generation, Some(2));
    assert!(scan.torn_tail.is_none());
}

#[test]
fn an_empty_segment_starts_at_its_header() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    write_segment(&path, segment_header(7, 100), &[]);

    let scan = scan(&path, false).expect("scan");
    assert_eq!((scan.next_index, scan.next_offset), (Index::new(7), 100));
    assert_eq!(scan.valid_bytes, FRAME_SEGMENT_HEADER_LEN);
}

#[test]
fn a_cut_anywhere_in_the_last_batch_drops_all_of_it() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (bytes, spans) = write_segment(&path, segment_header(7, 100), &three(7));
    let (start, end) = spans[2];
    // Every byte boundary: inside the header, between records, inside the
    // last record.
    for cut in start + 1..end {
        std::fs::write(&path, &bytes[..cut as usize]).expect("cut");
        for checksum_tail in [false, true] {
            let scan = scan(&path, checksum_tail).expect("a torn tail is repaired");
            let tail = scan.torn_tail.as_ref().expect("torn");
            assert!(matches!(tail.cause, CorruptionKind::Truncated { .. }));
            assert_eq!(tail.position, start, "cut at {cut}");
            assert_eq!(tail.discarded_bytes, cut - start);
            assert_eq!(scan.valid_bytes, start);
            assert_eq!(scan.frame_count, 2);
            assert_eq!((scan.next_index, scan.next_offset), (Index::new(9), 103));
        }
    }
}

#[test]
fn damage_inside_a_batch_with_a_frame_after_it_is_fatal() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let frames = vec![data(1, 0, 4), data(2, 4, 4)];
    let (bytes, spans) = write_segment(&path, segment_header(1, 0), &frames);
    let (start, end) = spans[0];
    for at in start..end {
        let mut bad = bytes.clone();
        bad[at as usize] ^= 0x40;
        std::fs::write(&path, &bad).expect("write");
        for checksum_tail in [false, true] {
            let err = scan(&path, checksum_tail).expect_err("interior damage");
            let StorageError::Corruption(err) = err else {
                panic!("byte {at}: {err}");
            };
            assert_eq!(err.site.position, Some(start), "byte {at}");
        }
    }
}

#[test]
fn damage_to_the_last_batch_is_repaired_only_when_allowed() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (bytes, spans) = write_segment(&path, segment_header(7, 100), &three(7));
    let (start, end) = spans[2];
    // In its records, so the header verifies and the frame is all there.
    let at = (end - 3) as usize;
    let mut bad = bytes.clone();
    bad[at] ^= 1;
    std::fs::write(&path, &bad).expect("write");

    assert!(scan(&path, false).is_err(), "rot is not a torn write");
    let repaired = scan(&path, true).expect("operator chose repair");
    assert_eq!(repaired.valid_bytes, start);

    // Past the durable mark no byte was reported synced, so any damage there
    // is an unfinished write.
    let unsynced = scan_frames(
        &path,
        0,
        "t",
        64,
        TailRepair {
            checksum_tail: false,
            unsynced_from: Some(start),
        },
    )
    .expect("unsynced");
    assert_eq!(unsynced.valid_bytes, start);
    let synced = scan_frames(
        &path,
        0,
        "t",
        64,
        TailRepair {
            checksum_tail: false,
            unsynced_from: Some(start + 1),
        },
    );
    assert!(synced.is_err());
}

#[test]
fn a_power_loss_tail_of_zeros_is_repaired() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (mut bytes, spans) = write_segment(&path, segment_header(7, 100), &three(7));
    let (start, end) = spans[2];
    // The file size survived and the last batch's blocks did not.
    for byte in &mut bytes[start as usize..end as usize] {
        *byte = 0;
    }
    std::fs::write(&path, &bytes).expect("write");
    let scan = scan(&path, false).expect("zeros");
    assert_eq!(scan.valid_bytes, start);
    assert_eq!(scan.next_index, Index::new(9));
}

#[test]
fn frames_must_follow_in_index_and_never_reuse_an_offset() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let cases = [
        (
            vec![data(1, 0, 2), data(3, 2, 1), data(4, 3, 1)],
            "index skips",
        ),
        (
            vec![data(1, 0, 2), data(2, 1, 1), data(3, 2, 1)],
            "offset falls",
        ),
        (vec![data(2, 0, 2)], "first index off the header"),
        (
            vec![
                data(1, 0, 2),
                Frame {
                    generation: 1,
                    ..data(2, 2, 1)
                },
                data(3, 3, 1),
            ],
            "generation falls",
        ),
    ];
    for (frames, why) in cases {
        write_segment(&path, segment_header(1, 0), &frames);
        assert!(scan(&path, false).is_err(), "{why}");
    }

    // A re-form's jump in offsets is in the frame itself.
    write_segment(
        &path,
        segment_header(1, 0),
        &[data(1, 0, 2), data(2, 500, 1)],
    );
    let scan = scan(&path, false).expect("jump");
    assert_eq!(scan.next_offset, 501);
}

#[test]
fn the_index_is_rebuilt_from_the_frames() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let frames: Vec<Frame> = (0..40)
        .map(|i| {
            if i % 5 == 4 {
                blank(10 + i, 200 + 3 * i)
            } else {
                Frame {
                    kind: FrameKind::Cache,
                    ..data(10 + i, 200 + 3 * i, 3)
                }
            }
        })
        .collect();
    // Blanks hold no record, so each one's next offset is shared with the
    // frame after it; the base offsets above leave a hole there instead.
    let (_, spans) = write_segment(&path, segment_header(10, 200), &frames);

    let scan = scan(&path, false).expect("scan");
    let entries = scan.index.entries();
    assert!(entries.len() > 3, "{entries:?}");
    assert_eq!(entries[0].position, FRAME_SEGMENT_HEADER_LEN);
    for entry in entries {
        let at = (entry.index.get() - 10) as usize;
        assert_eq!(entry.position, spans[at].0);
        assert_eq!(entry.base_offset, frames[at].base_offset);
    }

    // The same frames written through the writer index the same way.
    let written = dir.path().join("b.log");
    let index_path = dir.path().join("b.index");
    let mut writer = crate::segment::frame::writer::FrameWriter::create(
        &written,
        &index_path,
        segment_header(10, 200),
        None,
        0,
        64,
    )
    .expect("create");
    writer.append(&frames).expect("append");
    writer.sync().expect("sync");
    assert_eq!(writer.index(), &scan.index);
    let loaded = FrameIndex::load(&index_path, &scan.header, scan.valid_bytes).expect("load");
    assert_eq!(loaded, scan.index);

    // An index for another segment is not used.
    assert!(FrameIndex::load(&index_path, &segment_header(10, 201), u64::MAX).is_none());
    assert!(FrameIndex::load(&index_path, &segment_header(11, 200), u64::MAX).is_none());
}

#[test]
fn a_record_segment_is_not_scanned_as_frames() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut bytes = crate::segment::format::SegmentHeader::new(0, 1)
        .encode()
        .to_vec();
    encode_frame(&mut bytes, &data(1, 0, 1));
    std::fs::write(&path, &bytes).expect("write");
    assert!(scan(&path, true).is_err());
}

#[test]
fn a_rotted_kind_in_the_last_whole_frame_is_not_taken_for_a_torn_header() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    // The last frame is a whole, synced 44-byte blank.
    let frames = vec![data(7, 100, 2), blank(8, 102)];
    let (mut bytes, spans) = write_segment(&path, segment_header(7, 100), &frames);
    let (start, end) = spans[1];
    assert_eq!(end - start, FRAME_HEADER_LEN);
    // Bit 29 rots: the kind reads as a trim, whose header is 52 bytes, and
    // only 44 remain.
    bytes[start as usize] ^= 0x20;
    std::fs::write(&path, &bytes).expect("write");

    let err = scan(&path, false).expect_err("rot is not a torn write");
    let StorageError::Corruption(err) = err else {
        panic!("{err}");
    };
    assert!(matches!(err.kind, CorruptionKind::FrameHeaderCut { .. }));
    assert_eq!(err.site.position, Some(start));
    let repaired = scan(&path, true).expect("operator chose repair");
    assert_eq!(
        (repaired.valid_bytes, repaired.next_index),
        (start, Index::new(8))
    );
}

#[test]
fn a_frame_whose_offsets_would_wrap_is_corruption() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    // The writer refuses such a frame, so stamp the base offset by hand.
    let mut wraps = Vec::new();
    encode_frame(&mut wraps, &data(2, 1, 3));
    wraps[20..28].copy_from_slice(&(u64::MAX - 1).to_be_bytes());
    reseal(&mut wraps);
    let mut bytes = segment_header(1, 0).encode().to_vec();
    encode_frame(&mut bytes, &data(1, 0, 1));
    let start = bytes.len() as u64;
    bytes.extend_from_slice(&wraps);
    let last_only = bytes.clone();
    encode_frame(&mut bytes, &data(3, 5, 1));

    std::fs::write(&path, &bytes).expect("write");
    for checksum_tail in [false, true] {
        let err = scan(&path, checksum_tail).expect_err("wraps");
        let StorageError::Corruption(err) = err else {
            panic!("{err}");
        };
        assert!(matches!(err.kind, CorruptionKind::OffsetOverflow { .. }));
    }

    // As the last frame it is repaired only when the operator allows it.
    std::fs::write(&path, &last_only).expect("write");
    assert!(scan(&path, false).is_err());
    assert_eq!(scan(&path, true).expect("repair").valid_bytes, start);
}

fn is_retired(err: StorageError) -> bool {
    matches!(
        err,
        StorageError::Corruption(Corruption {
            kind: CorruptionKind::RetiredPiece { .. },
            ..
        })
    )
}

/// A piece is a committed entry this build cannot read, so a last frame
/// that is one is refused under every repair rule: past the durable mark,
/// with `repair_checksum_tail`, and whatever lies after it.
#[test]
fn a_retired_piece_as_the_last_frame_is_never_repaired() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let frames = [data(7, 100, 3), blank(8, 103)];
    let (mut bytes, spans) = write_segment(&path, segment_header(7, 100), &frames);
    let start = spans[1].1;
    bytes.extend_from_slice(&retired_piece(9, 103));
    std::fs::write(&path, &bytes).expect("write");
    for unsynced_from in [None, Some(0), Some(start)] {
        for checksum_tail in [false, true] {
            let repair = TailRepair {
                checksum_tail,
                unsynced_from,
            };
            let err = scan_frames(&path, 0, "t", 64, repair).expect_err("a piece");
            assert!(is_retired(err), "{repair:?}");
        }
    }
    // Its body cut short, as a torn write would leave it: still a piece.
    let mut cut = bytes.clone();
    cut.truncate(cut.len() - 3);
    std::fs::write(&path, &cut).expect("write");
    let repair = TailRepair {
        checksum_tail: true,
        unsynced_from: Some(start),
    };
    let err = scan_frames(&path, 0, "t", 64, repair).expect_err("a cut piece");
    assert!(is_retired(err));
    // The scan reads only.
    assert_eq!(std::fs::read(&path).expect("read"), cut);
}

#[test]
fn a_retired_piece_inside_a_segment_is_refused() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let (bytes, spans) = write_segment(&path, segment_header(7, 100), &[data(7, 100, 3)]);
    let mut more = bytes[..spans[0].1 as usize].to_vec();
    more.extend_from_slice(&retired_piece(8, 103));
    let mut after = Vec::new();
    encode_frame(&mut after, &data(9, 104, 2));
    more.extend_from_slice(&after);
    std::fs::write(&path, &more).expect("write");
    for checksum_tail in [false, true] {
        let err = scan(&path, checksum_tail).expect_err("a piece");
        assert!(is_retired(err));
    }
}
