use crate::log::Index;
use tempfile::tempdir;

use super::*;
use crate::segment::frame::Frame;
use crate::segment::frame::scan::scan_frames;
use crate::segment::frame::tests::{blank, data, segment_header};
use crate::segment::scan::TailRepair;

fn rescan(path: &Path) -> FrameScan {
    scan_frames(path, 0, "t", 64, TailRepair::default()).expect("scan")
}

#[test]
fn a_new_segment_reserves_blocks_without_growing_the_file() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let writer = FrameWriter::create(
        &path,
        &dir.path().join("a.index"),
        segment_header(1, 0),
        1 << 20,
        64,
    )
    .expect("create");
    // Recovery trusts that valid bytes end at EOF.
    assert_eq!(
        std::fs::metadata(&path).expect("meta").len(),
        FRAME_SEGMENT_HEADER_LEN
    );
    assert_eq!(writer.synced_bytes(), FRAME_SEGMENT_HEADER_LEN);
}

/// **A segment reserves a little at first and more as it fills**, as a
/// record segment does, so a broker with many quiet shards does not hold a
/// whole segment of blocks for each. The append only hands each step out;
/// the caller applies it off the append path.
#[test]
fn a_reservation_doubles_as_the_frames_pass_half_of_it() {
    let dir = tempdir().expect("dir");
    let mut writer = FrameWriter::create(
        &dir.path().join("a.log"),
        &dir.path().join("a.index"),
        segment_header(1, 0),
        64,
        64,
    )
    .expect("create")
    .reserve_up_to(1024);
    assert_eq!(writer.reserved_bytes(), 64);
    let mut index = 1;
    let mut steps = 0;
    while writer.reserved_bytes() < 1024 {
        let before = writer.reserved_bytes();
        writer.append(&[data(index, index - 1, 1)]).expect("append");
        index += 1;
        let handed = writer.take_extensions();
        if writer.reserved_bytes() > before {
            assert_eq!(handed.len(), 1, "one step per growth");
            assert!(writer.reserved_bytes() >= 2 * before.min(1024 / 2));
            steps += 1;
        } else {
            assert!(handed.is_empty());
        }
        assert!(index < 1000, "the reservation stopped growing");
    }
    assert!(steps >= 2, "grew in steps, not at once");
    assert_eq!(writer.reserved_bytes(), 1024, "never past the limit");
}

#[test]
fn a_frame_that_does_not_follow_is_refused_and_nothing_is_written() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut writer = FrameWriter::create(
        &path,
        &dir.path().join("a.index"),
        segment_header(5, 10),
        0,
        64,
    )
    .expect("create");
    writer.append(&[data(5, 10, 2)]).expect("first");
    let size = writer.size_bytes();
    for bad in [
        vec![data(7, 12, 1)],
        vec![data(6, 11, 1)],
        vec![Frame {
            generation: 1,
            ..data(6, 12, 1)
        }],
        vec![data(6, 12, 1), data(6, 13, 1)],
        vec![data(6, 12, 0)],
    ] {
        assert!(writer.append(&bad).is_err());
        assert_eq!(writer.size_bytes(), size);
    }
    assert_eq!(std::fs::metadata(&path).expect("meta").len(), size);
    writer
        .append(&[blank(6, 12), data(7, 12, 1)])
        .expect("follows");
    assert_eq!(
        (writer.next_index(), writer.next_offset()),
        (Index::new(8), 13)
    );
}

#[test]
fn reopening_after_a_torn_batch_cuts_it_and_appends_after_the_last_whole_one() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let index_path = dir.path().join("a.index");
    let mut writer =
        FrameWriter::create(&path, &index_path, segment_header(1, 0), 0, 64).expect("create");
    writer
        .append(&[data(1, 0, 3), blank(2, 3), data(3, 3, 2)])
        .expect("append");
    writer.sync().expect("sync");
    let whole = writer.size_bytes();
    // A batch the device took only part of.
    writer.append(&[data(4, 5, 6)]).expect("append");
    let torn_at = whole + (writer.size_bytes() - whole) / 2;
    drop(writer);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .and_then(|file| file.set_len(torn_at))
        .expect("tear");

    let scan = rescan(&path);
    assert_eq!(scan.torn_tail.as_ref().expect("torn").position, whole);
    assert_eq!((scan.next_index, scan.next_offset), (Index::new(4), 5));
    let mut writer = FrameWriter::reopen(&path, &index_path, scan).expect("reopen");
    assert_eq!(std::fs::metadata(&path).expect("meta").len(), whole);

    // Raft writes the lost entry again at the same index.
    writer.append(&[data(4, 5, 2)]).expect("append");
    writer.sync().expect("sync");
    let scan = rescan(&path);
    assert!(scan.torn_tail.is_none());
    assert_eq!(
        (scan.frame_count, scan.next_index, scan.next_offset),
        (4, Index::new(5), 7)
    );
    assert_eq!(scan.valid_bytes, writer.size_bytes());
    assert_eq!(
        FrameIndex::load(&index_path, &scan.header, scan.valid_bytes).expect("index"),
        scan.index
    );
}

#[test]
fn a_frame_whose_offsets_would_wrap_is_refused() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.log");
    let mut writer = FrameWriter::create(
        &path,
        &dir.path().join("a.index"),
        segment_header(1, 0),
        0,
        64,
    )
    .expect("create");
    assert!(writer.append(&[data(1, u64::MAX - 1, 3)]).is_err());
    assert_eq!(writer.size_bytes(), FRAME_SEGMENT_HEADER_LEN);
    // Ending exactly at the largest offset does not wrap.
    writer.append(&[data(1, u64::MAX - 2, 2)]).expect("fits");
    assert_eq!(writer.next_offset(), u64::MAX);
}
