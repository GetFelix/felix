use crate::log::Index;
use tempfile::tempdir;

use super::*;
use crate::segment::frame::tests::{blank, data, scan, segment_header, write_segment};

/// Batches of 4 records at offsets 50.., with a blank after every second
/// one and a re-form's jump to 1000 halfway.
fn frames() -> Vec<Frame> {
    let mut frames = Vec::new();
    let mut offset = 50;
    for index in 1..=30 {
        if index == 16 {
            offset = 1000;
        }
        if index % 3 == 0 {
            frames.push(blank(index, offset));
        } else {
            frames.push(data(index, offset, 4));
            offset += 4;
        }
    }
    frames
}

fn open(dir: &Path) -> (FrameReader, FrameIndex, u64, Vec<Frame>) {
    let path = dir.join("a.log");
    let frames = frames();
    write_segment(&path, segment_header(1, 50), &frames);
    let scan = scan(&path, false).expect("scan");
    assert!(scan.index.entries().len() > 2);
    let reader = FrameReader::open(&path, 0, "t").expect("open");
    (reader, scan.index, scan.valid_bytes, frames)
}

#[test]
fn a_read_that_starts_inside_a_batch_gets_the_rest_of_it() {
    let dir = tempdir().expect("dir");
    let (reader, index, end, frames) = open(dir.path());
    for frame in frames.iter().filter(|frame| frame.count() > 0) {
        for offset in frame.base_offset..frame.end_offset().expect("end") {
            let read = reader
                .read_from_offset(&index, offset, end, 1)
                .expect("read");
            assert_eq!(read.len(), 1, "offset {offset}");
            assert_eq!(&read[0], frame);
            let rest = read[0].records_from(offset);
            assert_eq!(
                rest,
                &frame.records()[(offset - frame.base_offset) as usize..]
            );
        }
    }
}

#[test]
fn a_read_walks_on_across_batches_blanks_and_a_jump() {
    let dir = tempdir().expect("dir");
    let (reader, index, end, frames) = open(dir.path());
    let read = reader
        .read_from_offset(&index, 53, end, u64::MAX)
        .expect("read");
    let expected: Vec<&Frame> = frames
        .iter()
        .filter(|frame| frame.count() > 0 && frame.end_offset().expect("end") > 53)
        .collect();
    assert_eq!(read.iter().collect::<Vec<_>>(), expected);
    let offsets: Vec<u64> = read
        .iter()
        .flat_map(|frame| frame.base_offset.max(53)..frame.end_offset().expect("end"))
        .collect();
    assert!(offsets.windows(2).all(|pair| pair[0] < pair[1]));

    // An offset in the jump's hole starts at the first batch past it.
    let hole = reader.read_from_offset(&index, 500, end, 1).expect("hole");
    assert_eq!(hole[0].base_offset, 1000);
    // Past the end there is nothing.
    let last = frames.last().expect("frames").end_offset().expect("end");
    assert!(
        reader
            .read_from_offset(&index, last, end, 1)
            .expect("end")
            .is_empty()
    );
}

#[test]
fn a_frame_is_found_by_its_raft_index() {
    let dir = tempdir().expect("dir");
    let (reader, index, end, frames) = open(dir.path());
    for frame in &frames {
        let found = reader
            .frame_at_index(&index, frame.index, end)
            .expect("read")
            .expect("present");
        assert_eq!(&found, frame);
    }
    assert!(
        reader
            .frame_at_index(&index, Index::new(31), end)
            .expect("read")
            .is_none()
    );
    // Frames from `end` on are not read.
    let last_start = end - frames.last().expect("frames").encoded_len();
    let cut = reader
        .frame_at_index(&index, Index::new(30), last_start)
        .expect("read");
    assert!(cut.is_none());
}

#[test]
fn an_index_from_an_empty_file_still_finds_every_frame() {
    let dir = tempdir().expect("dir");
    let (reader, _, end, frames) = open(dir.path());
    let empty = FrameIndex::new(reader.header());
    for frame in &frames {
        let found = reader
            .frame_at_index(&empty, frame.index, end)
            .expect("read");
        assert_eq!(found.as_ref(), Some(frame));
    }
}

#[test]
fn a_rotted_index_entry_costs_a_longer_walk_not_a_wrong_answer() {
    let dir = tempdir().expect("dir");
    let (reader, good, end, frames) = open(dir.path());
    let entries = good.entries();
    let mid = entries[1];
    // Rot sends one entry into the middle of its frame, and another past
    // the end of the segment, keeping the search order.
    let mut rotted = FrameIndex::new(reader.header());
    rotted.push(entries[0]);
    rotted.push(FrameIndexEntry {
        position: mid.position + 5,
        ..mid
    });
    let past = FrameIndexEntry {
        index: Index::new(1_000),
        base_offset: 1 << 40,
        position: end + 100,
    };
    rotted.push(past);
    assert_eq!(rotted.entries().len(), 3);

    for frame in &frames {
        let found = reader
            .frame_at_index(&rotted, frame.index, end)
            .expect("no false corruption");
        assert_eq!(found.as_ref(), Some(frame));
    }
    for frame in frames.iter().filter(|frame| frame.count() > 0) {
        let read = reader
            .read_from_offset(&rotted, frame.base_offset, end, 1)
            .expect("no false corruption");
        assert_eq!(read.first(), Some(frame));
    }
    assert!(
        reader
            .read_from_offset(&rotted, 1 << 40, end, 1)
            .expect("read")
            .is_empty()
    );

    // Loading drops what lies past the segment's whole frames.
    let path = dir.path().join("rotted.index");
    rotted.persist(&path, reader.header()).expect("persist");
    let loaded = FrameIndex::load(&path, reader.header(), end).expect("load");
    assert_eq!(loaded.entries().len(), 2);
}
