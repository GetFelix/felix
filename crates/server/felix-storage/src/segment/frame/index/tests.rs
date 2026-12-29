use crate::log::Index;
use crate::segment::frame::FRAME_SEGMENT_HEADER_LEN;
use tempfile::tempdir;

use super::*;
use crate::segment::frame::tests::segment_header;

fn entry(index: u64, base_offset: Offset, position: u64) -> FrameIndexEntry {
    FrameIndexEntry {
        index: Index::new(index),
        base_offset,
        position,
    }
}

#[test]
fn entries_that_break_the_search_order_are_dropped() {
    let mut index = FrameIndex::new(&segment_header(10, 100));
    index.push(entry(10, 100, 36));
    // Frames that hold no record share a base offset with the next one.
    index.push(entry(11, 100, 80));
    index.push(entry(12, 104, 120));
    for bad in [
        entry(12, 110, 200),
        entry(13, 103, 200),
        entry(13, 110, 120),
        entry(9, 100, 300),
    ] {
        index.push(bad);
    }
    assert_eq!(index.entries().len(), 3);
    let mut early = FrameIndex::new(&segment_header(10, 100));
    early.push(entry(10, 100, 8));
    early.push(entry(10, 99, 40));
    assert!(early.entries().is_empty());
}

#[test]
fn seeks_land_on_the_last_entry_at_or_below_the_target() {
    let mut index = FrameIndex::new(&segment_header(10, 100));
    index.push(entry(10, 100, 36));
    index.push(entry(14, 112, 400));
    index.push(entry(15, 112, 450));
    index.push(entry(20, 130, 900));
    assert_eq!(
        index
            .seek_index(Index::new(9))
            .map_or(FRAME_SEGMENT_HEADER_LEN, |e| e.position),
        FRAME_SEGMENT_HEADER_LEN
    );
    assert_eq!(
        index
            .seek_index(Index::new(13))
            .map_or(FRAME_SEGMENT_HEADER_LEN, |e| e.position),
        36
    );
    assert_eq!(
        index
            .seek_index(Index::new(15))
            .map_or(FRAME_SEGMENT_HEADER_LEN, |e| e.position),
        450
    );
    assert_eq!(
        index
            .seek_offset(111)
            .map_or(FRAME_SEGMENT_HEADER_LEN, |e| e.position),
        36
    );
    assert_eq!(
        index
            .seek_offset(112)
            .map_or(FRAME_SEGMENT_HEADER_LEN, |e| e.position),
        450
    );
    assert_eq!(
        index
            .seek_offset(129)
            .map_or(FRAME_SEGMENT_HEADER_LEN, |e| e.position),
        450
    );
    assert_eq!(
        index
            .seek_offset(5_000)
            .map_or(FRAME_SEGMENT_HEADER_LEN, |e| e.position),
        900
    );
}

#[test]
fn a_torn_last_entry_is_ignored_on_load() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("a.index");
    let header = segment_header(10, 100);
    let mut index = FrameIndex::new(&header);
    index.push(entry(10, 100, 36));
    index.push(entry(12, 108, 300));
    index.persist(&path, &header).expect("persist");
    let mut bytes = std::fs::read(&path).expect("read");
    bytes.extend_from_slice(&entry(13, 110, 400).encode()[..10]);
    std::fs::write(&path, &bytes).expect("write");
    assert_eq!(FrameIndex::load(&path, &header, 1_000), Some(index.clone()));
    assert_eq!(
        FrameIndex::load_checked(&path, &header, 1_000),
        Some((index.clone(), false))
    );
    // Entries at or past the segment's valid end are not loaded, and mark the
    // file non-exact so callers rebuild it.
    let (short, exact) = FrameIndex::load_checked(&path, &header, 300).expect("load");
    assert_eq!(short.entries(), &index.entries()[..1]);
    assert!(!exact);
}

#[test]
fn a_zeroed_middle_entry_is_not_exact_and_rejected_by_search_file() {
    let dir = tempdir().expect("dir");
    let path = dir.path().join("z.index");
    let header = segment_header(10, 100);
    let mut index = FrameIndex::new(&header);
    index.push(entry(10, 100, 36));
    index.push(entry(12, 108, 300));
    index.push(entry(14, 116, 600));
    index.persist(&path, &header).expect("persist");
    assert_eq!(
        FrameIndex::load_checked(&path, &header, 1_000),
        Some((index.clone(), true))
    );

    // Zero the middle entry, as an unsynced power loss can leave.
    let mut bytes = std::fs::read(&path).expect("read");
    let mid = INDEX_HEADER_LEN as usize + FRAME_INDEX_ENTRY_LEN as usize;
    bytes[mid..mid + FRAME_INDEX_ENTRY_LEN as usize].fill(0);
    std::fs::write(&path, &bytes).expect("write");

    let (loaded, exact) = FrameIndex::load_checked(&path, &header, 1_000).expect("load");
    assert!(!exact, "a zeroed entry must mark the index stale");
    assert_eq!(loaded.entries().len(), 2);

    #[cfg(feature = "raft")]
    {
        // Binary search hits the zeroed middle slot first and refuses the file.
        assert!(FrameIndex::search_file(&path, &header, |e| e.index <= Index::new(12)).is_none());
    }
}
