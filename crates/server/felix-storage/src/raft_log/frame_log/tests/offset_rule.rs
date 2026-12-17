//! The offset rule: after the marker, an entry that holds no record takes
//! no offset, and the rule is read back from the log alone.

use crate::log::Index;
use bytes::Bytes;

use super::*;
use crate::log::{AppendRecord, RecordMark};
use crate::raft_log::entry_frame::frame_from_record;

fn marker(index: u64, offset: Offset, switched: bool) -> Frame {
    let record = AppendRecord {
        payload: Bytes::from_static(b"rule"),
        timestamp_micros: 7,
        mark: RecordMark::OffsetRule,
        publisher: None,
        headers: None,
    };
    frame_from_record(record, 2, Index::new(index), offset, switched).expect("marker")
}

/// Append `entries` at the offsets and under the rule the log derives,
/// with a marker in place of the entry at `marker_at`.
fn append_ruled(log: &mut FrameLog, entries: &[TestEntry], marker_at: Option<u64>) -> Result<()> {
    let (mut offset, mut switched) = (log.next_offset(), log.next_switched());
    let mut frames = Vec::new();
    for entry in entries {
        let index = entry.log_id.index;
        let frame = if marker_at == Some(index) {
            marker(index, offset, switched)
        } else {
            frame_from_entry::<Types, Codec>(&Codec, entry, offset, switched, 7).expect("frame")
        };
        offset = offset_after(offset, frame.count(), frame.switched).expect("offset");
        switched = frame.switched;
        frames.push(frame);
    }
    log.append(&frames)
}

/// Records at 1..=3, the marker at 4, then a blank at 5, a record at 6, a
/// blank at 7 and a record at 8.
fn switched_log(dir: &Path) -> FrameLog {
    let mut log = open(dir, None).expect("open");
    let entries = [
        normal(1, 1, "a"),
        normal(1, 2, "b"),
        normal(1, 3, "c"),
        blank(1, 4),
        blank(2, 5),
        normal(2, 6, "d"),
        blank(3, 7),
        normal(3, 8, "e"),
    ];
    append_ruled(&mut log, &entries, Some(4)).expect("append");
    log
}

#[test]
fn an_empty_entry_after_the_marker_takes_no_offset_across_a_reopen() {
    let dir = new_dir();
    let log = switched_log(dir.path());
    // The marker takes no offset, and nor do the blanks after it.
    let expected = vec![
        (1, 1),
        (2, 2),
        (3, 3),
        (4, 4),
        (5, 4),
        (6, 4),
        (7, 5),
        (8, 5),
    ];
    assert_eq!(bases(&log, 1), expected);
    assert_eq!((log.next_offset(), log.next_switched()), (6, true));
    let switched: Vec<bool> = log
        .read_range(Index::new(1), Index::new(9))
        .expect("read")
        .iter()
        .map(|frame| frame.switched)
        .collect();
    assert_eq!(
        switched,
        [false, false, false, true, true, true, true, true]
    );
    drop(log);

    let log = open(dir.path(), None).expect("reopen");
    assert_eq!(bases(&log, 1), expected);
    assert_eq!((log.next_offset(), log.next_switched()), (6, true));
}

#[test]
fn cutting_the_marker_off_takes_the_rule_back() {
    let dir = new_dir();
    let mut log = switched_log(dir.path());
    log.truncate_after(Some(Index::new(3))).expect("truncate");
    assert_eq!((log.next_offset(), log.next_switched()), (4, false));
    append_ruled(&mut log, &[blank(4, 4), normal(4, 5, "f")], None).expect("append");
    assert_eq!(bases(&log, 4), vec![(4, 4), (5, 5)]);
    drop(log);
    let log = open(dir.path(), None).expect("reopen");
    assert_eq!((log.next_offset(), log.next_switched()), (6, false));
}

#[test]
fn a_cut_after_the_marker_keeps_the_rule() {
    let dir = new_dir();
    let mut log = switched_log(dir.path());
    log.truncate_after(Some(Index::new(4))).expect("truncate");
    assert_eq!((log.next_offset(), log.next_switched()), (4, true));
}

#[test]
fn a_frame_stamped_under_the_wrong_rule_is_refused() {
    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    let early = frame_from_entry::<Types, Codec>(&Codec, &blank(1, 1), 1, true, 7).expect("frame");
    log.append(&[early])
        .expect_err("switched before any marker");
    let mut log = switched_log(dir.path());
    let late = frame_from_entry::<Types, Codec>(&Codec, &blank(3, 9), 6, false, 7).expect("frame");
    log.append(&[late])
        .expect_err("unswitched after the marker");
}

#[test]
fn a_restart_keeps_the_rule_and_never_takes_it_back() {
    let dir = new_dir();
    let mut log = switched_log(dir.path());
    log.purge_through(Index::new(8)).expect("purge");
    let start = LogStart {
        index: Index::new(12),
        offset: 9,
    };
    log.purge_through(Index::new(11)).expect("purge");
    log.restart_at(start, false)
        .expect_err("a switched log restarts switched");
    log.restart_at(start, true).expect("restart");
    drop(log);
    // Only the empty segment the restart left says the rule now.
    let mut log = open_at(dir.path(), Some(11), start).expect("reopen");
    assert_eq!((log.next_offset(), log.next_switched()), (9, true));
    append_ruled(&mut log, &[blank(4, 12), normal(4, 13, "g")], None).expect("append");
    assert_eq!(bases(&log, 12), vec![(12, 9), (13, 9)]);
    assert_eq!((log.next_offset(), log.next_switched()), (10, true));
}

#[test]
fn a_segment_that_takes_the_rule_back_is_refused_at_open() {
    let dir = new_dir();
    let mut log = switched_log(dir.path());
    log.truncate_after(Some(Index::new(4)))
        .expect("cut back to the marker");
    log.start_epoch(LogStart {
        index: Index::new(5),
        offset: 4,
    })
    .expect("roll");
    drop(log);
    // The empty segment right after the marker, rewritten to say the
    // marker is not behind it.
    let header = FrameSegmentHeader {
        seal: None,
        switched: false,
        base_offset: 4,
        first_index: Index::new(5),
        created_at_micros: 0,
    };
    std::fs::write(segment_path(dir.path(), Index::new(5)), header.encode()).expect("write");
    let err = open(dir.path(), None).expect_err("the rule never goes back");
    assert!(err.to_string().contains("leaves switched true"), "{err}");
}

#[test]
fn a_frame_whose_bit_does_not_follow_is_refused_at_open() {
    let dir = new_dir();
    let mut log = open_wide(dir.path(), 1 << 20).expect("open");
    // A blank stamped switched with no marker below it, written past the
    // append's own check the way a damaged or foreign segment would hold it.
    append(&mut log, &[normal(1, 1, "a")]).expect("append");
    drop(log);
    let frame = frame_from_entry::<Types, Codec>(&Codec, &blank(1, 2), 2, true, 7).expect("frame");
    let mut bytes = std::fs::read(segment_path(dir.path(), Index::new(1))).expect("read");
    frame.encode(&mut bytes, None);
    std::fs::write(segment_path(dir.path(), Index::new(1)), bytes).expect("write");
    open_wide(dir.path(), 1 << 20).expect_err("an underived bit");
}

#[test]
fn a_torn_tail_that_held_the_marker_takes_the_rule_back() {
    let dir = new_dir();
    let mut log = open_wide(dir.path(), 1 << 20).expect("open");
    append_ruled(&mut log, &[normal(1, 1, "a"), blank(1, 2)], Some(2)).expect("append");
    assert!(log.next_switched());
    drop(log);
    // Tear the marker's last byte off.
    let path = segment_path(dir.path(), Index::new(1));
    let len = std::fs::metadata(&path).expect("stat").len();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .expect("open")
        .set_len(len - 1)
        .expect("tear");
    let log = open_wide(dir.path(), 1 << 20).expect("reopen");
    assert_eq!(
        (log.next_index(), log.next_offset(), log.next_switched()),
        (Index::new(2), 2, false)
    );
}

#[test]
fn a_roll_right_after_the_marker_starts_the_segment_switched() {
    let dir = new_dir();
    let mut log = switched_log(dir.path());
    log.truncate_after(Some(Index::new(4)))
        .expect("cut back to the marker");
    // A segment that starts right after the marker holds no frame that
    // says the rule until its first append: its header says it.
    log.start_epoch(LogStart {
        index: Index::new(5),
        offset: 4,
    })
    .expect("roll");
    drop(log);
    let bytes = std::fs::read(segment_path(dir.path(), Index::new(5))).expect("read");
    let header =
        FrameSegmentHeader::decode(&bytes[..FRAME_SEGMENT_HEADER_LEN as usize]).expect("header");
    assert!(header.switched);
    let mut log = open(dir.path(), None).expect("reopen");
    assert_eq!((log.next_offset(), log.next_switched()), (4, true));
    append_ruled(&mut log, &[blank(4, 5), normal(4, 6, "f")], None).expect("append");
    assert_eq!(bases(&log, 5), vec![(5, 4), (6, 4)]);
    for first in segment_firsts(dir.path()).expect("firsts") {
        let bytes = std::fs::read(segment_path(dir.path(), first)).expect("read");
        let header = FrameSegmentHeader::decode(&bytes[..FRAME_SEGMENT_HEADER_LEN as usize])
            .expect("header");
        assert_eq!(header.switched, first > Index::new(4), "segment {first}");
    }
}

/// **A re-form's epoch starts no lower than its first index.** Past the
/// marker a base's offsets run behind its indexes, and an entry never takes
/// more than one offset, so starting at the first index is past any offset
/// a lost tail below it could have held. Below the marker offsets equal
/// indexes and nothing changes.
#[test]
fn an_epoch_starts_no_lower_than_its_first_index() {
    let behind = LogStart {
        index: Index::new(30),
        offset: 24,
    };
    assert_eq!(gap_end_offset(behind, Index::new(1 << 20)), 1 << 20);
    let even = LogStart {
        index: Index::new(30),
        offset: 30,
    };
    assert_eq!(gap_end_offset(even, Index::new(1 << 20)), 1 << 20);
    let ahead = LogStart {
        index: Index::new(30),
        offset: 40,
    };
    assert_eq!(gap_end_offset(ahead, Index::new(1 << 20)), (1 << 20) + 10);
}
