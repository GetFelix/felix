//! The offset rule: after the marker, an entry that holds no record takes
//! no offset, and the rule is read back from the log alone.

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
    frame_from_record(record, 2, index, offset, switched).expect("marker")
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
        offset = offset_after(offset, frame.count(), switched).expect("offset");
        switched = switched || frame.kind == FrameKind::OffsetRule;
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
    // The marker takes one offset as every entry before it does; the blanks
    // after it take none.
    let expected = vec![
        (1, 1),
        (2, 2),
        (3, 3),
        (4, 4),
        (5, 5),
        (6, 5),
        (7, 6),
        (8, 6),
    ];
    assert_eq!(bases(&log, 1), expected);
    assert_eq!((log.next_offset(), log.next_switched()), (7, true));
    let switched: Vec<bool> = log
        .read_range(1, 9)
        .expect("read")
        .iter()
        .map(|frame| frame.switched)
        .collect();
    assert_eq!(
        switched,
        [false, false, false, false, true, true, true, true]
    );
    drop(log);

    let log = open(dir.path(), None).expect("reopen");
    assert_eq!(bases(&log, 1), expected);
    assert_eq!((log.next_offset(), log.next_switched()), (7, true));
}

#[test]
fn cutting_the_marker_off_takes_the_rule_back() {
    let dir = new_dir();
    let mut log = switched_log(dir.path());
    log.truncate_after(Some(3)).expect("truncate");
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
    log.truncate_after(Some(4)).expect("truncate");
    assert_eq!((log.next_offset(), log.next_switched()), (5, true));
}

#[test]
fn a_frame_stamped_under_the_wrong_rule_is_refused() {
    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    let early = frame_from_entry::<Types, Codec>(&Codec, &blank(1, 1), 1, true, 7).expect("frame");
    log.append(&[early])
        .expect_err("switched before any marker");
    let mut log = switched_log(dir.path());
    let late = frame_from_entry::<Types, Codec>(&Codec, &blank(3, 9), 7, false, 7).expect("frame");
    log.append(&[late])
        .expect_err("unswitched after the marker");
}

#[test]
fn a_restart_keeps_the_rule_and_never_takes_it_back() {
    let dir = new_dir();
    let mut log = switched_log(dir.path());
    log.purge_through(8).expect("purge");
    let start = LogStart {
        index: 12,
        offset: 9,
    };
    log.purge_through(11).expect("purge");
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
