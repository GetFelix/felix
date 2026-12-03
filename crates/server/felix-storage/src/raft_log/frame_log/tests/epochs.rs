//! A re-form epoch's first entry: the one place a log starts past its end.

use super::*;

/// A base of entries 1 to 7, so it spans segments, and an epoch that
/// starts at index 20, past it.
const BASE_END: u64 = 7;
const EPOCH: EpochStart = EpochStart {
    after: LogStart {
        index: BASE_END + 1,
        offset: BASE_END + 1,
    },
    first: LogStart {
        index: 20,
        offset: 20,
    },
};

/// The copy as a re-form's start leaves it: its base, and the purged id
/// just before the epoch's first entry.
fn started(dir: &Path) -> FrameLog {
    drop(filled(dir, BASE_END));
    open_epoch(dir).expect("open")
}

fn open_epoch(dir: &Path) -> Result<FrameLog> {
    FrameLog::open(
        dir,
        LABEL,
        config(),
        EPOCH.first,
        Some(EPOCH.first.index - 1),
        &[EPOCH],
    )
}

/// Append `entries` from `offset`, each after the one before it.
fn append_from(log: &mut FrameLog, entries: &[TestEntry], offset: u64) -> Result<()> {
    let mut frames = Vec::new();
    let mut offset = offset;
    for entry in entries {
        let frame = frame_from_entry::<Types, Codec>(&Codec, entry, offset, 7).expect("frame");
        offset = offset_after(frame.base_offset, frame.count()).expect("offset");
        frames.push(frame);
    }
    log.append(&frames)
}

#[test]
fn an_epoch_starts_past_its_base_and_reopens_the_same() {
    let dir = new_dir();
    let mut log = started(dir.path());
    // The base stays below the purged id, as the start left it.
    assert!(segment_files(dir.path()).contains(&1));
    assert_eq!(log.last(), None);
    assert_eq!(log.next_index(), BASE_END + 1);

    append_from(&mut log, &history(20, 24), 20).expect("the epoch's first append");
    assert_eq!(
        bases(&log, 20),
        (20..=24).map(|i| (i, i)).collect::<Vec<_>>()
    );
    assert_eq!(log.next_offset(), 25);
    drop(log);

    let log = open_epoch(dir.path()).expect("reopen");
    assert_eq!(
        bases(&log, 20),
        (20..=24).map(|i| (i, i)).collect::<Vec<_>>()
    );
    assert_eq!(log.next_offset(), 25);
    assert!(segment_files(dir.path()).contains(&1), "the base stays");
}

#[test]
fn a_jump_no_epoch_names_fails_the_open() {
    let dir = new_dir();
    let mut log = started(dir.path());
    append_from(&mut log, &history(20, 22), 20).expect("append");
    drop(log);
    // The same directory, with the epoch forgotten: the segment at 20 is a
    // hole the log cannot account for.
    let err = FrameLog::open(dir.path(), LABEL, config(), START, None, &[])
        .expect_err("a jump without its epoch");
    assert!(matches!(err, StorageError::Corruption(_)), "{err:?}");
}

#[test]
fn an_epoch_append_off_its_start_is_refused_and_changes_nothing() {
    let dir = new_dir();
    let mut log = started(dir.path());
    let before = segment_files(dir.path());
    // Right index, wrong offset; and an index the epoch does not start at.
    append_from(&mut log, &history(20, 20), 21).expect_err("wrong offset");
    append_from(&mut log, &history(21, 21), 21).expect_err("wrong index");
    // A frame after the first must follow it exactly.
    let mut frames = Vec::new();
    for (entry, offset) in history(20, 21).iter().zip([20, 22]) {
        frames.push(frame_from_entry::<Types, Codec>(&Codec, entry, offset, 7).expect("frame"));
    }
    log.append(&frames)
        .expect_err("second frame off its derived base");
    assert_eq!(segment_files(dir.path()), before);
    assert_eq!(log.next_index(), BASE_END + 1);
    append_from(&mut log, &history(20, 20), 20).expect("the epoch's real start");
}

#[test]
fn without_the_purged_id_before_it_the_epoch_does_not_start() {
    let dir = new_dir();
    drop(filled(dir.path(), BASE_END));
    let mut log = FrameLog::open(dir.path(), LABEL, config(), START, None, &[EPOCH]).expect("open");
    append_from(&mut log, &history(20, 20), 20).expect_err("no start purged up to it");
}

#[test]
fn a_truncation_back_to_the_start_keeps_the_base_and_the_epoch_starts_again() {
    let dir = new_dir();
    let mut log = started(dir.path());
    append_from(&mut log, &history(20, 23), 20).expect("append");
    log.truncate_after(Some(19))
        .expect("truncate to the purged id");
    assert_eq!(log.last(), None);
    assert_eq!(log.next_index(), BASE_END + 1);
    assert!(!segment_files(dir.path()).contains(&20));
    // A new leader's entries at the epoch's start take the same offsets.
    append_from(&mut log, &history(20, 21), 20).expect("again");
    drop(log);
    let log = open_epoch(dir.path()).expect("reopen");
    assert_eq!(bases(&log, 20), vec![(20, 20), (21, 21)]);
}

#[test]
fn an_epoch_over_an_empty_base_replaces_the_empty_segment() {
    let dir = new_dir();
    let start = LogStart {
        index: 5,
        offset: 5,
    };
    let epoch = EpochStart {
        after: start,
        first: LogStart {
            index: 9,
            offset: 9,
        },
    };
    let mut log =
        FrameLog::open(dir.path(), LABEL, config(), start, Some(8), &[epoch]).expect("open");
    append_from(&mut log, &history(9, 10), 9).expect("append");
    assert_eq!(segment_files(dir.path()), vec![9]);
    drop(log);
    let log =
        FrameLog::open(dir.path(), LABEL, config(), start, Some(8), &[epoch]).expect("reopen");
    assert_eq!(bases(&log, 9), vec![(9, 9), (10, 10)]);
}

#[test]
fn an_entry_inside_a_segment_off_its_derived_base_fails_the_open() {
    let dir = new_dir();
    // Written past the log's own checks: the segment format allows a frame
    // past its predecessor's end, and only the Raft log refuses it.
    let header = FrameSegmentHeader {
        base_offset: 1,
        first_index: 1,
        created_at_micros: 0,
    };
    let mut writer = FrameWriter::create(
        &segment_path(dir.path(), 1),
        &index_path(dir.path(), 1),
        header,
        0,
        48,
    )
    .expect("create");
    let entries = history(1, 2);
    let frames: Vec<Frame> = entries
        .iter()
        .zip([1, 5])
        .map(|(entry, offset)| {
            frame_from_entry::<Types, Codec>(&Codec, entry, offset, 7).expect("frame")
        })
        .collect();
    writer.append(&frames).expect("append");
    writer.sync().expect("sync");
    drop(writer);
    let err = open(dir.path(), None).expect_err("a jump inside a segment");
    assert!(matches!(err, StorageError::Corruption(_)), "{err:?}");
}
