//! A re-form epoch's first entry: the one place a log starts past its end.

use super::*;
use crate::log::Index;

/// A base of entries 1 to 7, so it spans segments, and an epoch that
/// starts at index 20, past it.
const BASE_END: u64 = 7;
const EPOCH: EpochStart = EpochStart {
    after: LogStart {
        index: Index::new(BASE_END + 1),
        offset: BASE_END + 1,
    },
    first: LogStart {
        index: Index::new(20),
        offset: 20,
    },
    lost_end: None,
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
        Some(EPOCH.first.index.prev().expect("past zero")),
        &[EPOCH],
    )
}

/// Append `entries` from `offset`, each after the one before it.
fn append_from(log: &mut FrameLog, entries: &[TestEntry], offset: u64) -> Result<()> {
    let mut frames = Vec::new();
    let mut offset = offset;
    for entry in entries {
        let frame =
            frame_from_entry::<Types, Codec>(&Codec, entry, offset, false, 7).expect("frame");
        offset = offset_after(frame.base_offset, frame.count(), false).expect("offset");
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
    assert_eq!(log.next_index(), Index::new(BASE_END + 1));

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

/// The offsets between the base's end and the epoch's first entry are the
/// re-form's gap, and only those. Up to the epoch's lost end they were lost,
/// and a run that holds any of them is reported lost.
#[test]
fn a_run_in_the_reform_jump_says_whether_it_was_lost() {
    let dir = new_dir();
    let log = started(dir.path());
    let skipped = Some(ReformSkip::Skipped);
    assert_eq!(log.reform_skip(BASE_END + 1..20), skipped);
    assert_eq!(log.reform_skip(5..BASE_END + 2), skipped);
    assert_eq!(log.reform_skip(19..21), skipped);
    assert_eq!(log.reform_skip(0..BASE_END + 1), None);
    assert_eq!(log.reform_skip(20..25), None);
    drop(log);

    // Offsets 8 to 11 were committed and lost; 12 to 19 are padding.
    let lost = EpochStart {
        lost_end: Some(12),
        ..EPOCH
    };
    let log = FrameLog::open(
        dir.path(),
        LABEL,
        config(),
        lost.first,
        Some(lost.first.index.prev().expect("past zero")),
        &[lost],
    )
    .expect("reopen");
    assert_eq!(log.reform_skip(BASE_END + 1..20), Some(ReformSkip::Lost));
    assert_eq!(log.reform_skip(11..12), Some(ReformSkip::Lost));
    assert_eq!(log.reform_skip(12..20), skipped);
    assert_eq!(log.reform_skip(0..BASE_END + 1), None);

    // An end past the jump is read as the jump's end.
    let past = EpochStart {
        lost_end: Some(40),
        ..EPOCH
    };
    let log = FrameLog::open(
        dir.path(),
        LABEL,
        config(),
        past.first,
        Some(past.first.index.prev().expect("past zero")),
        &[past],
    )
    .expect("reopen");
    assert_eq!(log.reform_skip(19..20), Some(ReformSkip::Lost));
    assert_eq!(log.reform_skip(20..25), None);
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
        frames.push(
            frame_from_entry::<Types, Codec>(&Codec, entry, offset, false, 7).expect("frame"),
        );
    }
    log.append(&frames)
        .expect_err("second frame off its derived base");
    assert_eq!(segment_files(dir.path()), before);
    assert_eq!(log.next_index(), Index::new(BASE_END + 1));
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
    log.truncate_after(Some(Index::new(19)))
        .expect("truncate to the purged id");
    assert_eq!(log.last(), None);
    assert_eq!(log.next_index(), Index::new(BASE_END + 1));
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
        index: Index::new(5),
        offset: 5,
    };
    let epoch = EpochStart {
        after: start,
        first: LogStart {
            index: Index::new(9),
            offset: 9,
        },
        lost_end: None,
    };
    let mut log = FrameLog::open(
        dir.path(),
        LABEL,
        config(),
        start,
        Some(Index::new(8)),
        &[epoch],
    )
    .expect("open");
    append_from(&mut log, &history(9, 10), 9).expect("append");
    assert_eq!(segment_files(dir.path()), vec![9]);
    drop(log);
    let log = FrameLog::open(
        dir.path(),
        LABEL,
        config(),
        start,
        Some(Index::new(8)),
        &[epoch],
    )
    .expect("reopen");
    assert_eq!(bases(&log, 9), vec![(9, 9), (10, 10)]);
}

#[test]
fn an_entry_inside_a_segment_off_its_derived_base_fails_the_open() {
    let dir = new_dir();
    // Written past the log's own checks: the segment format allows a frame
    // past its predecessor's end, and only the Raft log refuses it.
    let header = FrameSegmentHeader {
        seal: None,
        switched: false,
        base_offset: 1,
        first_index: Index::new(1),
        created_at_micros: 0,
    };
    let mut writer = FrameWriter::create(
        &segment_path(dir.path(), Index::new(1)),
        &index_path(dir.path(), Index::new(1)),
        header,
        None,
        0,
        48,
    )
    .expect("create");
    let entries = history(1, 2);
    let frames: Vec<Frame> = entries
        .iter()
        .zip([1, 5])
        .map(|(entry, offset)| {
            frame_from_entry::<Types, Codec>(&Codec, entry, offset, false, 7).expect("frame")
        })
        .collect();
    writer.append(&frames).expect("append");
    writer.sync().expect("sync");
    drop(writer);
    let err = open(dir.path(), None).expect_err("a jump inside a segment");
    assert!(matches!(err, StorageError::Corruption(_)), "{err:?}");
}

/// **A crash at each step of starting an epoch over an empty segment leaves
/// a log that opens and starts the epoch.** The empty segment is removed
/// before the epoch's is created, so no step leaves two segments with
/// nothing between them.
#[test]
fn a_crash_at_each_step_of_an_epoch_over_an_empty_segment_reopens() {
    let start = LogStart {
        index: Index::new(5),
        offset: 5,
    };
    let epoch = EpochStart {
        after: start,
        first: LogStart {
            index: Index::new(9),
            offset: 9,
        },
        lost_end: None,
    };
    let open =
        |dir: &Path| FrameLog::open(dir, LABEL, config(), start, Some(Index::new(8)), &[epoch]);
    for stop in 0..3 {
        let dir = new_dir();
        let mut log = open(dir.path()).expect("open");
        crate::disk_log::crash_point::watch(dir.path(), Some(stop));
        let crashed = append_from(&mut log, &history(9, 10), 9).is_err();
        crate::disk_log::crash_point::unwatch(dir.path());
        assert_eq!(crashed, stop < 2, "step {stop}");
        drop(log);

        let mut log = open(dir.path()).unwrap_or_else(|err| panic!("step {stop}: {err}"));
        if crashed {
            append_from(&mut log, &history(9, 10), 9)
                .unwrap_or_else(|err| panic!("step {stop}: the epoch starts after it: {err}"));
        }
        assert_eq!(bases(&log, 9), vec![(9, 9), (10, 10)], "step {stop}");
    }
}

/// **A power cut between the epoch's segment and its first frame** leaves
/// the epoch's segment empty past the base. The open takes it, and the
/// next entry is the epoch's first.
#[test]
fn an_epoch_segment_with_no_frame_reopens_at_the_epoch() {
    let dir = new_dir();
    drop(filled(dir.path(), BASE_END));
    let mut log = FrameLog::open(dir.path(), LABEL, config(), START, None, &[EPOCH]).expect("open");
    log.open_epoch(EPOCH, EPOCH.first.index.prev().expect("past zero"))
        .expect("the epoch's segment");
    assert_eq!(log.next_index(), Index::new(20));
    drop(log);

    let mut log = open_epoch(dir.path()).expect("reopen");
    assert_eq!((log.next_index(), log.next_offset()), (Index::new(20), 20));
    assert_eq!(
        log.read_held(Index::new(1), Index::new(20))
            .expect("base")
            .len() as u64,
        BASE_END
    );
    append_from(&mut log, &history(20, 21), 20).expect("the epoch's first entry");
    drop(log);
    let log = open_epoch(dir.path()).expect("reopen");
    assert_eq!(bases(&log, 20), vec![(20, 20), (21, 21)]);
}

/// An epoch is started only where the log ends and with the purged id
/// just before it.
#[test]
fn an_epoch_is_opened_only_at_the_logs_end_after_its_purged_id() {
    let dir = new_dir();
    drop(filled(dir.path(), BASE_END - 1));
    let mut log = FrameLog::open(dir.path(), LABEL, config(), START, None, &[EPOCH]).expect("open");
    log.open_epoch(EPOCH, Index::new(19))
        .expect_err("the log ends short of the epoch's base");
    drop(log);
    let dir = new_dir();
    drop(filled(dir.path(), BASE_END));
    let mut log = FrameLog::open(dir.path(), LABEL, config(), START, None, &[EPOCH]).expect("open");
    log.open_epoch(EPOCH, Index::new(18))
        .expect_err("a purged id not just before the epoch");
    assert_eq!(log.next_index(), Index::new(BASE_END + 1));
}

/// **A truncation inside the epoch keeps the base and the epoch's start.**
/// One that reaches below the epoch's start, into the base under the purged
/// id, is refused and changes nothing.
#[test]
fn a_truncation_across_the_epoch_boundary() {
    let dir = new_dir();
    let mut log = started(dir.path());
    append_from(&mut log, &history(20, 24), 20).expect("append");

    log.truncate_after(Some(Index::new(21)))
        .expect("inside the epoch");
    assert_eq!(log.next_index(), Index::new(22));
    log.truncate_after(Some(Index::new(BASE_END - 2)))
        .expect_err("into the base below the purged id");
    log.truncate_after(Some(Index::new(BASE_END)))
        .expect_err("the base's last entry, below the purged id");
    assert_eq!(log.next_index(), Index::new(22));
    drop(log);

    let mut log = open_epoch(dir.path()).expect("reopen");
    assert_eq!(bases(&log, 20), vec![(20, 20), (21, 21)]);
    assert_eq!(
        log.read_held(Index::new(1), Index::new(20))
            .expect("base")
            .len() as u64,
        BASE_END
    );
    // `None` cuts back to the first index, the epoch's start, as naming
    // the purged id does.
    log.truncate_after(None).expect("to the start");
    assert_eq!(log.next_index(), Index::new(BASE_END + 1));
    append_from(&mut log, &history(20, 20), 20).expect("the epoch starts again");
}

/// **The epoch's start matches exactly, offset included.** An epoch named
/// at offset 21 takes a first entry at 21 and refuses one at 20, and an
/// open refuses an epoch segment whose base is not the named one.
#[test]
fn an_epoch_start_matches_its_offset_exactly() {
    let shifted = EpochStart {
        first: LogStart {
            index: Index::new(20),
            offset: 21,
        },
        ..EPOCH
    };
    let dir = new_dir();
    drop(filled(dir.path(), BASE_END));
    let mut log = FrameLog::open(
        dir.path(),
        LABEL,
        config(),
        START,
        Some(Index::new(19)),
        &[shifted],
    )
    .expect("open");
    append_from(&mut log, &history(20, 20), 20).expect_err("the offset the epoch does not name");
    append_from(&mut log, &history(20, 20), 21).expect("the named offset");
    drop(log);

    FrameLog::open(
        dir.path(),
        LABEL,
        config(),
        START,
        Some(Index::new(19)),
        &[shifted],
    )
    .expect("reopen");
    let err = FrameLog::open(
        dir.path(),
        LABEL,
        config(),
        START,
        Some(Index::new(19)),
        &[EPOCH],
    )
    .expect_err("an epoch segment off the named offset");
    assert!(matches!(err, StorageError::Corruption(_)), "{err:?}");
}

/// **An offset is found by index across an epoch whose offsets jump less
/// than its indexes**, from memory while the log is open and from disk
/// after a reopen, where memory keeps only the tail.
#[test]
fn offsets_are_exact_across_an_uneven_epoch_jump() {
    let dir = new_dir();
    drop(filled(dir.path(), BASE_END));
    let uneven = EpochStart {
        after: EPOCH.after,
        first: LogStart {
            index: Index::new(20),
            offset: 12,
        },
        lost_end: None,
    };
    let open = || {
        FrameLog::open(
            dir.path(),
            LABEL,
            config(),
            uneven.first,
            Some(Index::new(19)),
            &[uneven],
        )
    };
    let mut log = open().expect("open");
    append_from(&mut log, &history(20, 24), 12).expect("append");
    let expected = |log: &FrameLog| {
        for index in 1..=BASE_END {
            assert_eq!(
                log.offset_at(Index::new(index)).expect("read"),
                Some(index),
                "base {index}"
            );
        }
        for index in 20..=25 {
            assert_eq!(
                log.offset_at(Index::new(index)).expect("read"),
                Some(index - 8),
                "epoch {index}"
            );
        }
        assert_eq!(log.offset_at(Index::new(26)).expect("read"), None);
    };
    expected(&log);
    drop(log);
    let mut log = open().expect("reopen");
    expected(&log);
    log.know_offsets_from(Index::new(1)).expect("learn");
    expected(&log);
}
