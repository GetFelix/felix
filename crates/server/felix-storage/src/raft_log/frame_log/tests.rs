use crate::log::Index;
use std::path::{Path, PathBuf};

use tempfile::{TempDir, tempdir};

use super::*;
use crate::raft_log::entry_frame::{entry_from_frame, frame_from_entry};
use crate::raft_log::tests::{Codec, TestEntry, Types, blank, membership, normal};
use crate::segment::frame::FRAME_SEGMENT_HEADER_LEN;

fn segment_header(first_index: u64, base_offset: u64) -> Vec<u8> {
    FrameSegmentHeader {
        seal: None,
        switched: false,
        base_offset,
        first_index: Index::new(first_index),
        created_at_micros: 0,
    }
    .encode()
}

const LABEL: &str = "t/ns/raft/0";

/// Small segments, so a log of a dozen entries spans several.
pub(super) fn config() -> FrameLogConfig {
    FrameLogConfig {
        segment_bytes: FRAME_SEGMENT_HEADER_LEN + 150,
        index_spacing_bytes: 48,
        preallocate: false,
        repair_checksum_tail: false,
        verify_all: false,
        keys: None,
    }
}

pub(super) const START: LogStart = LogStart {
    index: Index::new(1),
    offset: 1,
};

fn open(dir: &Path, purged: Option<u64>) -> Result<FrameLog> {
    FrameLog::open(dir, LABEL, config(), START, purged.map(Index::new), &[])
}

fn open_at(dir: &Path, purged: Option<u64>, start: LogStart) -> Result<FrameLog> {
    FrameLog::open(dir, LABEL, config(), start, purged.map(Index::new), &[])
}

/// A segment at `first` as a crash during its creation leaves it.
fn unfinished_segment(dir: &Path, first: u64, bytes: &[u8]) {
    std::fs::write(segment_path(dir, Index::new(first)), bytes).expect("write");
}

/// Append `entries`, each at the base offset the log derives, as a leader
/// and a follower both do.
fn append(log: &mut FrameLog, entries: &[TestEntry]) -> Result<()> {
    let mut frames = Vec::new();
    let mut offset = log.next_offset();
    for entry in entries {
        let frame =
            frame_from_entry::<Types, Codec>(&Codec, entry, offset, false, 7).expect("frame");
        offset = offset_after(frame.base_offset, frame.count(), false).expect("offset");
        frames.push(frame);
    }
    log.append(&frames)
}

fn entries(log: &FrameLog, from: u64, until: u64) -> Vec<TestEntry> {
    log.read_range(Index::new(from), Index::new(until))
        .expect("read")
        .into_iter()
        .map(|frame| {
            entry_from_frame::<Types, Codec>(&Codec, frame, Index::new(from)).expect("entry")
        })
        .collect()
}

/// `(index, base_offset)` of every entry the log holds from `from`.
fn bases(log: &FrameLog, from: u64) -> Vec<(u64, u64)> {
    log.read_range(Index::new(from), Index::new(u64::MAX))
        .expect("read")
        .iter()
        .map(|frame| (frame.index.get(), frame.base_offset))
        .collect()
}

/// Blanks, membership, trims and commands across terms: every kind of
/// entry a Raft log writes while a publish is an entry per record.
fn history(from: u64, to: u64) -> Vec<TestEntry> {
    (from..=to)
        .map(|index| match index % 5 {
            0 => blank(index / 5 + 1, index),
            1 => membership(index / 5 + 1, index),
            2 => normal(index / 5 + 1, index, &format!("trim:{}", index / 2)),
            _ => normal(index / 5 + 1, index, &format!("record {index}")),
        })
        .collect()
}

fn segment_files(dir: &Path) -> Vec<u64> {
    segment_firsts(dir)
        .expect("list")
        .into_iter()
        .map(Index::get)
        .collect()
}

/// Drop the last `bytes` of a segment file, as a write a crash did not
/// finish.
fn cut_file(path: &Path, bytes: u64) {
    let len = std::fs::metadata(path).expect("meta").len();
    let file = std::fs::OpenOptions::new()
        .write(true)
        .open(path)
        .expect("open");
    file.set_len(len - bytes).expect("cut");
}

fn new_dir() -> TempDir {
    tempdir().expect("dir")
}

pub(super) fn filled(dir: &Path, to: u64) -> FrameLog {
    let mut log = open(dir, None).expect("open");
    append(&mut log, &history(1, to)).expect("append");
    log
}

/// Append `entries` as a frame store does, so a roll leaves its seal
/// pending, one at a time until one does. Returns the new segment's first
/// index.
fn roll_pending(log: &mut FrameLog, entries: &[TestEntry]) -> u64 {
    for entry in entries {
        let frame = frame_from_entry::<Types, Codec>(&Codec, entry, log.next_offset(), false, 7)
            .expect("frame");
        assert_eq!(
            log.append_until_sealed(std::slice::from_ref(&frame))
                .expect("append"),
            Wrote::All
        );
        if log.sealing().is_some() {
            return log.next_index().get() - 1;
        }
    }
    panic!("no roll in {} entries", entries.len());
}

fn provisional_files(dir: &std::path::Path) -> Vec<String> {
    crate::fs::read_dir(dir)
        .expect("list")
        .map(|entry| {
            entry
                .expect("entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.starts_with("pending-"))
        .collect()
}

#[test]
fn entries_round_trip_and_reopen_the_same() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    let written = history(1, 20);
    assert!(segment_files(dir.path()).len() > 2, "the log rolled");
    assert_eq!(entries(&log, 1, 21), written);
    assert_eq!(entries(&log, 7, 9), written[6..8].to_vec());
    log.sync().expect("sync");
    drop(log);

    let log = open(dir.path(), None).expect("reopen");
    assert_eq!(entries(&log, 1, 21), written);
    assert_eq!((log.next_index(), log.next_offset()), (Index::new(21), 21));
    let last = LastEntry {
        index: Index::new(20),
        generation: 6,
    };
    assert_eq!(log.last(), Some(last));
}

#[test]
fn every_entry_takes_one_offset_so_offsets_equal_indexes() {
    let dir = new_dir();
    let log = filled(dir.path(), 20);
    let expected: Vec<(u64, u64)> = (1..=20).map(|i| (i, i)).collect();
    assert_eq!(bases(&log, 1), expected);
    // A read by offset passes over entries that hold no record: blanks,
    // membership and trims.
    let read = log.read_from_offset(5, u64::MAX).expect("read");
    let indexes: Vec<u64> = read.iter().map(|frame| frame.index.get()).collect();
    assert_eq!(indexes, vec![8, 9, 13, 14, 18, 19]);
    assert!(
        read.iter()
            .all(|frame| frame.base_offset == frame.index.get())
    );
}

#[test]
fn a_frame_stamped_off_the_derived_base_is_refused() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 3);
    for stamped in [3, 5] {
        let frame = frame_from_entry::<Types, Codec>(&Codec, &normal(1, 4, "x"), stamped, false, 7)
            .expect("frame");
        let err = log.append(&[frame]).expect_err("refused");
        assert!(err.to_string().contains("derives 4"), "{err}");
    }
    assert_eq!(log.next_index(), Index::new(4));
}

#[test]
fn a_follower_and_its_leader_agree_on_offsets() {
    let leader_dir = new_dir();
    let follower_dir = new_dir();
    let mut leader = filled(leader_dir.path(), 9);
    let mut follower = filled(follower_dir.path(), 9);
    // The follower took entries from a leader whose term lost; the winner
    // gives their indexes and offsets out again.
    let lost = [normal(2, 10, "lost"), normal(2, 11, "lost")];
    append(&mut follower, &lost).expect("lost");
    let won = [blank(3, 10), membership(3, 11), normal(3, 12, "won")];
    append(&mut leader, &won).expect("leader");

    follower
        .truncate_after(Some(Index::new(9)))
        .expect("truncate");
    append(&mut follower, &won).expect("follower");
    follower.sync().expect("sync");
    drop(follower);
    let follower = open(follower_dir.path(), None).expect("reopen");
    assert_eq!(bases(&leader, 1), bases(&follower, 1));
    assert_eq!(entries(&leader, 1, 13), entries(&follower, 1, 13));
}

#[test]
fn truncation_at_and_inside_segments_survives_a_reopen() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    let firsts = segment_files(dir.path());
    // At a segment's first entry, just before it, inside a segment, and
    // everything.
    for kept in [
        Some(firsts[2]),
        Some(firsts[2] - 1),
        Some(firsts[1] + 1),
        None,
    ] {
        log.truncate_after(kept.map(Index::new)).expect("truncate");
        let next = kept.map_or(1, |kept| kept + 1);
        assert_eq!(
            (log.next_index(), log.next_offset()),
            (Index::new(next), next)
        );
        let left = firsts.iter().filter(|&&first| first < next.max(2)).count();
        assert_eq!(segment_files(dir.path()).len(), left, "after {kept:?}");
        assert_eq!(log.synced(), kept.map(Index::new));
        drop(log);
        log = open(dir.path(), None).expect("reopen");
        assert_eq!(log.next_index(), Index::new(next));
        assert_eq!(entries(&log, 1, 21), history(1, next - 1));
        // The cut leaves room for the entries that replace it.
        append(&mut log, &history(next, 20)).expect("append again");
    }
}

#[test]
fn truncation_below_the_first_index_is_refused() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.purge_through(Index::new(5)).expect("purge");
    log.truncate_after(Some(Index::new(4)))
        .expect_err("below the purged id");
    // Naming the purged id cuts every entry.
    log.truncate_after(Some(Index::new(5)))
        .expect("at the purged id");
    assert_eq!(log.next_index(), Index::new(6));
    assert_eq!(log.last(), None);
}

#[test]
fn a_purge_removes_whole_segments_and_hides_the_rest() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    let firsts = segment_files(dir.path());
    // Inside the second segment: the first goes, the second stays and its
    // entries at or below the purge are not read.
    let purge = firsts[1] + 1;
    log.purge_through(Index::new(purge)).expect("purge");
    assert_eq!(segment_files(dir.path()), firsts[1..]);
    assert_eq!(log.first_index(), Index::new(purge + 1));
    assert!(matches!(
        log.read_range(Index::new(purge), Index::new(purge + 1)),
        Err(StorageError::Trimmed { .. })
    ));
    let read = log.read_from_offset(0, u64::MAX).expect("read");
    assert!(read.iter().all(|frame| frame.index > Index::new(purge)));
    // At a segment boundary: the segment that ends there goes too.
    log.purge_through(Index::new(firsts[2] - 1)).expect("purge");
    assert_eq!(segment_files(dir.path()), firsts[2..]);
    log.sync().expect("sync");
    drop(log);

    let log = open(dir.path(), Some(firsts[2] - 1)).expect("reopen");
    assert_eq!(log.first_index(), Index::new(firsts[2]));
    assert_eq!(entries(&log, firsts[2], 21), history(firsts[2], 20));
}

#[test]
fn an_open_finishes_a_purge_a_crash_interrupted() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    let firsts = segment_files(dir.path());
    drop(log);
    // The purged id reached disk; no segment was removed.
    let log = open(dir.path(), Some(firsts[2])).expect("reopen");
    assert_eq!(segment_files(dir.path()), firsts[2..]);
    assert_eq!(log.first_index(), Index::new(firsts[2] + 1));
}

#[test]
fn a_purge_past_the_end_restarts_at_the_snapshot() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 8);
    // A snapshot through index 30, whose next offset is 31.
    log.purge_through(Index::new(30)).expect("purge");
    assert_eq!(log.last(), None);
    let below = LogStart {
        index: Index::new(31),
        offset: 8,
    };
    log.restart_at(below, false)
        .expect_err("an offset the log gave out");
    let early = LogStart {
        index: Index::new(30),
        offset: 31,
    };
    log.restart_at(early, false)
        .expect_err("not the entry after the purged id");
    let start = LogStart {
        index: Index::new(31),
        offset: 31,
    };
    log.restart_at(start, false).expect("restart");
    assert_eq!(segment_files(dir.path()), vec![31]);
    append(&mut log, &history(31, 33)).expect("append");
    assert_eq!(bases(&log, 31), vec![(31, 31), (32, 32), (33, 33)]);
    log.sync().expect("sync");
    drop(log);

    let log = open(dir.path(), Some(30)).expect("reopen");
    assert_eq!((log.next_index(), log.next_offset()), (Index::new(34), 34));
    assert_eq!(entries(&log, 31, 34), history(31, 33));
}

#[test]
fn a_crash_between_a_restart_and_its_removals_leaves_only_the_restart() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    drop(log);
    // The new segment is on disk, the old ones are not yet removed.
    let start = LogStart {
        index: Index::new(41),
        offset: 41,
    };
    create_segment(dir.path(), &config(), start, false).expect("create");

    let log = open(dir.path(), Some(40)).expect("reopen");
    assert_eq!(segment_files(dir.path()), vec![41]);
    assert_eq!((log.next_index(), log.next_offset()), (Index::new(41), 41));
}

#[test]
fn an_open_restarts_a_log_whose_purge_passed_its_end() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 30);
    log.sync().expect("sync");
    // The snapshot through 50 is installed and purged, and the power goes
    // before the restart.
    log.purge_through(Index::new(50)).expect("purge");
    drop(log);
    let start = LogStart {
        index: Index::new(51),
        offset: 51,
    };
    open(dir.path(), Some(50)).expect_err("no snapshot to restart at");
    let mut log = open_at(dir.path(), Some(50), start).expect("reopen");
    assert_eq!((log.next_index(), log.next_offset()), (Index::new(51), 51));
    assert_eq!(segment_files(dir.path()), vec![51]);
    append(&mut log, &history(51, 52)).expect("the next entry");
}

#[test]
fn a_newest_segment_whose_creation_never_finished_is_removed() {
    let short = segment_header(0, 0);
    for bytes in [&[][..], &short[..10], &[0u8; 36][..]] {
        let dir = new_dir();
        let mut log = filled(dir.path(), 20);
        log.sync().expect("sync");
        let next = log.next_index();
        drop(log);
        unfinished_segment(dir.path(), next.get(), bytes);

        let mut log = open(dir.path(), None).expect("reopen");
        assert!(!segment_path(dir.path(), next).exists());
        assert_eq!((log.next_index(), log.next_offset()), (next, next.get()));
        append(&mut log, &history(next.get(), next.get() + 2)).expect("append");
    }
    // The first segment of a new log.
    let dir = new_dir();
    unfinished_segment(dir.path(), 1, &short[..10]);
    let log = open(dir.path(), None).expect("open");
    assert_eq!(log.next_index(), Index::new(1));
}

#[test]
fn an_unfinished_segment_below_the_newest_fails_the_open() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    let firsts = segment_files(dir.path());
    drop(log);
    unfinished_segment(dir.path(), firsts[1], &segment_header(0, 0)[..10]);
    open(dir.path(), None).expect_err("only the newest can be unfinished");
}

#[test]
fn a_hole_between_segments_fails_the_open() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    drop(log);
    // At the derived offset, so only the index jumps.
    let start = LogStart {
        index: Index::new(41),
        offset: 21,
    };
    create_segment(dir.path(), &config(), start, false).expect("create");
    // No purge covers the entries between them.
    let err = open(dir.path(), Some(20)).expect_err("a hole");
    assert!(matches!(err, StorageError::Corruption(_)), "{err}");
}

#[test]
fn a_segment_whose_base_is_not_derived_fails_the_open() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    let next = log.next_index();
    drop(log);
    // The next segment follows in index but would give an offset out twice.
    let start = LogStart {
        index: next,
        offset: next.get() - 1,
    };
    create_segment(dir.path(), &config(), start, false).expect("create");
    let err = open(dir.path(), None).expect_err("not derived");
    assert!(err.to_string().contains("offset out of order"), "{err}");
}

#[test]
fn a_torn_last_entry_is_dropped_whole_and_its_offsets_derived_again() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 18);
    log.sync().expect("sync");
    // Written after the sync, and cut short by a crash before the next.
    let cut = normal(9, 19, "a record that is cut");
    append(&mut log, &[cut]).expect("append");
    // It began a segment whose seal is pending, so under a provisional name.
    assert!(log.sealing().is_some());
    let path = log.active.path().to_path_buf();
    drop(log);
    cut_file(&path, 3);

    let mut log = open(dir.path(), None).expect("reopen");
    assert_eq!((log.next_index(), log.next_offset()), (Index::new(19), 19));
    assert_eq!(log.last().map(|last| last.index), Some(Index::new(18)));
    assert_eq!(entries(&log, 1, 20), history(1, 18));
    // The index goes to the entry that replaces it, at the same offset.
    append(&mut log, &[normal(10, 19, "its replacement")]).expect("append");
    assert_eq!(bases(&log, 19), vec![(19, 19)]);
}

#[test]
fn a_torn_tail_in_a_sealed_segment_fails_the_open() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    let firsts = segment_files(dir.path());
    drop(log);
    let path = segment_path(dir.path(), Index::new(firsts[0]));
    let whole = std::fs::read(&path).expect("read");
    // Cut inside its last frame, which also leaves a hole before the next
    // segment, and bytes past its last frame, which do not.
    let cut = whole[..whole.len() - 2].to_vec();
    let mut longer = whole.clone();
    longer.extend_from_slice(&[0xAB; 3]);
    for damaged in [cut, longer] {
        std::fs::write(&path, &damaged).expect("damage");
        let err = open(dir.path(), None).expect_err("sealed segments are synced whole");
        assert!(matches!(err, StorageError::Corruption(_)), "{err}");
    }
}

/// Entries wide enough that a hundred of them span several 4 KiB pages,
/// written in term `term`.
fn wide(from: u64, to: u64, term: u64) -> Vec<TestEntry> {
    (from..=to)
        .map(|index| normal(term, index, &format!("{index}:{}", "w".repeat(300))))
        .collect()
}

fn open_wide(dir: &Path, segment_bytes: u64) -> Result<FrameLog> {
    let config = FrameLogConfig {
        segment_bytes,
        ..config()
    };
    FrameLog::open(dir, LABEL, config, START, None, &[])
}

/// A log synced through entry 20 with entries to 40 written after, in one
/// segment, and where its synced bytes end.
fn synced_then_written(dir: &Path) -> (PathBuf, u64) {
    let mut log = open_wide(dir, 1 << 20).expect("open");
    append(&mut log, &wide(1, 20, 1)).expect("append");
    log.sync().expect("sync");
    let synced = log.active.size_bytes();
    append(&mut log, &wide(21, 40, 1)).expect("unsynced");
    drop(log);
    (segment_path(dir, Index::new(1)), synced)
}

#[test]
fn a_lost_page_past_the_durable_mark_is_a_torn_tail_with_frames_after_it() {
    let dir = new_dir();
    let (path, synced) = synced_then_written(dir.path());
    let mut bytes = std::fs::read(&path).expect("read");
    // A page the device never got, with whole frames after it.
    let lost = synced as usize + 100;
    bytes[lost..lost + 4096].fill(0);
    assert!(bytes[lost + 4096..].iter().any(|byte| *byte != 0));
    std::fs::write(&path, &bytes).expect("lose a page");

    let log = open_wide(dir.path(), 1 << 20).expect("a torn tail, not rot");
    let held = log.next_index().get() - 1;
    assert!((20..40).contains(&held), "{held}");
    assert_eq!(entries(&log, 1, held + 1), wide(1, held, 1));
}

#[test]
fn rot_before_the_durable_mark_fails_the_open() {
    let dir = new_dir();
    let (path, synced) = synced_then_written(dir.path());
    let mut bytes = std::fs::read(&path).expect("read");
    let at = synced as usize - 100;
    bytes[at] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("rot");

    let err = open_wide(dir.path(), 1 << 20).expect_err("synced bytes rotted");
    assert!(matches!(err, StorageError::Corruption(_)), "{err}");
}

#[test]
fn a_sealed_segment_is_checked_after_its_last_index_entry_and_on_reads() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    let firsts = segment_files(dir.path());
    drop(log);
    // Without its index a sealed segment is scanned, and its index rebuilt.
    std::fs::remove_file(index_path(dir.path(), Index::new(firsts[0]))).expect("remove");
    let log = open(dir.path(), None).expect("reopen");
    assert_eq!(entries(&log, 1, 21), history(1, 20));
    drop(log);
    assert!(index_path(dir.path(), Index::new(firsts[0])).exists());

    // Rot in a sealed segment's first frame, before its last index entry, is
    // found by the read that reaches it.
    let path = segment_path(dir.path(), Index::new(firsts[0]));
    let mut bytes = std::fs::read(&path).expect("read");
    let at = FRAME_SEGMENT_HEADER_LEN as usize + 46;
    bytes[at] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("rot");
    let log = open(dir.path(), None).expect("opens without reading it");
    let err = log
        .read_range(Index::new(1), Index::new(2))
        .expect_err("the read checks it");
    assert!(matches!(err, StorageError::Corruption(_)), "{err}");
}

/// **`verify_all` checks every sealed frame at open** and refuses the rot an
/// ordinary open leaves for the read that reaches it.
#[test]
fn verify_all_refuses_rot_in_a_sealed_segments_first_frame() {
    let dir = new_dir();
    let mut log = filled(dir.path(), 20);
    log.sync().expect("sync");
    let firsts = segment_files(dir.path());
    drop(log);
    let strict = || {
        let config = FrameLogConfig {
            verify_all: true,
            ..config()
        };
        FrameLog::open(dir.path(), LABEL, config, START, None, &[])
    };
    let log = strict().expect("a sound log opens");
    assert_eq!(entries(&log, 1, 21), history(1, 20));
    drop(log);

    let path = segment_path(dir.path(), Index::new(firsts[1]));
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[FRAME_SEGMENT_HEADER_LEN as usize + 46] ^= 0xFF;
    std::fs::write(&path, &bytes).expect("rot");
    drop(open(dir.path(), None).expect("opens without reading it"));
    let err = strict().expect_err("every frame is checked");
    assert!(matches!(err, StorageError::Corruption(_)), "{err}");
}

/// A one-record frame at `index`, at the log's derived base.
fn record_frame(index: u64) -> Frame {
    use crate::segment::frame::{FrameBody, FrameKind, FrameRecord};
    Frame {
        switched: false,
        kind: FrameKind::Data { producer: None },
        index: Index::new(index),
        generation: 2,
        base_offset: index,
        body: FrameBody::Records(vec![FrameRecord {
            timestamp_micros: 7,
            payload: bytes::Bytes::from(format!("record {index}")),
            headers: None,
            publisher: None,
        }]),
    }
}

fn read_indexes(log: &FrameLog, offset: u64, max_bytes: u64) -> Vec<u64> {
    log.read_from_offset(offset, max_bytes)
        .expect("read")
        .iter()
        .map(|frame| frame.index.get())
        .collect()
}

#[test]
fn a_read_by_offset_starts_at_the_entry_that_holds_it() {
    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    let frames: Vec<Frame> = (1..=6).map(record_frame).collect();
    log.append(&frames).expect("append");

    assert_eq!(read_indexes(&log, 0, u64::MAX), vec![1, 2, 3, 4, 5, 6]);
    assert_eq!(read_indexes(&log, 3, u64::MAX), vec![3, 4, 5, 6]);
    // A page holds at least one entry.
    assert_eq!(read_indexes(&log, 0, 1), vec![1]);
    assert_eq!(read_indexes(&log, 7, u64::MAX), Vec::<u64>::new());
}

fn is_retired(err: &StorageError, at: u64) -> bool {
    matches!(
        err,
        StorageError::Corruption(crate::Corruption {
            kind: CorruptionKind::RetiredPiece { index },
            ..
        }) if *index == at
    )
}

/// **A log whose last entry is a piece fails the open, and nothing cuts
/// it**: not the durable mark it lies past, and not
/// `repair_checksum_tail`. Dropped as a torn tail it would leave this copy
/// without a committed entry the others hold.
#[test]
fn a_retired_piece_at_the_tail_fails_the_open_and_is_not_cut() {
    let dir = new_dir();
    let (path, _) = synced_then_written(dir.path());
    let log = open_wide(dir.path(), 1 << 20).expect("open");
    let (next_index, next_offset) = (log.next_index().get(), log.next_offset());
    drop(log);
    let mut bytes = std::fs::read(&path).expect("read");
    bytes.extend_from_slice(&crate::segment::frame::tests::retired_piece(
        next_index,
        next_offset,
    ));
    std::fs::write(&path, &bytes).expect("write");

    let repairing = FrameLogConfig {
        segment_bytes: 1 << 20,
        repair_checksum_tail: true,
        keys: None,
        ..config()
    };
    let err = FrameLog::open(dir.path(), LABEL, repairing, START, None, &[]).expect_err("a piece");
    assert!(is_retired(&err, next_index), "{err}");
    assert_eq!(
        std::fs::read(&path).expect("read"),
        bytes,
        "nothing was cut"
    );
}

/// **A piece inside a log fails the open too.**
#[test]
fn a_retired_piece_inside_the_log_fails_the_open() {
    use crate::segment::frame::encode_frame;

    let dir = new_dir();
    let mut bytes = segment_header(1, 1).to_vec();
    let mut entry = |index: u64| {
        let frame = frame_from_entry::<Types, Codec>(
            &Codec,
            &normal(1, index, &format!("record {index}")),
            index,
            false,
            7,
        )
        .expect("frame");
        encode_frame(&mut bytes, &frame);
    };
    entry(1);
    entry(2);
    bytes.extend_from_slice(&crate::segment::frame::tests::retired_piece(3, 3));
    let mut after = Vec::new();
    encode_frame(
        &mut after,
        &frame_from_entry::<Types, Codec>(&Codec, &normal(1, 4, "record 4"), 4, false, 7)
            .expect("frame"),
    );
    bytes.extend_from_slice(&after);
    std::fs::write(segment_path(dir.path(), Index::new(1)), &bytes).expect("write");

    let repairing = FrameLogConfig {
        repair_checksum_tail: true,
        keys: None,
        ..config()
    };
    let err = FrameLog::open(dir.path(), LABEL, repairing, START, None, &[]).expect_err("a piece");
    assert!(is_retired(&err, 3), "{err}");
}

/// **A piece inside a sealed segment with a valid index is not decoded at
/// open, and no read steps over it**: the first read that reaches it, by
/// entry index or by offset, fails with the retired code.
#[test]
fn a_retired_piece_inside_a_sealed_segment_is_refused_by_every_read() {
    use crate::segment::frame::encode_frame;
    use crate::segment::frame::index::{FrameIndex, FrameIndexEntry};

    let dir = new_dir();
    let header = FrameSegmentHeader {
        seal: None,
        switched: false,
        base_offset: 1,
        first_index: Index::new(1),
        created_at_micros: 0,
    };
    let frame = |index: u64| {
        frame_from_entry::<Types, Codec>(
            &Codec,
            &normal(1, index, &format!("record {index}")),
            index,
            false,
            7,
        )
        .expect("frame")
    };
    let mut bytes = header.encode().to_vec();
    let mut index = FrameIndex::new(&header);
    // Index entries sit at frames 1 and 5, so the piece at 3 lies before
    // the last one and the open never walks it.
    for at in 1..=5u64 {
        if at == 1 || at == 5 {
            index.push(FrameIndexEntry {
                index: Index::new(at),
                base_offset: at,
                position: bytes.len() as u64,
            });
        }
        if at == 3 {
            bytes.extend_from_slice(&crate::segment::frame::tests::retired_piece(at, at));
        } else {
            encode_frame(&mut bytes, &frame(at));
        }
    }
    std::fs::write(segment_path(dir.path(), Index::new(1)), &bytes).expect("write");
    index
        .persist(&index_path(dir.path(), Index::new(1)), &header)
        .expect("index");

    let mut next = segment_header(6, 6).to_vec();
    encode_frame(&mut next, &frame(6));
    std::fs::write(segment_path(dir.path(), Index::new(6)), &next).expect("write");

    let log = open(dir.path(), None).expect("a sealed segment is not walked at open");
    for (from, until) in [(1, 7), (2, 7), (4, 7)] {
        let err = log
            .read_range(Index::new(from), Index::new(until))
            .expect_err("a read across the piece");
        assert!(is_retired(&err, 3), "{from}..{until}: {err}");
    }
    for offset in [0, 1, 4] {
        let err = log
            .read_from_offset(offset, u64::MAX)
            .expect_err("a read across the piece");
        assert!(is_retired(&err, 3), "offset {offset}: {err}");
    }
}

#[test]
fn a_sync_covers_what_was_appended_before_it() {
    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    assert_eq!(log.synced(), None);
    append(&mut log, &history(1, 4)).expect("append");
    assert_eq!(log.synced(), None, "written, not synced");
    log.sync().expect("sync");
    assert_eq!(log.synced(), Some(Index::new(4)));
    append(&mut log, &history(5, 20)).expect("append");
    assert_eq!(log.synced(), Some(Index::new(4)));
    log.sync().expect("sync");
    assert_eq!(log.synced(), Some(Index::new(20)));
    log.truncate_after(Some(Index::new(10))).expect("truncate");
    assert_eq!(log.synced(), Some(Index::new(10)));
}

/// The provisional segment a roll left, as a path.
fn provisional_segment(dir: &Path) -> std::path::PathBuf {
    let names: Vec<String> = provisional_files(dir)
        .into_iter()
        .filter(|name| parse_provisional_file_name(name).is_some_and(|(_, segment)| segment))
        .collect();
    assert_eq!(names.len(), 1, "{names:?}");
    dir.join(&names[0])
}

/// **A process crash keeps a provisional segment that follows the newest.**
/// The seal never finished, but the page cache holds N whole.
#[test]
fn a_crash_with_a_seal_pending_keeps_the_new_segment() {
    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    append(&mut log, &history(1, 3)).expect("append");
    let last = roll_pending(&mut log, &history(4, 40));
    drop(log);

    let log = open(dir.path(), None).expect("reopen");
    assert_eq!(log.next_index(), Index::new(last + 1));
    assert_eq!(entries(&log, 1, last + 1), history(1, last));
}

/// **The flushes that make appends durable are segment flushes**, as a
/// record segment's are, so a test fault aimed at segment flushes
/// (`fsync_to=segments`) takes them: the sealed segment's, the active
/// one's, and a sync of the log itself.
#[test]
fn appends_are_made_durable_by_segment_flushes() {
    use crate::io::{IoSite, SYNC_SITES};
    let take = || SYNC_SITES.with(|sites| std::mem::take(&mut *sites.borrow_mut()));
    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    append(&mut log, &history(1, 3)).expect("append");
    roll_pending(&mut log, &history(4, 40));
    let point = log.sync_point().expect("point");
    assert!(point.seal().is_some(), "no seal pending");
    take();
    point.sync_sealed().expect("sync the sealed segment");
    assert_eq!(take(), [IoSite::Segment]);
    point.sync().expect("sync the active segment");
    assert_eq!(take(), [IoSite::Segment]);
    log.sync().expect("sync");
    assert!(
        take().contains(&IoSite::Segment),
        "a sync of the log made no segment flush"
    );
}

/// **A provisional segment the open cannot read stays, and the open fails.**
/// Taking it for headerless would remove the entries it holds.
#[cfg(unix)]
#[test]
fn an_unreadable_provisional_segment_fails_the_open_and_stays() {
    use std::os::unix::fs::PermissionsExt;

    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    append(&mut log, &history(1, 3)).expect("append");
    let last = roll_pending(&mut log, &history(4, 40));
    drop(log);
    let pending = provisional_segment(dir.path());
    let mode = |mode| {
        std::fs::set_permissions(&pending, std::fs::Permissions::from_mode(mode)).expect("chmod")
    };
    mode(0o000);
    if std::fs::read(&pending).is_ok() {
        // Root reads it anyway: there is no read error to test.
        mode(0o644);
        return;
    }

    let refused = open(dir.path(), None);
    assert!(pending.exists(), "the open removed what it could not read");
    assert!(refused.is_err(), "the open went on without the segment");
    mode(0o644);
    let log = open(dir.path(), None).expect("reopen");
    assert_eq!(log.next_index(), Index::new(last + 1));
}

/// **A provisional file removed after the listing is no error.** A closed
/// store's spare build removes its file once it finishes, which can be
/// while the next open settles the directory.
#[test]
fn a_provisional_file_gone_before_its_read_is_skipped() {
    let dir = new_dir();
    let gone = dir.path().join(provisional_file_name(7));
    assert!(matches!(provisional_header(&gone), Ok(None)));
}

/// **A crash inside a restart's segment create leaves the old log whole.**
/// The provisional segment is judged against the newest segment that holds
/// frames, not the headerless one the restart was creating.
#[test]
fn a_crash_creating_a_restart_segment_keeps_a_pending_seal() {
    let dir = new_dir();
    let mut log = open(dir.path(), None).expect("open");
    append(&mut log, &history(1, 3)).expect("append");
    let last = roll_pending(&mut log, &history(4, 40));
    drop(log);
    // `restart_at` crashed in `create_segment`, the header half written.
    unfinished_segment(
        dir.path(),
        last + 100,
        &segment_header(last + 100, last + 100)[..10],
    );

    let log = open(dir.path(), None).expect("reopen");
    assert_eq!(
        log.next_index(),
        Index::new(last + 1),
        "the pending segment was lost"
    );
    assert_eq!(entries(&log, 1, last + 1), history(1, last));
}

#[cfg(feature = "sim")]
mod crash_points;

mod epoch_start;
mod offset_rule;
pub(super) mod sealed;
