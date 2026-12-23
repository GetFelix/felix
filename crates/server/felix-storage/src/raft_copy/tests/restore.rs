//! Cutting a Raft copy back to a backup point.

use crate::log::{Index, Offset};
use openraft::RaftLogReader;
use openraft::storage::RaftLogStorage;
use tempfile::TempDir;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use super::*;
use crate::disk_log::engine_marker;
use crate::raft_log::RaftLog;
use crate::raft_log::snapshot::{self, SnapshotId, StoredSnapshot};
use crate::raft_log::tests::writes::{append_flushed, vote};
use crate::raft_log::tests::{Codec, Types, log_id, normal};

mod usable;

const SPACING: u64 = 4096;

/// The broker's own config, which is not a Raft log's: the cut must make it
/// one, or the saved commit names no term and a re-form vouches for nothing.
fn broker_config() -> LogConfig {
    LogConfig {
        raft_log: false,
        ..config()
    }
}

/// The files in `dir` and their bytes.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return BTreeMap::new();
    };
    entries
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.is_file())
        .map(|path| (path.clone(), std::fs::read(path).expect("read")))
        .collect()
}

/// [`restore_as_found`] for a log a test wrote with no copy file, which every
/// member's directory has.
async fn restore_copy(
    root: &Path,
    dir: &Path,
    label: &str,
    point: Offset,
    term: Option<u64>,
    config: LogConfig,
    ends: Option<crate::raft_log::SnapshotEnd>,
) -> crate::Result<()> {
    if holds_log_without_copy(dir).expect("read") {
        name_copy(dir);
    }
    restore_as_found(root, dir, label, point, term, config, ends).await
}

fn name_copy(dir: &Path) {
    let copy = CopyFile {
        copy: 7,
        // Not the id of the root a restored copy opens under.
        minted: StorageId::from_bytes([9; 16]),
    };
    copy_file::store(dir, &copy).expect("copy file");
}

/// [`super::restore_copy`], checking first that [`check_copy`] gives the same
/// verdict and changes nothing.
async fn restore_as_found(
    root: &Path,
    dir: &Path,
    label: &str,
    point: Offset,
    term: Option<u64>,
    config: LogConfig,
    ends: Option<crate::raft_log::SnapshotEnd>,
) -> crate::Result<()> {
    let before = files(dir);
    let checked = check_copy(dir, label, point, term, &config, ends);
    assert_eq!(files(dir), before, "the check changed the copy");
    let restored = super::restore_copy(root, dir, label, point, term, config, ends).await;
    assert_eq!(
        checked.is_ok(),
        restored.is_ok(),
        "checked as {checked:?}, restored as {restored:?}"
    );
    if restored.is_ok() {
        assert_a_member_opens(&before, dir, ends).await;
    }
    restored
}

/// Open a clone of the cut copy as a broker does, which moves it aside for a
/// new copy id since a restore gives the root a new storage id. Then open what
/// it moved, the base a re-form reads, and read what openraft reads at start:
/// every entry above the purged id, and every one above the snapshot. `before`
/// is the copy as the check saw it.
async fn assert_a_member_opens(
    before: &BTreeMap<PathBuf, Vec<u8>>,
    cut: &Path,
    ends: Option<crate::raft_log::SnapshotEnd>,
) {
    let root = Root::new();
    let dir = root.shard_dir();
    std::fs::create_dir_all(&dir).expect("dir");
    for (path, bytes) in files(cut) {
        std::fs::write(dir.join(path.file_name().expect("name")), bytes).expect("write");
    }
    let names = || before.keys().collect::<Vec<_>>();
    // What a broker reads before it opens the copy.
    engine_marker::claim_for_raft(&dir, SHARD).expect("claim");
    assert!(
        !holds_log_without_copy(&dir).expect("read"),
        "{:?}",
        names()
    );
    stopped(&dir).expect("the stop marker");
    LocalRecord.load(&dir).expect("the plan");
    let opened = root
        .open()
        .open_copy(SHARD, &dir, SHARD, config())
        .await
        .expect("a broker opens it");
    let kept = opened.rotation.expect("another root's copy").kept;
    opened.log.close().await.expect("close");
    let Some(dir) = kept else {
        assert!(
            !files(cut).keys().any(|path| is_segment(path)),
            "{:?}",
            names()
        );
        return;
    };
    let log = super::frame_open(&dir, "t/ns/raft/0").expect("open");
    let raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let snapshots = match ends {
        Some(ends) => crate::raft_log::SnapshotStore::open_reading_ends(&dir, ends),
        None => crate::raft_log::SnapshotStore::open(&dir),
    }
    .expect("snapshots");
    raft.start_after_snapshot(&snapshots).await.expect("start");
    raft.purge_within(&snapshots)
        .expect("purged past the snapshot");
    let state = raft.log_state().await.expect("state");
    let next = |index: Option<u64>| index.map_or(0, |index| index + 1);
    let end = next(state.last_log_id.map(|id| id.index));
    let covered = snapshots.covers().map(|id| id.index.get());
    let purged = state.last_purged_log_id.map(|id| id.index);
    for from in [next(purged), next(covered)] {
        let held = raft
            .reader()
            .try_get_log_entries(from..end)
            .await
            .expect("read");
        assert_eq!(
            held.len() as u64,
            end.saturating_sub(from),
            "entries {from}..{end} of {:?}",
            names()
        );
    }
    raft.frame_store().close().await.expect("close");
}

/// Whether `path` is a segment under its live name.
fn is_segment(path: &Path) -> bool {
    let name = path.file_name().expect("name").to_string_lossy();
    name.ends_with(".frames") && !name.starts_with("pending-")
}

/// A copy holding entries 0..=9 of term 1, all committed.
async fn committed_copy() -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let entries: Vec<_> = (0..10).map(|index| normal(1, index, "e")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(1, 9))).await.expect("save");
    raft.frame_store().close().await.expect("close");
    dir
}

/// **A copy cut to a point ends there and vouches for exactly the entries
/// below it**, which is what a re-form at that point reads; a second run
/// changes nothing.
#[tokio::test]
async fn a_cut_copy_vouches_for_exactly_the_entries_below_the_point() {
    let dir = committed_copy().await;
    for _ in 0..2 {
        restore_copy(
            dir.path(),
            dir.path(),
            "t/ns/raft/0",
            6,
            None,
            broker_config(),
            None,
        )
        .await
        .expect("restore");
        let kept = read_kept(dir.path(), SPACING).expect("read");
        assert_eq!((kept.last, kept.committed), (Some(5), Some(5)));
    }
}

/// **A snapshot past the point refuses the cut, and nothing is written**:
/// the state as of the point is not in the copy any more.
#[tokio::test]
async fn a_snapshot_past_the_point_refuses_the_cut() {
    let dir = committed_copy().await;
    let stored = StoredSnapshot {
        last: Some(SnapshotId {
            term: 1,
            index: Index::new(7),
        }),
        meta: bytes::Bytes::new(),
        data: bytes::Bytes::new(),
    };
    snapshot::store_in(dir.path(), None, &stored).expect("store");
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        None,
        broker_config(),
        None,
    )
    .await
    .expect_err("refused");
    assert!(err.to_string().contains("snapshot covers index 7"), "{err}");
    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!((kept.last, kept.committed), (Some(9), Some(9)));

    // One at or below the point's last entry is fine.
    let below = StoredSnapshot {
        last: Some(SnapshotId {
            term: 1,
            index: Index::new(5),
        }),
        ..stored
    };
    snapshot::store_in(dir.path(), None, &below).expect("store");
    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        None,
        broker_config(),
        None,
    )
    .await
    .expect("restore");
}

/// **A copy that re-formed after the point refuses the cut.**
#[tokio::test]
async fn a_copy_re_formed_past_the_point_refuses_the_cut() {
    let dir = committed_copy().await;
    let file = epoch_file::EpochFile {
        incarnation: 0,
        bases: vec![EpochBase {
            base_last: Some(epoch_file::EpochLogId {
                index: 5,
                epoch: 0,
                term: 1,
            }),
            first_index: 6,
            first_offset: None,
            lost_end: None,
        }],
    };
    epoch_file::store(dir.path(), &file).expect("store");
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        None,
        broker_config(),
        None,
    )
    .await
    .expect_err("refused");
    assert!(err.to_string().contains("re-formed at index 6"), "{err}");
}

/// A copy holding entries 0..=9 of term 1, saved as committed only through
/// index 3: a follower's view, or a leader whose commit save is behind.
async fn lagging_copy() -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let entries: Vec<_> = (0..10).map(|index| normal(1, index, "e")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(1, 3))).await.expect("save");
    raft.frame_store().close().await.expect("close");
    dir
}

/// **A point above the copy's saved commit is planned at the point**: the
/// leader acknowledged entries 4..=7 before its commit was saved, the cut
/// saves them as committed, and a re-form vouches for exactly them.
#[tokio::test]
async fn a_point_above_the_saved_commit_plans_at_the_point() {
    let dir = lagging_copy().await;
    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        8,
        Some(1),
        broker_config(),
        None,
    )
    .await
    .expect("restore");
    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!((kept.last, kept.committed), (Some(7), Some(7)));

    let rec = GroupRecord {
        incarnation: 0,
        bases: Vec::new(),
        floor: None,
        offset_floor: None,
        placed: Some(["a", "b", "c"].into_iter().collect()),
        dead: BTreeSet::new(),
        seed: Some(["a", "b", "c"].into_iter().map(|b| (b, 1)).collect()),
        ordered: Some(Vec::new()),
        restore: Some(RestoreAt {
            end: 8,
            gap: DEFAULT_OFFSET_GAP,
            planned_at_millis: 0,
        }),
        next_offset: None,
        offsets: false,
    };
    let empty = |name: &str| CopyRead {
        path: PathBuf::from(name),
        copy: Some(1),
        ..read_copy(&dir.path().join("none"), SPACING, &BTreeSet::new()).expect("read")
    };
    let report = |copies: BrokerCopies| BrokerReport {
        leads: false,
        names: BTreeSet::new(),
        memberships: Some(Vec::new()),
        copies,
    };
    let reports = |cut: CopyRead| -> BTreeMap<_, _> {
        [
            (
                "a",
                report(BrokerCopies {
                    current: empty("a"),
                    kept: vec![cut],
                }),
            ),
            (
                "b",
                report(BrokerCopies {
                    current: empty("b"),
                    kept: Vec::new(),
                }),
            ),
            (
                "c",
                report(BrokerCopies {
                    current: empty("c"),
                    kept: Vec::new(),
                }),
            ),
        ]
        .into_iter()
        .collect()
    };
    let probe_reports = reports(empty("a"));
    let probes = probes(&rec, &probe_reports);
    let mut cut = read_copy(dir.path(), SPACING, &probes).expect("read");
    cut.copy = Some(1);
    cut.rotated_by = Some(RotatedBy::Restore);
    // The leader's own vote, which the copy keeps.
    cut.vote = Some(1);
    let plan = plan_reform(&rec, &reports(cut)).expect("a plan at the point");
    assert_eq!(plan.base_last.map(|last| last.index), Some(7));
}

/// **A copy whose entry below the point is of another term refuses the
/// cut, and nothing is written**: its leader lost the entry the point
/// counted, and a later leader wrote over it.
#[tokio::test]
async fn a_copy_with_another_term_below_the_point_refuses_the_cut() {
    let dir = committed_copy().await;
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        Some(2),
        broker_config(),
        None,
    )
    .await
    .expect_err("refused");
    assert!(
        err.to_string().contains("another leader's entries"),
        "{err}"
    );
    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!((kept.last, kept.committed), (Some(9), Some(9)));

    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        Some(1),
        broker_config(),
        None,
    )
    .await
    .expect("the point's own term");
    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!((kept.last, kept.committed), (Some(5), Some(5)));
}

/// A copy of an idle shard that snapshotted at index 5 and started its log
/// after it: nothing below the point but the snapshot's own id.
async fn snapshotted_idle_copy(term: u64) -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let entries: Vec<_> = (0..6).map(|index| normal(1, index, "e")).collect();
    append_flushed(&mut raft, &entries).await;
    let snapshots = crate::raft_log::SnapshotStore::open(dir.path()).expect("snapshots");
    let stored = StoredSnapshot {
        last: Some(SnapshotId {
            term,
            index: Index::new(5),
        }),
        meta: bytes::Bytes::new(),
        data: bytes::Bytes::new(),
    };
    snapshots.install(stored).await.expect("install");
    raft.start_after_snapshot(&snapshots).await.expect("start");
    raft.frame_store().close().await.expect("close");
    dir
}

/// **A copy whose log starts at the point restores there** on the term the
/// snapshot or purged id at the point's last index names, and is refused,
/// with nothing written, when that id is of another term.
#[tokio::test]
async fn a_copy_starting_at_the_point_is_checked_against_its_snapshot_id() {
    let dir = snapshotted_idle_copy(1).await;
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        Some(2),
        broker_config(),
        None,
    )
    .await
    .expect_err("refused");
    assert!(
        err.to_string().contains("another leader's entries"),
        "{err}"
    );
    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        Some(1),
        broker_config(),
        None,
    )
    .await
    .expect("the snapshot's own term");
}

/// A frame log keeps the entries a purge covers until their segment goes, so
/// a copy that lost its ids still shows the term from the entry itself.
#[tokio::test]
async fn a_copy_that_lost_its_ids_reads_the_term_from_the_entry() {
    let dir = snapshotted_idle_copy(1).await;
    for name in [snapshot::FILE_NAME, crate::raft_log::purged::FILE_NAME] {
        std::fs::remove_file(dir.path().join(name)).ok();
    }
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        Some(2),
        broker_config(),
        None,
    )
    .await
    .expect_err("another leader's entry");
    assert!(
        err.to_string().contains("another leader's entries"),
        "{err}"
    );
    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        Some(1),
        broker_config(),
        None,
    )
    .await
    .expect("the entry's own term");
}

/// **A backup point is an offset, and the cut ends at the entry that starts
/// there.** Entries 4 to 7 hold offsets 2 to 6, entry 5 two of them, so
/// offset 5 is where entry 6 starts: the cut keeps entries 4 and 5 and
/// vouches for them. Taken as an index, 5 would drop entry 5, which the
/// point includes. Offset 4 is inside entry 5, where no cut can end.
#[tokio::test]
async fn a_point_is_cut_at_the_entry_that_starts_at_its_offset() {
    use crate::log::{AppendRecord, RecordMark};
    use crate::raft_log::RaftStore;
    let records = |count| {
        vec![
            AppendRecord {
                payload: bytes::Bytes::from_static(b"r"),
                timestamp_micros: 1,
                mark: RecordMark::None,
                publisher: None,
                headers: None,
            };
            count
        ]
    };
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    log.reset_to_at_for_tests(Index::new(4), 2)
        .await
        .expect("reset");
    let below = StoredSnapshot {
        last: Some(SnapshotId {
            term: 1,
            index: Index::new(3),
        }),
        meta: bytes::Bytes::new(),
        data: bytes::Bytes::new(),
    };
    snapshot::store_in(dir.path(), None, &below).expect("snapshot");
    crate::raft_log::store_purged(dir.path(), Index::new(3), 1, 2, false).expect("purged");
    log.append_for_tests(Index::new(4), records(1), 1)
        .await
        .expect("entry 4");
    log.append_batch_for_tests(Index::new(5), records(2), 1)
        .await
        .expect("batch");
    log.append_for_tests(Index::new(6), records(2), 1)
        .await
        .expect("entries 6, 7");
    log.close().await.expect("close");

    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        4,
        None,
        broker_config(),
        None,
    )
    .await
    .expect_err("inside an entry");
    assert!(
        err.to_string().contains("not where an entry starts"),
        "{err}"
    );
    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        5,
        None,
        broker_config(),
        None,
    )
    .await
    .expect("restore");

    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("reopen");
    assert_eq!(log.tail_index_now(), Index::new(6));
    assert_eq!(log.next_offset_after(Index::new(5)).expect("read"), Some(5));
    assert_eq!(RaftStore::committed(&log).0, Index::new(6));
    log.close().await.expect("close");
}

/// A copy holding entries 0 to 11 as a base, then an epoch whose first entry
/// 100 sits above a re-form gap.
async fn re_formed_copy() -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let base: Vec<_> = (0..12).map(|index| normal(1, index, "e")).collect();
    append_flushed(&mut raft, &base).await;
    epoch_file::store(
        dir.path(),
        &epoch_file::EpochFile {
            incarnation: 1,
            bases: vec![EpochBase {
                base_last: Some(epoch_file::EpochLogId {
                    index: 11,
                    epoch: 0,
                    term: 1,
                }),
                first_index: 100,
                first_offset: None,
                lost_end: None,
            }],
        },
    )
    .expect("epoch");
    // The start's snapshot at the gap's end; its purge keeps the base below.
    let at_the_gaps_end = StoredSnapshot {
        last: Some(SnapshotId {
            term: 2,
            index: Index::new(99),
        }),
        meta: bytes::Bytes::new(),
        data: bytes::Bytes::new(),
    };
    snapshot::store_in(dir.path(), None, &at_the_gaps_end).expect("snapshot");
    raft.purge(log_id(2, 99)).await.expect("purge");
    append_flushed(&mut raft, &[normal(3, 100, "e"), normal(3, 101, "e")]).await;
    raft.frame_store().close().await.expect("close");
    dir
}

/// **A point at a re-formed epoch's first offset is where its first entry
/// starts**, though the entry below it is in the re-form gap. A restore
/// itself still refuses the copy, since it re-formed at the point.
#[tokio::test]
async fn a_point_at_an_epochs_first_offset_is_where_its_entry_starts() {
    let dir = re_formed_copy().await;
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    assert_eq!(
        log.index_at_point(100).expect("the epoch's first entry"),
        Index::new(100)
    );
    assert_eq!(log.index_at_point(102).expect("the end"), Index::new(102));
    log.close().await.expect("close");
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        100,
        None,
        broker_config(),
        None,
    )
    .await
    .expect_err("re-formed at the point");
    assert!(err.to_string().contains("re-formed at index 100"), "{err}");
}

/// **A refused cut leaves the copy as it was found**, a torn tail included:
/// opening it would repair the tail.
#[tokio::test]
async fn a_refused_cut_writes_nothing_to_the_copy() {
    let dir = committed_copy().await;
    name_copy(dir.path());
    let mut newest: Vec<PathBuf> = std::fs::read_dir(dir.path())
        .expect("dir")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .collect();
    newest.sort();
    let segment = newest.pop().expect("a segment");
    let mut bytes = std::fs::read(&segment).expect("read");
    bytes.extend_from_slice(&[0xAB; 7]);
    std::fs::write(&segment, &bytes).expect("tear");
    snapshot::store_in(
        dir.path(),
        None,
        &StoredSnapshot {
            last: Some(SnapshotId {
                term: 1,
                index: Index::new(7),
            }),
            meta: bytes::Bytes::new(),
            data: bytes::Bytes::new(),
        },
    )
    .expect("store");
    let files = || -> BTreeMap<PathBuf, Vec<u8>> {
        std::fs::read_dir(dir.path())
            .expect("dir")
            .map(|entry| {
                let path = entry.expect("entry").path();
                let bytes = std::fs::read(&path).expect("read");
                (path, bytes)
            })
            .collect()
    };
    let before = files();
    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        6,
        None,
        broker_config(),
        None,
    )
    .await
    .expect_err("refused");
    assert_eq!(files(), before);
}

/// A copy past the offset-rule marker: "a" at offset 0, the marker and "b"
/// at 1 (the marker takes none), then blanks of terms 2 and 3 at offset 2
/// that take none, and "c" of term 3 at offset 2. Entries 3, 4 and 5 all
/// start at offset 2.
async fn switched_copy() -> TempDir {
    use crate::raft_log::tests::blank;
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let mut raft = RaftLog::<Types, Codec, crate::raft_log::FrameStore>::on_frames(
        log,
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    let entries = [
        normal(1, 0, "a"),
        normal(1, 1, "rule"),
        normal(1, 2, "b"),
        blank(2, 3),
        blank(3, 4),
        normal(3, 5, "c"),
    ];
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(3, 5))).await.expect("save");
    assert_eq!(raft.frame_store().tail_offset_now(), 3);
    raft.frame_store().close().await.expect("close");
    dir
}

/// **After the marker, a point is cut after the blanks that end at it, and
/// checked against any entry ending there.** Offset 2 is where entries 3, 4
/// and 5 start; the cut keeps the blanks, as a cut at the tail does. The
/// point names the term of the last entry its leader acknowledged, which
/// is "b" of term 1 or a blank of term 2 or 3, so each is accepted and term
/// 4, which wrote nothing there, is refused.
#[tokio::test]
async fn a_point_after_the_marker_keeps_the_blanks_that_end_at_it() {
    use crate::raft_log::RaftStore;
    for term in [1, 2, 3] {
        let dir = switched_copy().await;
        restore_copy(
            dir.path(),
            dir.path(),
            "t/ns/raft/0",
            2,
            Some(term),
            broker_config(),
            None,
        )
        .await
        .unwrap_or_else(|err| panic!("restore at term {term}: {err}"));
        let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("reopen");
        assert_eq!(log.tail_index_now(), Index::new(5), "term {term}");
        assert_eq!(log.tail_offset_now(), 2, "term {term}");
        assert_eq!(RaftStore::committed(&log).0, Index::new(5), "term {term}");
        log.close().await.expect("close");
    }
    let dir = switched_copy().await;
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        2,
        Some(4),
        broker_config(),
        None,
    )
    .await
    .expect_err("no entry of term 4 ends at the point");
    assert!(err.to_string().contains("another leader"), "{err}");
}

/// **A snapshot of the blanks at the point does not refuse the cut**: its
/// data says it ends at offset 2, though its index, 4, is past the offset.
/// One that ends past the point refuses, before the copy is opened.
#[tokio::test]
async fn a_snapshot_after_the_marker_is_checked_by_the_offset_it_ends_at() {
    use crate::raft_log::CarriedEnd;
    fn ends(data: &[u8]) -> Option<CarriedEnd> {
        Some(CarriedEnd {
            end: u64::from(*data.first()?),
            switched: true,
        })
    }
    let stored = |index, end: u8| StoredSnapshot {
        last: Some(SnapshotId { term: 3, index }),
        meta: bytes::Bytes::new(),
        data: bytes::Bytes::copy_from_slice(&[end]),
    };
    let dir = switched_copy().await;
    snapshot::store_in(dir.path(), None, &stored(Index::new(4), 2)).expect("store");
    restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        2,
        Some(1),
        broker_config(),
        Some(ends),
    )
    .await
    .expect("restore");

    let dir = switched_copy().await;
    snapshot::store_in(dir.path(), None, &stored(Index::new(5), 3)).expect("store");
    let err = restore_copy(
        dir.path(),
        dir.path(),
        "t/ns/raft/0",
        2,
        Some(1),
        broker_config(),
        Some(ends),
    )
    .await
    .expect_err("refused");
    assert!(err.to_string().contains("snapshot covers index 5"), "{err}");
}
