//! What a re-form reads: kept copies' commits and the pad above every
//! reservation.

use crate::log::Index;
use std::collections::{BTreeMap, BTreeSet};

use openraft::storage::RaftLogStorage;
use tempfile::TempDir;

use super::reclaim::{kept_dir, rotated};
use super::*;
use crate::raft_log::tests::writes::append_flushed;
use crate::raft_log::tests::{Codec, Types, log_id, normal};
use crate::raft_log::{LogPoint, RaftLog, held, reserved};

type Log = RaftLog<Types, Codec, crate::raft_log::FrameStore>;

const SPACING: u64 = 4096;

fn open(dir: &TempDir) -> Log {
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    Log::on_frames(log, Codec, crate::raft_log::TailBudget::process()).expect("a Raft log")
}

/// A log holding entries 0..=9 of term 1 whose saved commit names (term 5,
/// index 10), an entry its last sync never covered: the state a power cut
/// leaves on a relaxed copy.
async fn saved_commit_past_the_log() -> TempDir {
    let ahead = tempfile::tempdir().expect("dir");
    let mut raft = open(&ahead);
    let mut entries: Vec<_> = (0..10).map(|index| normal(1, index, "kept")).collect();
    entries.push(normal(5, 10, "lost"));
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(5, 10)))
        .await
        .expect("save");
    raft.frame_store().close().await.expect("close");

    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open(&dir);
    append_flushed(&mut raft, &entries[..10]).await;
    raft.frame_store().close().await.expect("close");
    std::fs::copy(
        ahead.path().join("raft-committed"),
        dir.path().join("raft-committed"),
    )
    .expect("copy");
    dir
}

/// A kept copy is read without an open, so its saved commit is cut at its
/// last entry that decodes here, to what an open of the same bytes reads.
#[tokio::test]
async fn a_kept_saved_commit_past_its_last_entry_is_cut_at_the_entry() {
    let dir = saved_commit_past_the_log().await;
    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!(kept.last, Some(9));
    assert_eq!(kept.committed, Some(9));

    // Nothing was written, and an open agrees.
    let mut raft = open(&dir);
    assert_eq!(
        raft.read_committed().await.expect("read"),
        Some(log_id(1, 9))
    );
    raft.frame_store().close().await.expect("close");
}

/// The cut lands on an earlier entry of the committed one's log, so a
/// later term there is another log's entry and vouches for nothing.
#[tokio::test]
async fn a_kept_commit_cut_onto_a_later_terms_entry_vouches_for_nothing() {
    let ahead = tempfile::tempdir().expect("dir");
    let mut raft = open(&ahead);
    let entries: Vec<_> = (0..4).map(|index| normal(2, index, "x")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(2, 3))).await.expect("save");
    raft.frame_store().close().await.expect("close");

    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open(&dir);
    let other: Vec<_> = (0..2).map(|index| normal(3, index, "y")).collect();
    append_flushed(&mut raft, &other).await;
    raft.frame_store().close().await.expect("close");
    std::fs::copy(
        ahead.path().join("raft-committed"),
        dir.path().join("raft-committed"),
    )
    .expect("copy");

    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!(kept.last, Some(1));
    assert_eq!(kept.committed, None);
}

/// A saved commit inside the log whose entry is another term's names some
/// other log's entry. An open does not take it, so neither does the read.
#[tokio::test]
async fn a_kept_commit_on_another_terms_entry_inside_the_log_vouches_for_nothing() {
    let ahead = tempfile::tempdir().expect("dir");
    let mut raft = open(&ahead);
    let mut entries: Vec<_> = (0..5).map(|index| normal(1, index, "x")).collect();
    entries.push(normal(2, 5, "other"));
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(2, 5))).await.expect("save");
    raft.frame_store().close().await.expect("close");

    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open(&dir);
    let ours: Vec<_> = (0..6).map(|index| normal(1, index, "x")).collect();
    append_flushed(&mut raft, &ours).await;
    raft.frame_store().close().await.expect("close");
    std::fs::copy(
        ahead.path().join("raft-committed"),
        dir.path().join("raft-committed"),
    )
    .expect("copy");

    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!((kept.last, kept.committed), (Some(5), None));
}

/// A saved commit the log holds stands as saved.
#[tokio::test]
async fn a_kept_commit_inside_the_log_stands() {
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries: Vec<_> = (0..6).map(|index| normal(1, index, "x")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(1, 3))).await.expect("save");
    while raft.frame_store().saved_committed_next_index() < Index::new(4) {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    raft.frame_store().close().await.expect("close");

    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!((kept.last, kept.committed), (Some(5), Some(3)));
}

/// A kept copy's log is listed with its copy id, last index and commit.
#[tokio::test]
async fn kept_logs_lists_each_kept_copy() {
    let root = Root::new();
    let dir = root.shard_dir();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));

    let logs = kept_logs(&dir, SPACING).expect("kept");
    assert_eq!(
        logs,
        vec![KeptLog {
            path: kept,
            copy: Some(old),
            last: Some(2),
            committed: None,
        }]
    );
    new.log.close().await.expect("close");
}

/// A purge only reaches committed entries, so a kept copy that purged
/// through 20 vouches for 20 whether its saved commit is behind that or
/// was never saved, as an open reads it.
#[tokio::test]
async fn a_kept_copy_vouches_for_its_purged_id_when_its_saved_commit_is_behind() {
    for saved in [Some(5), None] {
        let dir = tempfile::tempdir().expect("dir");
        let mut raft = open(&dir);
        let entries: Vec<_> = (0..=30).map(|index| normal(1, index, "x")).collect();
        append_flushed(&mut raft, &entries).await;
        if let Some(index) = saved {
            raft.save_committed(Some(log_id(1, index)))
                .await
                .expect("save");
        }
        raft.purge(log_id(1, 20)).await.expect("purge");
        raft.frame_store().close().await.expect("close");

        let kept = read_kept(dir.path(), SPACING).expect("read");
        assert_eq!(
            (kept.last, kept.committed),
            (Some(30), Some(20)),
            "{saved:?}"
        );
    }
}

/// Generation 0 is no term, so a saved commit stamped with it names no
/// entry, even where the record there is unstamped too.
#[tokio::test]
async fn a_kept_commit_saved_with_no_generation_vouches_for_nothing() {
    let dir = tempfile::tempdir().expect("dir");
    let log = super::frame_open(dir.path(), "t/ns/raft/0").expect("open");
    let records: Vec<_> = (0..4u8)
        .map(|n| crate::log::AppendRecord {
            payload: bytes::Bytes::from(vec![n]),
            timestamp_micros: 1,
            mark: crate::log::RecordMark::None,
            publisher: None,
            headers: None,
        })
        .collect();
    log.append_for_tests(Index::new(0), records, 0)
        .await
        .expect("append");
    log.save_committed(Index::new(2), 0).await.expect("save");
    log.close().await.expect("close");

    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!((kept.last, kept.committed), (Some(3), None));
}

/// A kept directory that cannot be read fails the whole read.
#[tokio::test]
async fn an_unreadable_kept_directory_fails_kept_logs() {
    let root = Root::new();
    let dir = root.shard_dir();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    std::fs::write(kept.join("raft-purged"), b"garbage").expect("damage");

    assert!(kept_logs(&dir, SPACING).is_err());
    new.log.close().await.expect("close");
}

/// A rotation writes why into the kept directory, and the survey reads the
/// current copy and the kept one with their terms, votes and reservations.
#[tokio::test]
async fn a_survey_reads_every_copy_with_its_reason_and_terms() {
    let root = Root::new();
    let dir = root.shard_dir();
    let (_copies, old, new) = rotated(&root, 3).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    assert_eq!(rotated_by::load(&kept).expect("by"), RotatedBy::Restore);
    reserved::store(
        &kept,
        reserved::Reservation {
            index: Index::new(9),
            next_offset: 7,
        },
    )
    .expect("reserve");
    new.log.close().await.expect("close");

    let probes = BTreeSet::from([1, 3, 8]);
    let read = read_copies(&dir, SPACING, &probes).expect("read");
    assert_eq!(read.current.copy, Some(new.copy));
    assert_eq!((read.current.last, read.current.rotated_by), (None, None));
    let [kept_read] = &read.kept[..] else {
        panic!("one kept copy: {:?}", read.kept);
    };
    assert_eq!(kept_read.copy, Some(old));
    assert_eq!(
        kept_read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(3)
        })
    );
    assert_eq!(kept_read.rotated_by, Some(RotatedBy::Restore));
    assert_eq!(kept_read.reserved, Some(9));
    assert_eq!(kept_read.reserved_offset, Some(7));
    assert_eq!(kept_read.epoch, None);
    assert_eq!(
        kept_read.terms,
        BTreeMap::from([(1, Some(1)), (3, Some(1)), (8, None)])
    );

    let file = EpochFile {
        incarnation: 3,
        bases: vec![EpochBase {
            base_last: Some(EpochLogId {
                index: 2,
                epoch: 0,
                term: 1,
            }),
            first_index: 6,
            first_offset: None,
            lost_end: None,
        }],
    };
    epoch_file::store(&kept, &file).expect("epoch");
    let read = read_copies(&dir, SPACING, &probes).expect("read");
    assert_eq!(read.kept[0].epoch, Some(file));
}

/// Fail closed: a kept `rotated-by` or `raft-epoch` that does not decode
/// fails the survey, never reads as a default.
#[tokio::test]
async fn a_survey_fails_on_any_file_that_does_not_decode() {
    for name in ["rotated-by", "raft-epoch"] {
        let root = Root::new();
        let dir = root.shard_dir();
        let (_copies, old, new) = rotated(&root, 1).await;
        new.log.close().await.expect("close");
        let kept = kept_dir(&root).join(format!("0.{old:016x}"));
        std::fs::write(kept.join(name), b"garbage").expect("damage");
        let err = read_copies(&dir, SPACING, &BTreeSet::new()).expect_err(name);
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData, "{name}: {err}");
    }
}

/// Every reason but a log below its mark is a restore.
#[test]
fn only_a_log_below_its_mark_is_a_power_cut() {
    use RotateReason::*;
    for reason in [
        Empty,
        NoCopyFile,
        StorageId,
        NoMarks,
        OtherCopy,
        VoteBelowMark,
        Poisoned,
    ] {
        assert_eq!(RotatedBy::of(reason, 1), RotatedBy::Restore, "{reason:?}");
    }
    assert_eq!(
        RotatedBy::of(LogBelowMark, 1),
        RotatedBy::PowerCut { to: 1 }
    );
}

/// A copy without `raft-epoch` has no epoch of its own to report, not
/// epoch 0: past epoch 0 it is a learner placed fresh or an old restore.
#[test]
fn a_copy_without_an_epoch_file_names_no_epoch() {
    let dir = tempfile::tempdir().expect("dir");
    assert_eq!(super::group_epoch(dir.path()).expect("read"), None);
    let file = EpochFile {
        incarnation: 1,
        bases: vec![EpochBase {
            base_last: None,
            first_index: 3,
            first_offset: None,
            lost_end: None,
        }],
    };
    epoch_file::store(dir.path(), &file).expect("epoch");
    assert_eq!(super::group_epoch(dir.path()).expect("read"), Some(1));
}

/// `raft-epoch` refuses what no start writes: nonzero reserved bytes, a
/// first index below its base's end, a base ending in a later epoch.
#[test]
fn an_epoch_file_that_breaks_its_rules_does_not_decode() {
    let dir = tempfile::tempdir().expect("dir");
    let base = |index, epoch, first_index| EpochBase {
        base_last: Some(EpochLogId {
            index,
            epoch,
            term: 1,
        }),
        first_index,
        first_offset: None,
        lost_end: None,
    };
    let store = |bases: Vec<EpochBase>| {
        epoch_file::store(
            dir.path(),
            &EpochFile {
                incarnation: 1,
                bases,
            },
        )
        .expect("store")
    };
    let fails = || {
        let err = epoch_file::load(dir.path()).expect_err("decodes");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
    };

    store(vec![base(3, 0, 5), base(6, 1, 9)]);
    assert_eq!(
        epoch_file::load(dir.path())
            .expect("load")
            .expect("file")
            .epoch(),
        2
    );

    store(vec![base(3, 0, 3)]);
    fails();
    store(vec![base(3, 1, 5)]);
    fails();

    store(vec![base(3, 0, 5)]);
    let path = dir.path().join("raft-epoch");
    let mut bytes = std::fs::read(&path).expect("read");
    bytes[17] = 1;
    let body = bytes.len() - 4;
    let crc = crate::segment::format::crc32(&[&bytes[..body]]);
    bytes[body..].copy_from_slice(&crc.to_be_bytes());
    std::fs::write(&path, &bytes).expect("write");
    fails();
}

/// A copy as a start leaves it: entries 0..=4 of term 1 as its base, the
/// epoch's first index at 8, and a purged id at 7 so its first entry lands
/// there. `extra` is appended above the base first.
async fn started(extra: &[(u64, u64)]) -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open(&dir);
    let mut entries: Vec<_> = (0..5).map(|index| normal(1, index, "base")).collect();
    entries.extend(extra.iter().map(|&(term, index)| normal(term, index, "x")));
    append_flushed(&mut raft, &entries).await;
    raft.frame_store().close().await.expect("close");
    crate::raft_log::store_purged(
        dir.path(),
        Index::new(7),
        crate::raft_log::generation_of(1).unwrap(),
        8,
        false,
    )
    .expect("purged");
    let file = EpochFile {
        incarnation: 1,
        bases: vec![EpochBase {
            base_last: Some(EpochLogId {
                index: 4,
                epoch: 0,
                term: 1,
            }),
            first_index: 8,
            first_offset: None,
            lost_end: None,
        }],
    };
    epoch_file::store(dir.path(), &file).expect("epoch");
    dir
}

/// The purged id a start writes ends its gap and names no entry: the copy
/// reads as its base, with every base index's term from its records.
#[tokio::test]
async fn a_started_copy_reads_as_its_base() {
    let dir = started(&[]).await;
    let probes = BTreeSet::from([2, 4, 6, 7]);
    let read = read_copy(dir.path(), SPACING, &probes).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(4)
        })
    );
    assert_eq!(read.purged, None);
    assert_eq!(
        read.terms,
        BTreeMap::from([(2, Some(1)), (4, Some(1)), (6, None), (7, None)])
    );
}

/// A record in the gap is not the base: the purged id stays, so the plan
/// sees an id in the gap and refuses.
#[tokio::test]
async fn a_started_copy_with_a_record_in_its_gap_keeps_its_purged_id() {
    let dir = started(&[(1, 5)]).await;
    let read = read_copy(dir.path(), SPACING, &BTreeSet::new()).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(7)
        })
    );
    assert_eq!(read.purged, Some(7));
}

/// Plan a re-form of epoch 1 from three copies read off disk, each as
/// `started` left it with `extra` above its base.
async fn replan(extra: &[(u64, u64)]) -> Result<ReformPlan<&'static str>, Refused<&'static str>> {
    let dirs = [
        started(extra).await,
        started(extra).await,
        started(extra).await,
    ];
    let probes: BTreeSet<u64> = (0..10).collect();
    let mut reports = BTreeMap::new();
    for ((name, dir), copy) in ["a", "b", "c"].into_iter().zip(&dirs).zip(1..) {
        let mut current = read_copy(dir.path(), SPACING, &probes).expect("read");
        current.copy = Some(copy);
        current.vote = Some(1);
        reports.insert(
            name,
            BrokerReport {
                leads: false,
                names: BTreeSet::new(),
                memberships: Some(Vec::new()),
                copies: BrokerCopies {
                    current,
                    kept: vec![],
                },
            },
        );
    }
    let record = GroupRecord {
        incarnation: 1,
        bases: epoch_file::load(dirs[0].path())
            .expect("epoch")
            .expect("a file")
            .bases,
        floor: None,
        offset_floor: None,
        placed: Some(BTreeSet::from(["a", "b", "c"])),
        dead: BTreeSet::new(),
        seed: Some(BTreeSet::from([("a", 1), ("b", 2), ("c", 3)])),
        ordered: Some(Vec::new()),
        restore: None,
        next_offset: None,
        offsets: false,
    };
    plan_reform(&record, &reports)
}

/// #2640: a voter that started its epoch and is re-formed again vouches its
/// whole base, though its purged id sits at the end of the gap.
#[tokio::test]
async fn a_started_voter_re_formed_again_vouches_its_whole_base() {
    let plan = replan(&[]).await.expect("a plan");
    assert_eq!(plan.marked, None);
    assert_eq!(plan.base_end(), 5);
}

/// A real record in the gap still refuses the plan.
#[tokio::test]
async fn a_started_copy_with_a_record_in_its_gap_refuses_the_plan() {
    let refused = replan(&[(1, 5)]).await.expect_err("refused");
    assert!(
        matches!(refused, Refused::RecordInGap { index: 7, .. }),
        "{refused:?}"
    );
}

/// A log of entries `0..len` of term 1, closed.
async fn log_of(len: u64) -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries: Vec<_> = (0..len).map(|index| normal(1, index, "x")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.frame_store().close().await.expect("close");
    dir
}

/// #3005: a base a learner pulled and never installed over is hidden from
/// its log and refused by a start, so the survey reads it as no entries,
/// current or kept. An install's purged id makes it a log again.
#[tokio::test]
async fn a_survey_reads_an_adopted_base_no_install_purged_over_as_blank() {
    let dir = log_of(6).await;
    crate::raft_log::adopted::store(dir.path()).expect("mark");
    let probes = BTreeSet::from([0, 5]);
    let read = read_copy(dir.path(), SPACING, &probes).expect("read");
    assert_eq!((read.last, read.purged, read.committed), (None, None, None));
    assert_eq!(read.terms, BTreeMap::from([(0, None), (5, None)]));

    crate::raft_log::store_purged(
        dir.path(),
        Index::new(2),
        crate::raft_log::generation_of(1).unwrap(),
        3,
        false,
    )
    .expect("purged");
    let read = read_copy(dir.path(), SPACING, &probes).expect("read");
    assert_eq!(
        read.last,
        Some(LogPoint {
            term: 1,
            index: Index::new(5)
        })
    );
}

/// #3005: a kept adopted base is never the plan's source, though it is the
/// longest log: the start would refuse it every time.
#[tokio::test]
async fn a_plan_never_takes_a_kept_adopted_base() {
    let adopted = log_of(6).await;
    crate::raft_log::adopted::store(adopted.path()).expect("mark");
    let (b, c) = (log_of(3).await, log_of(3).await);
    let none = tempfile::tempdir().expect("dir");
    let probes: BTreeSet<u64> = (0..8).collect();
    let read = |dir: &std::path::Path, copy| {
        let mut read = read_copy(dir, SPACING, &probes).expect("read");
        read.copy = Some(copy);
        read.vote = Some(1);
        read
    };
    let report = |current, kept| BrokerReport {
        leads: false,
        names: BTreeSet::new(),
        memberships: Some(Vec::new()),
        copies: BrokerCopies { current, kept },
    };
    let mut kept = read(adopted.path(), 1);
    kept.rotated_by = Some(RotatedBy::PowerCut { to: 1 });
    let reports = BTreeMap::from([
        ("a", report(read(&none.path().join("gone"), 1), vec![kept])),
        ("b", report(read(b.path(), 2), vec![])),
        ("c", report(read(c.path(), 3), vec![])),
    ]);
    let record = GroupRecord {
        incarnation: 1,
        bases: Vec::new(),
        floor: None,
        offset_floor: None,
        placed: Some(BTreeSet::from(["a", "b", "c"])),
        dead: BTreeSet::new(),
        seed: Some(BTreeSet::from([("a", 1), ("b", 2), ("c", 3)])),
        ordered: Some(Vec::new()),
        restore: None,
        next_offset: None,
        offsets: false,
    };
    let plan = plan_reform(&record, &reports).expect("a plan");
    assert_ne!(plan.source.1, Source::Kept(adopted.path().to_path_buf()));
    assert_eq!(plan.base_end(), 3);
}

/// #2602: a copy that never installed a floor still has one, from the trim
/// records it holds. A re-form reads the highest at or below its saved
/// commit, with that record's headers; a trim past the commit may never
/// have committed and is not read, and a lower carried floor loses.
#[tokio::test]
async fn a_copy_reads_its_floor_from_the_trim_records_below_its_commit() {
    use crate::disk_log::carried_floor::{self, CarriedFloor};
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries: Vec<_> = (0..10)
        .map(|index| match index {
            3 => normal(1, index, "trim:2"),
            5 => normal(1, index, "trim:4"),
            8 => normal(1, index, "trim:7"),
            _ => normal(1, index, "r"),
        })
        .collect();
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(1, 6))).await.expect("save");
    raft.frame_store().close().await.expect("close");
    let lower = CarriedFloor {
        offset: 1,
        floor: 1,
        headers: bytes::Bytes::from_static(b"lower"),
    };
    carried_floor::raise(dir.path(), None, lower).expect("carried");

    let read = read_copy(dir.path(), SPACING, &BTreeSet::new()).expect("read");
    let floor = read.floor.expect("a floor from the trim records");
    assert_eq!((floor.offset, floor.floor), (5, 4));
    assert_eq!(floor.headers, bytes::Bytes::from_static(b"trim:4"));
}

/// Offline reform reads a copy's sealed `raft-floor` when given its keyring,
/// and refuses the copy when the keyring is missing or wrong (#3928).
#[tokio::test]
async fn offline_reform_reads_a_sealed_carried_floor_with_its_keyring() {
    use crate::disk_log::carried_floor::{self, CarriedFloor};

    let dir = tempfile::tempdir().expect("dir");
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
        .expect("keyring")
        .1;
    let other = crate::encryption::Keyring::create(b"t", tenant.public_key(), 1)
        .expect("other keyring")
        .1;

    let mut raft = open(&dir);
    let entries: Vec<_> = (0..4).map(|index| normal(1, index, "r")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.frame_store().close().await.expect("close");

    let sealed_floor = CarriedFloor {
        offset: 12,
        floor: 10,
        headers: bytes::Bytes::from_static(b"sealed-trim"),
    };
    carried_floor::raise(dir.path(), Some(&keys), sealed_floor.clone()).expect("raise");

    assert!(read_copy(dir.path(), SPACING, &BTreeSet::new()).is_err());
    assert!(read_copy_with_keys(dir.path(), SPACING, &BTreeSet::new(), Some(&other)).is_err());

    let read = read_copy_with_keys(dir.path(), SPACING, &BTreeSet::new(), Some(&keys))
        .expect("read keyed copy");
    assert_eq!(read.floor, Some(sealed_floor));
}

/// A kept frame log is read as frames, without opening it: its last entry,
/// its saved commit, the term at an index and its membership entries, with
/// a torn tail ignored and left in place. Read as a record log, it holds
/// nothing and saved no commit, and a re-form would take it for empty.
#[tokio::test]
async fn a_kept_frame_log_reports_its_entries_and_commit() {
    use crate::raft_log::tests::{membership, open_frames};
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let mut entries: Vec<_> = (0..6).map(|index| normal(1, index, "one")).collect();
    entries.push(membership(2, 6));
    entries.extend((7..12).map(|index| normal(2, index, "two")));
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(2, 9)))
        .await
        .expect("commit id");
    raft.frame_store().close().await.expect("close");
    let newest = crate::raft_log::frame_log::segment_firsts(dir.path())
        .expect("segments")
        .into_iter()
        .last()
        .expect("a segment");
    assert!(newest > Index::new(0), "the log spans several segments");
    let newest = crate::raft_log::frame_log::segment_path(dir.path(), newest);
    let mut torn = std::fs::read(&newest).expect("read");
    torn.extend([0u8; 64]);
    std::fs::write(&newest, &torn).expect("tear the tail");

    let kept = read_kept(dir.path(), SPACING).expect("read");
    assert_eq!(kept.last, Some(11));
    assert_eq!(kept.committed, Some(9));
    let label = dir.path().display().to_string();
    let generation = |term| crate::raft_log::generation_of(term).expect("generation");
    let at = |index| held::generation_at(dir.path(), &label, SPACING, index).expect("read");
    assert_eq!(at(Index::new(3)), Some(Some(generation(1))));
    assert_eq!(at(Index::new(8)), Some(Some(generation(2))));
    assert_eq!(at(Index::new(12)), None);
    let memberships: Vec<u64> = held::memberships(dir.path(), &label, SPACING, Index::new(0))
        .expect("read")
        .into_iter()
        .map(|(index, _)| index.get())
        .collect();
    assert_eq!(memberships, [6]);
    assert_eq!(
        std::fs::read(&newest).expect("read"),
        torn,
        "the copy was cut"
    );
}

/// **A re-form reading a copy that purged its own trim entry keeps its floor
/// and headers without reusing offsets, both plaintext and sealed.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reform_reads_purged_copy_floor_plaintext_and_encrypted() {
    use crate::log::{Epoch, RecordMark, WrittenBy};
    use crate::raft_log::frame_store::FrameStore;

    for encrypted in [false, true] {
        let dir = tempfile::tempdir().expect("dir");
        let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
        let keys = if encrypted {
            let source = crate::encryption::KeyringSource::new(
                "cluster",
                crate::encryption::test_keys::TestKeys::one("t", std::sync::Arc::new(tenant)),
            );
            Some(source.open(dir.path(), "t").expect("open").expect("sealed"))
        } else {
            None
        };
        let mut cfg = crate::raft_log::tests::frame_config(crate::log::FsyncMode::OnCommit);
        cfg.frames.keys = keys.clone();
        let store = FrameStore::open(dir.path(), "t/ns/raft/0", cfg).expect("open");
        let mut raft = Log::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process())
            .expect("raft");
        let append = |at: u64, mark: RecordMark, payload: &'static [u8]| {
            let store = store.clone();
            async move {
                store
                    .append_pending_at_timed(
                        Index::new(at),
                        vec![crate::log::AppendRecord {
                            payload: bytes::Bytes::from_static(payload),
                            timestamp_micros: 0,
                            mark,
                            publisher: None,
                            headers: None,
                        }],
                        WrittenBy::Writers(vec![Epoch {
                            generation: 2,
                            start_offset: 0,
                        }]),
                        None,
                    )
                    .await
                    .map_err(|_| "refused")
                    .expect("append");
            }
        };
        append(0, RecordMark::OffsetRule, &[]).await;
        append(1, RecordMark::None, b"r1").await;
        append(2, RecordMark::Trim { floor: 1 }, b"trim-hdr").await;
        crate::raft_log::RaftStore::sync(&store)
            .await
            .expect("sync");
        store
            .save_committed(Index::new(3), 1)
            .await
            .expect("commit");
        raft.purge(log_id(1, 2)).await.expect("purge own trim");
        raft.drain_flushes().await.expect("drain");
        store.close().await.expect("close");

        let open_keyring = keys.as_ref().map(|k| k.current());
        let read = read_copy_with_keys(
            dir.path(),
            SPACING,
            &BTreeSet::new(),
            open_keyring.as_deref(),
        )
        .expect("read purged copy");
        let floor = read.floor.expect("floor preserved in raft-floor");
        assert_eq!(floor.floor, 1, "encrypted={encrypted}");
        assert_eq!(
            floor.headers,
            bytes::Bytes::from_static(b"trim-hdr"),
            "encrypted={encrypted}"
        );
        assert!(
            read.next_offset >= Some(1),
            "re-form must not reuse offset 0 (encrypted={encrypted}): {:?}",
            read.next_offset
        );
    }
}

/// **A re-form survey reads encrypted membership frames when given the
/// keyring.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_memberships_with_keys_reads_sealed_segment() {
    use crate::raft_log::frame_store::FrameStore;
    use crate::raft_log::tests::membership;

    let dir = tempfile::tempdir().expect("dir");
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let source = crate::encryption::KeyringSource::new(
        "cluster",
        crate::encryption::test_keys::TestKeys::one("t", std::sync::Arc::new(tenant)),
    );
    let keys = source.open(dir.path(), "t").expect("open").expect("sealed");
    let mut cfg = crate::raft_log::tests::frame_config(crate::log::FsyncMode::OnCommit);
    cfg.frames.keys = Some(keys.clone());
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", cfg).expect("open");
    let mut raft =
        Log::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process()).expect("raft");
    append_flushed(&mut raft, &[normal(1, 0, "a"), membership(1, 1)]).await;
    store.close().await.expect("close");

    let label = dir.path().display().to_string();
    assert!(held::memberships(dir.path(), &label, SPACING, Index::new(0)).is_err());
    let keyring = keys.current();
    let got: Vec<u64> =
        held::memberships_with_keys(dir.path(), &label, SPACING, Index::new(0), Some(&keyring))
            .expect("read sealed memberships")
            .into_iter()
            .map(|(index, _)| index.get())
            .collect();
    assert_eq!(got, [1]);
}
