//! Kept copies: where a rotation puts them and when they are deleted.

use crate::log::Index;
use openraft::storage::RaftLogStorage;

use super::*;
use crate::raft_log::tests::writes::append;
use crate::raft_log::tests::{Codec, Types, log_id, normal};
use crate::raft_log::{FrameStore, RaftLog, reserved};

type Log = RaftLog<Types, Codec, crate::raft_log::FrameStore>;

/// Append entries `from` to `to` of `term` to a log and wait for the flush.
async fn fill(log: &FrameStore, term: u64, from: u64, to: u64) {
    let mut raft = Log::on_frames(log.clone(), Codec, crate::raft_log::TailBudget::process())
        .expect("a Raft log");
    let entries: Vec<_> = (from..=to).map(|index| normal(term, index, "x")).collect();
    let flushed = append(&mut raft, &entries).await.expect("append");
    flushed.await.expect("flush");
}

/// A directory holding entries 0 to `last` of term 1, then rotated by marks
/// that name another copy. Returns the root that opens it, the old copy id
/// and the new copy, opened.
pub(super) async fn rotated(root: &Root, last: u64) -> (CopyRoot, u64, OpenedCopy) {
    rotated_purged(root, last, None).await
}

/// [`rotated`], with the old log purged through `purge` first.
async fn rotated_purged(root: &Root, last: u64, purge: Option<u64>) -> (CopyRoot, u64, OpenedCopy) {
    let copies = root.open();
    let opened = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
        .await
        .expect("open");
    fill(&opened.log, 1, 0, last).await;
    if let Some(purge) = purge {
        let mut raft = Log::on_frames(
            opened.log.clone(),
            Codec,
            crate::raft_log::TailBudget::process(),
        )
        .expect("a Raft log");
        raft.purge(log_id(1, purge)).await.expect("purge");
    }
    opened.log.close().await.expect("close");
    let old = opened.copy;
    copies
        .mark_log()
        .fresh(Arc::from(SHARD), 0xdead)
        .await
        .expect("marks");
    drop(copies);
    let copies = root.open();
    let new = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
        .await
        .expect("rotate");
    assert!(new.rotation.is_some());
    (copies, old, new)
}

/// `log` as the copy a group runs, whose first index reads `first`.
fn current(log: &FrameStore, first: u64) -> CurrentCopy {
    CurrentCopy::new(log.clone(), None, Arc::new(move || Index::new(first)))
}

/// The reservations a pass reads for `kept` against `root`'s shard directory.
fn reservations(root: &Root, kept: &Path) -> Option<HeldReservations> {
    let read = |dir: &Path| match reserved::load(dir).expect("a reservation") {
        Some(index) => ReservationRead::At(index),
        None => ReservationRead::Absent,
    };
    Some(HeldReservations {
        kept: read(kept),
        current: read(&root.shard_dir()),
    })
}

async fn pass(root: &Root, current: &CurrentCopy) -> KeptReport {
    reclaim_kept(&root.shard_dir(), current, config(), &|| false)
        .await
        .expect("reclaim")
}

/// Commit through `index`, written by `generation`, and wait for the save.
async fn commit(log: &FrameStore, index: u64, generation: u64) {
    log.save_committed(Index::new(index), generation)
        .await
        .expect("commit");
    while log.saved_committed_next_index() < Index::new(index + 1) {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

pub(super) fn kept_dir(root: &Root) -> PathBuf {
    root.path().join("shards").join(".kept")
}

#[tokio::test]
async fn a_rotation_moves_the_old_directory_under_dot_kept() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = new.rotation.clone().expect("rotated").kept.expect("kept");
    assert_eq!(kept, kept_dir(&root).join(format!("0.{old:016x}")));
    assert!(kept.is_dir());
    let beside: Vec<_> = std::fs::read_dir(root.path().join("shards"))
        .expect("parent")
        .map(|entry| entry.expect("entry").file_name())
        .collect();
    assert_eq!(beside.len(), 2, "{beside:?}");
    assert_eq!(
        kept_copies(&root.shard_dir()).expect("kept"),
        vec![KeptCopy {
            path: kept,
            copy: Some(old)
        }]
    );
}

#[tokio::test]
async fn a_kept_copy_is_held_until_the_current_copy_commits_past_it() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    fill(&new.log, 1, 0, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    let held = |last_index| HeldCopy {
        path: kept.clone(),
        copy: Some(old),
        last_index,
        reason: HeldReason::Behind,
        reserved: reservations(&root, &kept),
    };
    let copy = current(&new.log, 0);

    let report = pass(&root, &copy).await;
    assert_eq!(report.held, vec![held(Some(Index::new(2)))]);
    assert_eq!(report.wait_for(), Some(Index::new(2)));

    commit(&new.log, 1, 2).await;
    let report = pass(&root, &copy).await;
    assert_eq!(
        report.held,
        vec![held(Some(Index::new(2)))],
        "one short of it"
    );
    assert!(kept.is_dir());

    commit(&new.log, 2, 2).await;
    let report = pass(&root, &copy).await;
    assert_eq!(report.reclaimed, vec![kept.clone()]);
    assert!(report.held.is_empty());
    assert!(!kept.exists());
    assert_eq!(kept_copies(&root.shard_dir()).expect("kept"), Vec::new());
}

/// A commit index can be saved before its entry is flushed: committed past
/// the kept copy is not enough without its records on disk.
#[tokio::test]
async fn a_kept_copy_is_held_until_the_current_log_has_flushed_it() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    commit(&new.log, 10, 2).await;
    let copy = current(&new.log, 0);

    let report = pass(&root, &copy).await;
    assert_eq!(report.held.len(), 1, "{report:?}");
    assert_eq!(report.held[0].reason, HeldReason::Behind);
    fill(&new.log, 1, 0, 1).await;
    let report = pass(&root, &copy).await;
    assert_eq!(report.held[0].reason, HeldReason::Behind, "{report:?}");
    assert!(kept.is_dir());

    fill(&new.log, 1, 2, 2).await;
    let report = pass(&root, &copy).await;
    assert_eq!(report.reclaimed, vec![kept]);
}

/// A copy that holds up to the kept copy's last index under another term
/// is another branch: a snapshot install can commit past it without the log
/// being replaced yet.
#[tokio::test]
async fn a_kept_copy_is_held_when_the_current_log_holds_another_term() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    fill(&new.log, 2, 0, 2).await;
    commit(&new.log, 20, 3).await;

    let report = pass(&root, &current(&new.log, 0)).await;
    assert_eq!(report.held.len(), 1, "{report:?}");
    assert_eq!(report.held[0].reason, HeldReason::Diverged);
    assert_eq!(report.wait_for(), None);
    assert!(kept.is_dir());
}

/// A log restarted since its last append has reported nothing to Raft, but
/// its tail is on disk: an idle, caught-up copy reclaims at open.
#[tokio::test]
async fn a_reopened_copy_reclaims_without_a_new_append() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    fill(&new.log, 1, 0, 2).await;
    commit(&new.log, 2, 2).await;
    new.log.close().await.expect("close");
    let reopened = super::frame_open(root.shard_dir(), "t/ns/orders/0").expect("reopen");

    let report = pass(&root, &current(&reopened, 0)).await;
    assert_eq!(report.reclaimed, vec![kept]);
}

#[tokio::test]
async fn a_kept_copy_that_cannot_be_read_is_held() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 5).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    let segment = std::fs::read_dir(&kept)
        .expect("kept")
        .map(|entry| entry.expect("entry").path())
        .find(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .expect("a segment");
    let mut bytes = std::fs::read(&segment).expect("read");
    let at = bytes.len() / 3;
    bytes[at] ^= 0xff;
    std::fs::write(&segment, bytes).expect("write");
    fill(&new.log, 1, 0, 1000).await;
    commit(&new.log, 1000, 2).await;

    let report = pass(&root, &current(&new.log, 0)).await;
    assert_eq!(
        report.held,
        vec![HeldCopy {
            path: kept.clone(),
            copy: Some(old),
            last_index: None,
            reason: HeldReason::Unreadable,
            reserved: reservations(&root, &kept),
        }]
    );
    assert!(report.reclaimed.is_empty());
    assert!(kept.is_dir());
}

/// A copy whose log starts above the kept copy's lowest record, as after a
/// snapshot install or a purge, has committed past it without holding it.
#[tokio::test]
async fn a_kept_copy_is_held_when_the_current_log_starts_above_it() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    fill(&new.log, 1, 0, 2).await;
    commit(&new.log, 20, 2).await;

    let report = pass(&root, &current(&new.log, 11)).await;
    assert_eq!(
        report.held,
        vec![HeldCopy {
            path: kept.clone(),
            copy: Some(old),
            last_index: Some(Index::new(2)),
            reason: HeldReason::NotHeld,
            reserved: reservations(&root, &kept),
        }]
    );
    assert_eq!(report.wait_for(), None);
    assert!(kept.is_dir());
}

/// A purge drops whole segments, so the kept copy's segment still holds
/// records below its purged id. The current log must reach down to them.
#[tokio::test]
async fn a_kept_copy_purged_mid_segment_is_compared_by_its_segment_base() {
    let root = Root::new();
    let (_copies, old, new) = rotated_purged(&root, 5, Some(3)).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    fill(&new.log, 1, 0, 5).await;
    commit(&new.log, 20, 2).await;

    // Past the purged id, but inside the segment that still holds 0 to 3.
    let report = pass(&root, &current(&new.log, 2)).await;
    assert_eq!(report.held.len(), 1, "{report:?}");
    assert_eq!(report.held[0].reason, HeldReason::NotHeld);
    assert!(kept.is_dir());
    let report = pass(&root, &current(&new.log, 0)).await;
    assert_eq!(report.reclaimed, vec![kept]);
}

/// Looking at a kept copy that is held changes none of its files.
#[tokio::test]
async fn a_held_pass_leaves_the_kept_directory_byte_for_byte() {
    fn snapshot(dir: &Path, into: &mut Vec<(PathBuf, Vec<u8>)>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .expect("dir")
            .map(|entry| entry.expect("entry").path())
            .collect();
        entries.sort();
        for path in entries {
            if path.is_dir() {
                snapshot(&path, into);
            } else {
                into.push((path.clone(), std::fs::read(&path).expect("read")));
            }
        }
    }
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 5).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    // An unsynced tail that opening the log would cut.
    let segment = std::fs::read_dir(&kept)
        .expect("kept")
        .map(|entry| entry.expect("entry").path())
        .find(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .expect("a segment");
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&segment)
        .expect("open");
    std::io::Write::write_all(&mut file, &[0u8; 3]).expect("tail");
    drop(file);
    let (mut before, mut after) = (Vec::new(), Vec::new());
    snapshot(&kept, &mut before);

    let report = pass(&root, &current(&new.log, 0)).await;
    assert_eq!(report.held.len(), 1, "{report:?}");
    assert_eq!(report.held[0].reason, HeldReason::Behind, "{report:?}");
    snapshot(&kept, &mut after);
    assert_eq!(before, after);
}

/// The group vouches for a copy's log only up to the commit it saved, which
/// is what a restart reads back. One still in memory does not cover a kept
/// copy: a power cut before the save would lose the entries it held.
#[tokio::test]
async fn a_kept_copy_is_held_while_the_commit_is_only_in_memory() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    fill(&new.log, 1, 0, 2).await;
    commit(&new.log, 0, 1).await;
    // Within the interval of the write above, so the raise stays in memory
    // and the file is written later.
    new.log
        .save_committed(Index::new(2), 1)
        .await
        .expect("commit");
    assert_eq!(new.log.committed_next_index(), Index::new(3));
    assert_eq!(new.log.saved_committed_next_index(), Index::new(1));
    let copy = current(&new.log, 0);

    let report = pass(&root, &copy).await;
    assert_eq!(report.held.len(), 1, "{report:?}");
    assert_eq!(report.held[0].reason, HeldReason::Behind);
    assert_eq!(report.wait_for(), Some(Index::new(2)));
    assert!(kept.is_dir());

    // The trailing write saves it.
    commit(&new.log, 2, 1).await;
    let report = pass(&root, &copy).await;
    assert_eq!(report.reclaimed, vec![kept]);
}

/// A handle to a copy whose directory was itself rotated aside since must
/// not judge that kept directory: it would find its own log covering it.
#[tokio::test]
async fn a_kept_copy_is_never_judged_by_its_own_log() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    fill(&new.log, 1, 0, 2).await;
    commit(&new.log, 2, 1).await;
    let stale = CurrentCopy::new(new.log.clone(), Some(old), Arc::new(|| Index::new(0)));

    let report = pass(&root, &stale).await;
    assert_eq!(
        report.held,
        vec![HeldCopy {
            path: kept.clone(),
            copy: Some(old),
            last_index: None,
            reason: HeldReason::Itself,
            reserved: None,
        }]
    );
    assert!(kept.is_dir());
}

/// A pass that finds a copy due deletes nothing once the group has stopped.
#[tokio::test]
async fn a_pass_deletes_nothing_once_the_group_has_stopped() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    fill(&new.log, 1, 0, 2).await;
    commit(&new.log, 2, 1).await;

    let report = reclaim_kept(&root.shard_dir(), &current(&new.log, 0), config(), &|| true)
        .await
        .expect("reclaim");
    assert!(report.reclaimed.is_empty(), "{report:?}");
    assert!(kept.is_dir());
}

/// Close `opened` and rotate the shard directory by marks that name another
/// copy, returning the new copy.
async fn rotate_again(root: &Root, opened: OpenedCopy) -> OpenedCopy {
    opened.log.close().await.expect("close");
    let copies = root.open();
    copies
        .mark_log()
        .fresh(Arc::from(SHARD), 0xbeef)
        .await
        .expect("marks");
    let new = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
        .await
        .expect("rotate");
    assert!(new.rotation.is_some());
    new
}

/// The new copy starts at the highest reservation it replaced, its own
/// directory's or a kept one's, so a re-form that reads only the current
/// copy still pads far enough.
#[tokio::test]
async fn a_rotation_carries_the_highest_reservation_into_the_new_copy() {
    let root = Root::new();
    let dir = root.shard_dir();
    let copies = root.open();
    let first = copies
        .open_copy(SHARD, &dir, "t/ns/orders/0", config())
        .await
        .expect("open");
    fill(&first.log, 1, 0, 2).await;
    reserved::store(&dir, Index::new(5000)).expect("reserve");
    drop(copies);

    let second = rotate_again(&root, first).await;
    assert_eq!(reserved::load(&dir).expect("load"), Some(Index::new(5000)));
    fill(&second.log, 2, 0, 2).await;
    // Below the kept one's, which only a lost raise could leave.
    reserved::store(&dir, Index::new(3000)).expect("reserve");

    let third = rotate_again(&root, second).await;
    assert_eq!(reserved::load(&dir).expect("load"), Some(Index::new(5000)));
    assert_eq!(highest_reserved(&dir).expect("highest"), Some(5000));
    assert_eq!(kept_copies(&dir).expect("kept").len(), 2);
    third.log.close().await.expect("close");
}

/// A rotation carries the highest of each number, which can come from
/// different copies: what the new copy holds covers every reservation it
/// replaced, in offsets as in indexes.
#[tokio::test]
async fn a_rotation_carries_the_highest_offset_bound_too() {
    let at = |index, next_offset| reserved::Reservation {
        index: Index::new(index),
        next_offset,
    };
    let root = Root::new();
    let dir = root.shard_dir();
    let copies = root.open();
    let first = copies
        .open_copy(SHARD, &dir, "t/ns/orders/0", config())
        .await
        .expect("open");
    fill(&first.log, 1, 0, 2).await;
    reserved::store(&dir, at(5000, 5001)).expect("reserve");
    drop(copies);

    let second = rotate_again(&root, first).await;
    fill(&second.log, 2, 0, 2).await;
    reserved::store(&dir, at(3000, 9000)).expect("reserve");

    let third = rotate_again(&root, second).await;
    assert_eq!(
        reserved::load_reservation(&dir).expect("load"),
        Some(at(5000, 9000))
    );
    third.log.close().await.expect("close");
}

/// A copy with no reservation, as a build that reserved only on relaxed
/// brokers left it, carries none into the new copy.
#[tokio::test]
async fn a_rotation_with_no_reservation_writes_none() {
    let root = Root::new();
    let copies = root.open();
    let opened = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
        .await
        .expect("open");
    fill(&opened.log, 1, 0, 2).await;
    opened.log.close().await.expect("close");
    std::fs::remove_file(root.shard_dir().join(reserved::FILE_NAME)).expect("unreserve");
    copies
        .mark_log()
        .fresh(Arc::from(SHARD), 0xdead)
        .await
        .expect("marks");
    drop(copies);
    let copies = root.open();
    let new = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
        .await
        .expect("rotate");
    assert!(new.rotation.is_some());
    assert!(!root.shard_dir().join(reserved::FILE_NAME).exists());
    assert_eq!(highest_reserved(&root.shard_dir()).expect("highest"), None);
    new.log.close().await.expect("close");
}

#[tokio::test]
async fn a_kept_copy_reserved_past_the_current_copy_is_held() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    // Past what the current copy carried and reserved for its own entries.
    let past = 4 * reserved::STEP;
    reserved::store(&kept, Index::new(past)).expect("reserve");
    fill(&new.log, 1, 0, 2).await;
    commit(&new.log, 2, 2).await;
    let copy = current(&new.log, 0);

    let mine = reserved::load(&root.shard_dir())
        .expect("load")
        .expect("the current copy reserved");
    assert!(mine < Index::new(past));

    let report = pass(&root, &copy).await;
    let held = HeldCopy {
        path: kept.clone(),
        copy: Some(old),
        last_index: None,
        reason: HeldReason::Reserved,
        reserved: Some(HeldReservations {
            kept: ReservationRead::At(Index::new(past)),
            current: ReservationRead::At(mine),
        }),
    };
    assert_eq!(report.held, vec![held.clone()]);
    // The line an operator reads carries both values, to check the damaged
    // kept-file rule in docs/storage-format.md against.
    let line = report.held[0].to_string();
    assert!(
        line.contains(&format!("raft-reserved kept {past}, current {mine}")),
        "{line}"
    );

    // Covered in index but not in offsets: still held.
    let wide = reserved::Reservation {
        index: Index::new(past),
        next_offset: past + 5,
    };
    reserved::store(&kept, wide).expect("reserve");
    reserved::store(&root.shard_dir(), Index::new(past)).expect("reserve");
    let report = pass(&root, &copy).await;
    assert_eq!(report.held.len(), 1, "{report:?}");
    assert_eq!(report.held[0].reason, HeldReason::Reserved);

    reserved::store(&root.shard_dir(), wide).expect("reserve");
    let report = pass(&root, &copy).await;
    assert_eq!(report.reclaimed, vec![kept]);
}

/// A reservation that does not decode cannot be rebuilt, so it is never
/// read as none.
#[tokio::test]
async fn a_damaged_reservation_is_an_error_and_holds_its_copy() {
    let root = Root::new();
    let (_copies, old, new) = rotated(&root, 2).await;
    let kept = kept_dir(&root).join(format!("0.{old:016x}"));
    std::fs::write(kept.join(reserved::FILE_NAME), b"not a reservation").expect("damage");
    assert!(highest_reserved(&root.shard_dir()).is_err());
    fill(&new.log, 1, 0, 2).await;
    commit(&new.log, 2, 2).await;

    let mine = reserved::load(&root.shard_dir())
        .expect("load")
        .expect("the current copy reserved");

    let report = pass(&root, &current(&new.log, 0)).await;
    assert_eq!(report.held.len(), 1, "{report:?}");
    assert_eq!(report.held[0].reason, HeldReason::Unreadable);
    // Unknown, never a number: the rule needs the kept value read whole.
    assert_eq!(
        report.held[0].reserved,
        Some(HeldReservations {
            kept: ReservationRead::Unreadable,
            current: ReservationRead::At(mine),
        })
    );
    let line = report.held[0].to_string();
    assert!(
        line.contains(&format!("raft-reserved kept unreadable, current {mine}")),
        "{line}"
    );
    assert!(kept.is_dir());
}

/// A crash in the new copy's reservation write leaves only the temporary.
/// That directory is not kept, and the next rotation still carries the kept
/// copy's reservation.
#[tokio::test]
async fn a_reservation_temporary_left_by_a_crash_is_not_kept() {
    let root = Root::new();
    let dir = root.shard_dir();
    let copies = root.open();
    let first = copies
        .open_copy(SHARD, &dir, "t/ns/orders/0", config())
        .await
        .expect("open");
    fill(&first.log, 1, 0, 2).await;
    reserved::store(&dir, Index::new(5000)).expect("reserve");
    drop(copies);
    let second = rotate_again(&root, first).await;
    second.log.close().await.expect("close");

    std::fs::remove_dir_all(&dir).expect("crash");
    std::fs::create_dir_all(&dir).expect("dir");
    std::fs::write(
        crate::raft_log::state_file::temporary(&dir, reserved::FILE_NAME),
        b"half written",
    )
    .expect("temporary");
    let copies = root.open();
    let third = copies
        .open_copy(SHARD, &dir, "t/ns/orders/0", config())
        .await
        .expect("rotate");
    assert_eq!(
        third
            .rotation
            .as_ref()
            .map(|rotation| rotation.kept.clone()),
        Some(None)
    );
    assert_eq!(kept_copies(&dir).expect("kept").len(), 1);
    assert_eq!(reserved::load(&dir).expect("load"), Some(Index::new(5000)));
    third.log.close().await.expect("close");
}

/// **A copy's own reservation beside its own entries is not an earlier
/// copy.** Every copy reserves what it writes, so only a reservation in a
/// directory with no entry, which a rotation carried, or a kept copy says
/// a group reached this shard before.
#[tokio::test]
async fn only_a_carried_reservation_says_the_shard_was_reached_before() {
    let spacing = config().index_spacing_bytes;
    let unrotated = Root::new();
    let dir = unrotated.shard_dir();
    let copies = unrotated.open();
    let opened = copies
        .open_copy(SHARD, &dir, "t/ns/orders/0", config())
        .await
        .expect("open");
    fill(&opened.log, 1, 0, 2).await;
    assert!(reserved::load(&dir).expect("load").is_some());
    assert!(
        !reached_before(&dir, spacing).expect("read"),
        "its own entries"
    );
    opened.log.close().await.expect("close");
    drop(copies);

    let root = Root::new();
    let dir = root.shard_dir();
    let (_copies, _old, new) = rotated(&root, 2).await;
    assert!(reached_before(&dir, spacing).expect("read"), "a kept copy");
    let kept = new.rotation.clone().expect("rotated").kept.expect("kept");
    std::fs::remove_dir_all(&kept).expect("reclaim");
    assert!(
        reached_before(&dir, spacing).expect("read"),
        "the carried reservation, with no entry"
    );
    fill(&new.log, 1, 0, 2).await;
    assert!(
        !reached_before(&dir, spacing).expect("read"),
        "entries from a group"
    );
    new.log.close().await.expect("close");
}

/// **A crash between a new copy's reservation and its first entry's fsync
/// leaves a copy no group reached.** The reservation is its own, not a
/// carried one, so the shard forms as usual.
#[tokio::test]
async fn a_crash_before_the_first_entry_is_synced_leaves_a_copy_not_reached() {
    let root = Root::new();
    let dir = root.shard_dir();
    let copies = root.open();
    let opened = copies
        .open_copy(SHARD, &dir, "t/ns/orders/0", config())
        .await
        .expect("open");
    opened.log.close().await.expect("close");
    drop(copies);
    // What writer.rs leaves when the broker dies after the synced raise and
    // before the entry reaches the disk.
    reserved::store(&dir, Index::new(reserved::STEP)).expect("reserve");
    assert!(!reached_before(&dir, config().index_spacing_bytes).expect("read"));
}
