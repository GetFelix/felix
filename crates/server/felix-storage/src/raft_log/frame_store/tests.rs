//! The frame store's group commit, its written-commit hooks, and the vote
//! and commit id it keeps. The suites that run over every store are in
//! `raft_log/tests/suite.rs` and `raft_log/tests/both.rs`.

#[cfg(feature = "sim")]
mod crash_points;

use std::path::Path;
use std::time::Duration;

use futures_util::FutureExt;
use openraft::storage::{RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::VoteOf;
use openraft::vote::{RaftLeaderId, RaftVote};
use tempfile::tempdir;

use super::*;
use crate::raft_log::RaftLog;
use crate::raft_log::tests::writes::{append, append_flushed};
use crate::raft_log::tests::{Codec, Types, all, blank, frame_config, log_id, normal, open_frames};

const BOUND: Duration = Duration::from_secs(10);

type Raft = RaftLog<Types, Codec, FrameStore>;

fn open_store(dir: &Path, mode: FsyncMode) -> FrameStore {
    FrameStore::open(dir, "t/ns/raft/0", frame_config(mode)).expect("open")
}

/// A frame log that counts written entries, on a root whose run rotates on
/// a crash, as written commit needs.
fn open_written(root: &Path, mode: FsyncMode) -> Raft {
    crate::run_state::begin(root, true, None, None, || false, || [7; 16]).expect("begin");
    let store = open_store(&root.join("shard"), mode);
    RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process()).expect("a Raft log")
}

fn written(index: u64) -> FramePending {
    FramePending {
        target: index + 1,
        holds_trim: false,
    }
}

fn vote(term: u64, node: u64, committed: bool) -> VoteOf<Types> {
    let leader = <Types as openraft::RaftTypeConfig>::LeaderId::new(term, node);
    VoteOf::<Types>::from_leader_id(leader, committed)
}

/// **One sync answers every append waiting when it starts.** Waiters that
/// arrive while a sync holds the turn find the next one covered them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_sync_answers_every_waiting_append() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    append_flushed(&mut raft, &[blank(1, 0)]).await;

    let held = store.hold_syncs().await;
    let mut waiting = Vec::new();
    for index in 1..9 {
        let flushed = append(&mut raft, &[normal(1, index, "x")])
            .await
            .expect("append");
        let store = store.clone();
        waiting.push(tokio::spawn(async move {
            let synced = store.synced(&written(index)).await;
            flushed.await.and(synced.map_err(io::Error::other))
        }));
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(waiting.iter().all(|task| !task.is_finished()));
    let before = store.syncs();
    drop(held);
    for task in waiting {
        tokio::time::timeout(BOUND, task)
            .await
            .expect("answered")
            .expect("task")
            .expect("synced");
    }
    assert_eq!(store.syncs() - before, 1, "one sync for every waiter");
}

/// **An append's callback waits for the sync that covers it,** and
/// `flushed` rises only once that sync has returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_callback_and_flushed_wait_for_the_sync() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    append_flushed(&mut raft, &[blank(1, 0)]).await;

    let held = store.hold_syncs().await;
    let mut flushed = append(&mut raft, &[normal(1, 1, "a"), normal(1, 2, "b")])
        .await
        .expect("append");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        flushed.as_mut().now_or_never().is_none(),
        "fired before its sync"
    );
    assert_eq!(
        raft.positions().borrow().flushed.map(|at| at.index),
        Some(0)
    );
    drop(held);
    tokio::time::timeout(BOUND, flushed)
        .await
        .expect("fires after the sync")
        .expect("flushed");
    assert_eq!(
        raft.positions().borrow().flushed.map(|at| at.index),
        Some(2)
    );
}

/// **Under written commit the callback fires at the write, and `flushed`
/// waits for a sync.** Under `None` only an explicit sync comes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_written_commit_append_is_counted_at_once_and_flushed_after_the_sync() {
    let root = tempdir().expect("dir");
    let mut raft = open_written(root.path(), FsyncMode::None);
    let flushed = append(&mut raft, &[blank(1, 0), normal(1, 1, "a")])
        .await
        .expect("append");
    tokio::time::timeout(BOUND, flushed)
        .await
        .expect("the callback fires without a sync")
        .expect("callback");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(raft.positions().borrow().flushed, None);
    assert_eq!(raft.frame_store().syncs(), 0);

    RaftStore::sync(raft.frame_store()).await.expect("sync");
    let mut positions = raft.positions();
    tokio::time::timeout(
        BOUND,
        positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == 1)),
    )
    .await
    .expect("flushed follows the sync")
    .expect("open");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_periodic_sync_raises_flushed() {
    let root = tempdir().expect("dir");
    let mode = FsyncMode::Periodic {
        interval: Duration::from_millis(20),
    };
    let mut raft = open_written(root.path(), mode);
    append(&mut raft, &[blank(1, 0), normal(1, 1, "a")])
        .await
        .expect("append")
        .await
        .expect("callback");
    let mut positions = raft.positions();
    tokio::time::timeout(
        BOUND,
        positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == 1)),
    )
    .await
    .expect("flushed follows the periodic sync")
    .expect("open");
    assert_eq!(raft.shared.flushes.pushed(), 0, "the sync hook raised it");
}

/// **A trim is synced in every mode,** as on a record log: under `None`,
/// where nothing else syncs, `flushed` still reaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_trim_is_synced_under_written_commit() {
    let root = tempdir().expect("dir");
    let mut raft = open_written(root.path(), FsyncMode::None);
    append(&mut raft, &[blank(1, 0), normal(1, 1, "trim:1")])
        .await
        .expect("append")
        .await
        .expect("callback");
    let mut positions = raft.positions();
    tokio::time::timeout(
        BOUND,
        positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == 1)),
    )
    .await
    .expect("the trim's own sync raises flushed")
    .expect("open");
    assert!(raft.frame_store().syncs() > 0);
}

/// **A failed log stops its waiters instead of leaving them hung,** and
/// never raises the durable bound.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_poisoned_store_fails_its_waiters() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    let held = store.hold_syncs().await;
    let flushed = append(&mut raft, &[blank(1, 0)]).await.expect("append");
    store.poison("test".to_owned());
    drop(held);
    tokio::time::timeout(BOUND, flushed)
        .await
        .expect("answered")
        .expect_err("a stopped log syncs nothing");
    assert_eq!(raft.positions().borrow().flushed, None);
    assert!(store.synced_now(1).expect("stopped").is_err());
}

/// The vote and the commit id come back after a reopen, and a commit id
/// above what the log kept is lowered to its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_vote_and_commit_id_survive_a_reopen() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(
        &mut raft,
        &[blank(1, 0), normal(1, 1, "a"), normal(1, 2, "b")],
    )
    .await;
    raft.save_vote(&vote(1, 3, true)).await.expect("vote");
    raft.save_committed(Some(log_id(1, 2)))
        .await
        .expect("committed");
    drop(raft);

    let mut raft = open_frames(&dir);
    assert_eq!(
        raft.reader().read_vote().await.expect("vote"),
        Some(vote(1, 3, true))
    );
    assert_eq!(
        raft.read_committed().await.expect("committed"),
        Some(log_id(1, 2))
    );
    raft.save_vote(&vote(0, 3, false))
        .await
        .expect_err("a vote behind the held one");
    raft.save_vote(&vote(1, 4, false))
        .await
        .expect_err("another leader in a committed term");

    raft.truncate_after(Some(log_id(1, 0))).await.expect("cut");
    drop(raft);
    let mut raft = open_frames(&dir);
    assert_eq!(
        raft.read_committed().await.expect("committed"),
        Some(log_id(1, 0)),
        "lowered to the log's end"
    );
    assert_eq!(all(&raft).await.expect("read").len(), 1);
}
