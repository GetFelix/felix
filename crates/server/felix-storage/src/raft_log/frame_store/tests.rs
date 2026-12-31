//! The frame store's group commit, its written-commit hooks, and the vote
//! and commit id it keeps. The suites that run over every store are in
//! `raft_log/tests/suite.rs` and `raft_log/tests/both.rs`.

mod admission;
#[cfg(feature = "sim")]
mod crash_points;
#[cfg(feature = "sim")]
mod dropped_flush;
mod epoch_offsets;
mod head;
mod producers;
mod purge;
mod reads;
mod seal;
mod sealed_index;
mod writeback;

use crate::log::Index;
use std::path::Path;
use std::time::Duration;

use futures_util::FutureExt;
use openraft::storage::{RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::VoteOf;
use openraft::vote::{RaftLeaderId, RaftVote};
use tempfile::tempdir;

use super::writer::{AppendStep, apply_extensions};
use super::*;
use crate::log::RecordMark;
use crate::raft_log::RaftLog;
use crate::raft_log::tests::writes::{append, append_flushed};
use crate::raft_log::tests::{Codec, Types, all, blank, frame_config, log_id, normal, open_frames};

const BOUND: Duration = Duration::from_secs(10);

type Raft = RaftLog<Types, Codec, FrameStore>;

/// A store whose small segments roll often. An append at the ceiling, which
/// otherwise writes on, waits as long as a test may for the seal, so a slow sync on a
/// busy machine cannot push the writes past the ceiling and leave fewer
/// segments than the test counts on.
fn open_store(dir: &Path, mode: FsyncMode) -> FrameStore {
    let store = FrameStore::open(dir, "t/ns/raft/0", frame_config(mode)).expect("open");
    store.set_ceiling_wait_for_tests(BOUND);
    store
}

/// A store whose segments are too large to roll in a test. A flush held
/// back holds back a seal too, and appends past a pending seal's ceiling
/// wait for it, so a test that holds every flush while it appends uses
/// this.
fn open_store_unrolled(dir: &Path, mode: FsyncMode) -> FrameStore {
    let mut config = frame_config(mode);
    config.frames.segment_bytes = 1 << 20;
    FrameStore::open(dir, "t/ns/raft/0", config).expect("open")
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
        target: Index::new(index + 1),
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
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let mut raft = RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process())
        .expect("a Raft log");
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
        Some(Index::new(0))
    );
    drop(held);
    tokio::time::timeout(BOUND, flushed)
        .await
        .expect("fires after the sync")
        .expect("flushed");
    assert_eq!(
        raft.positions().borrow().flushed.map(|at| at.index),
        Some(Index::new(2))
    );
}

/// **Appends and reads go on while an fsync runs, and the sync counts only
/// what was written before it began.** The first fsync is held while entry
/// 2 is appended and entry 1 read; once it returns, the durable bound is
/// entry 1's end, and entry 2 waits for the next fsync.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_and_a_read_complete_while_an_fsync_is_held() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    append_flushed(&mut raft, &[blank(1, 0)]).await;

    store.hold_fsyncs();
    let started = store.fsyncs_started();
    let mut first = append(&mut raft, &[normal(1, 1, "a")])
        .await
        .expect("append");
    let reached = until(|| store.fsyncs_started() > started).await;
    // Bounded, and the gate opened before any assert, so a regression fails
    // here instead of hanging the runtime's blocking threads.
    let second = tokio::time::timeout(
        Duration::from_secs(2),
        append(&mut raft, &[normal(1, 2, "b")]),
    )
    .await;
    let mut reader = raft.get_log_reader().await;
    let read = tokio::time::timeout(Duration::from_secs(2), reader.try_get_log_entries(1..2)).await;
    if !(reached && second.is_ok() && read.is_ok()) {
        store.release_fsyncs();
    }
    assert!(reached, "the first sync never reached its fsync");
    let mut second = second
        .expect("an append waited for an fsync")
        .expect("append");
    let read = read.expect("a read waited for an fsync").expect("read");
    assert_eq!(
        read.iter()
            .map(|entry| entry.log_id.index)
            .collect::<Vec<_>>(),
        [1]
    );
    assert!(
        first.as_mut().now_or_never().is_none(),
        "fired before its fsync"
    );

    // Let the first fsync through and stop the one entry 2 starts.
    store.pass_fsyncs(1);
    let answered = tokio::time::timeout(BOUND, first).await;
    let next = until(|| store.fsyncs_started() > started + 1).await;
    let through = store.durable_next_index();
    let early = second.as_mut().now_or_never().is_some();
    store.release_fsyncs();
    answered.expect("fires after its fsync").expect("flushed");
    assert!(next, "entry 2 started no fsync of its own");
    assert_eq!(
        through,
        Index::new(2),
        "the durable bound passed what the fsync covered"
    );
    assert!(
        !early,
        "entry 2 was answered by an fsync that began before it"
    );
    tokio::time::timeout(BOUND, second)
        .await
        .expect("fires after its fsync")
        .expect("flushed");
    assert_eq!(store.durable_next_index(), Index::new(3));
}

/// **A cut during an fsync keeps that fsync from vouching for the ids the
/// cut freed, and the sync returns only once a later fsync covers its
/// target.** Ids 2 to 4 are cut and written again while an fsync that began
/// before the cut is held. When it returns the durable bound stays at the
/// cut, and the sync waits for a second fsync. Driven on the store, since a
/// Raft log does not cut while it waits on a flush.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_fsync_that_spans_a_cut_raises_nothing() {
    let dir = tempdir().expect("dir");
    // Unrolled: a roll's own flush could sync through 5 before the hold.
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 3).await;
    store.sync().await.expect("sync");
    put(&store, 3, 2).await;

    store.hold_fsyncs();
    let started = store.fsyncs_started();
    let syncing = tokio::spawn({
        let store = store.clone();
        async move { store.sync().await }
    });
    let reached = until(|| store.fsyncs_started() > started).await;
    let cut = tokio::time::timeout(Duration::from_secs(2), store.truncate(Index::new(2))).await;
    if cut.is_ok() {
        put(&store, 2, 3).await;
    }
    // Let the first fsync through, and hold the one after it.
    store.pass_fsyncs(1);
    let second = until(|| store.fsyncs_started() > started + 1).await;
    let through = store.durable_next_index();
    let early = syncing.is_finished();
    store.release_fsyncs();
    assert!(reached, "the sync never reached its fsync");
    cut.expect("a cut waited for an fsync").expect("cut");
    assert!(
        !early,
        "the sync returned before an fsync covered its target"
    );
    assert!(second, "the sync did not fsync again after the cut");
    assert_eq!(
        through,
        Index::new(2),
        "an fsync from before the cut vouched for an id written after it"
    );
    tokio::time::timeout(BOUND, syncing)
        .await
        .expect("synced")
        .expect("task")
        .expect("sync");
    assert_eq!(store.durable_next_index(), Index::new(5));
}

/// **A truncation below the log's first index is refused**, and the log
/// keeps every entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_truncation_below_the_first_index_is_refused() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 5).await;
    store.sync().await.expect("sync");
    store.trim_before(Index::new(3)).await.expect("purge");
    assert_eq!(store.inner.log.read().first_index(), Index::new(3));

    let err = store
        .truncate(Index::new(1))
        .await
        .expect_err("a truncation below the first index was taken");
    assert!(
        err.to_string().contains("below the log's first index"),
        "{err}"
    );
    assert_eq!(store.tail_index_now(), Index::new(5));
    assert_eq!(
        store.inner.log.read().last_held().map(|last| last.index),
        Some(Index::new(4))
    );
    store
        .truncate(Index::new(3))
        .await
        .expect("a truncation at the first index");
    assert_eq!(store.tail_index_now(), Index::new(3));
}

/// **Each position has an index form and an offset form.** The offset
/// forms follow the log through appends, a commit, a sync, a purge and a
/// reset, and read no disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn positions_are_reported_as_indexes_and_as_offsets() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    // Every entry takes one offset, so each pair is equal, but for a
    // commit a reset left below the log: its offset form stops at the
    // oldest offset. Checked at each step so a form that lags one move
    // shows.
    let check = |tail: u64, base: u64, committed: u64, durable: u64| {
        let committed_offset = committed.max(base);
        assert_eq!(
            RaftStore::tail_index_now(&store),
            Index::new(tail),
            "tail index"
        );
        assert_eq!(store.tail_offset_now(), tail, "tail offset");
        assert_eq!(
            RaftStore::base_index(&store),
            Index::new(base),
            "base index"
        );
        assert_eq!(store.base_offset(), base, "base offset");
        assert_eq!(
            store.committed_next_index(),
            Index::new(committed),
            "committed index"
        );
        assert_eq!(
            store.committed_offset(),
            committed_offset,
            "committed offset"
        );
        assert_eq!(
            store.durable_next_index(),
            Index::new(durable),
            "durable index"
        );
        assert_eq!(store.durable_offset(), durable, "durable offset");
        assert_eq!(
            store.saved_committed_offset(),
            store.saved_committed_next_index().get().max(base)
        );
    };
    check(0, 0, 0, 0);
    put(&store, 0, 3).await;
    check(3, 0, 0, 0);
    assert_eq!(
        RaftStore::next_offset_after(&store, Index::new(0)).expect("offset"),
        1
    );
    assert_eq!(
        RaftStore::next_offset_after(&store, Index::new(2)).expect("offset"),
        3
    );
    put(&store, 3, 3).await;
    store.sync().await.expect("sync");
    RaftStore::save_committed(&store, Index::new(3), 1)
        .await
        .expect("commit");
    check(6, 0, 4, 6);
    assert_eq!(
        RaftStore::next_offset_after(&store, Index::new(3)).expect("offset"),
        4
    );
    assert_eq!(
        RaftStore::next_offset_after(&store, Index::new(5)).expect("offset"),
        6
    );

    store.trim_before(Index::new(2)).await.expect("purge");
    assert_eq!(store.tail_offset_now(), 6);
    assert_eq!(store.durable_offset(), 6);

    store
        .reset_to(Index::new(100), 100, false)
        .await
        .expect("reset");
    check(100, 100, 4, 100);
    put(&store, 100, 2).await;
    check(102, 100, 4, 100);
    assert_eq!(
        RaftStore::next_offset_after(&store, Index::new(100)).expect("offset"),
        101
    );
}

/// **A conditional is decided at the offset its entry lands at.** In a log
/// whose offsets run behind its indexes, entry 10 lands at offset 4; decided
/// at its index it would be stored as a blank.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_decides_a_conditional_at_the_derived_offset() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    RaftStore::reset_to(&store, Index::new(10), 4, false)
        .await
        .expect("reset");
    let mut raft = RaftLog::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process())
        .expect("a Raft log");
    let entries = [normal(1, 10, "at:4"), blank(1, 11), normal(1, 12, "at:6")];
    append(&mut raft, &entries)
        .await
        .expect("append")
        .await
        .expect("flushed");
    assert_eq!(all(&raft).await.expect("read"), entries);
    assert_eq!(
        store.next_offset_after(Index::new(12)).expect("offset"),
        Some(7)
    );
    assert_eq!(
        store.next_offset_after(Index::new(10)).expect("offset"),
        Some(5)
    );
}

/// Close `store` and open its directory again.
async fn reopen(dir: &Path, store: FrameStore) -> FrameStore {
    store.close().await.expect("close");
    drop(store);
    open_store(dir, FsyncMode::OnCommit)
}

/// A store at offsets 6 behind its indexes, holding entries 10 to 29 with
/// entries up to 14 committed, reopened so only the entries from the commit
/// up have their offsets in memory.
async fn reopened_behind_its_commit(dir: &Path) -> FrameStore {
    let store = open_store(dir, FsyncMode::OnCommit);
    RaftStore::reset_to(&store, Index::new(10), 4, false)
        .await
        .expect("reset");
    put(&store, 10, 20).await;
    store.sync().await.expect("sync");
    RaftStore::save_committed(&store, Index::new(14), 1)
        .await
        .expect("commit");
    let store = reopen(dir, store).await;
    assert_eq!(store.committed_next_index(), Index::new(15));
    assert_eq!(store.committed_offset(), 9);
    assert!(store.inner.positions.known_from() > Index::new(11));
    store
}

/// **A reopened store reads an offset below its commit from the log.** The
/// entries below the commit are not in memory, so the offset comes from the
/// entry's frame, not from counting back from the tail.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_reopened_store_reads_an_offset_below_its_commit() {
    let dir = tempdir().expect("dir");
    let store = reopened_behind_its_commit(dir.path()).await;
    assert_eq!(
        store.next_offset_after(Index::new(11)).expect("offset"),
        Some(6)
    );
    assert_eq!(
        store.next_offset_after(Index::new(9)).expect("offset"),
        Some(4)
    );
    assert_eq!(
        store.next_offset_after(Index::new(28)).expect("offset"),
        Some(23)
    );
    assert_eq!(
        store.next_offset_after(Index::new(8)).expect("offset"),
        None
    );
}

/// **A read of an entry a purge took answers that the log no longer holds
/// it**, so a lookup that saw the base before the purge places its index
/// below the log, not at the new oldest offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_offset_read_after_a_purge_finds_the_entry_gone() {
    let dir = tempdir().expect("dir");
    let store = reopened_behind_its_commit(dir.path()).await;
    assert_eq!(
        store.inner.read_offset(Index::new(12)).expect("read"),
        Some(6)
    );
    RaftStore::save_committed(&store, Index::new(28), 1)
        .await
        .expect("commit");
    store.trim_before(Index::new(25)).await.expect("purge");
    assert!(
        RaftStore::base_index(&store) > Index::new(12),
        "the purge dropped nothing"
    );
    assert_eq!(store.inner.read_offset(Index::new(12)).expect("read"), None);
    assert_eq!(
        store.inner.next_offset_at(Index::new(12)),
        store.base_offset()
    );
}

/// **A truncation below the commit is refused**, as a record log refuses
/// it, and the log keeps every entry. A cut at the commit is taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_truncation_below_the_commit_is_refused() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 6).await;
    RaftStore::save_committed(&store, Index::new(3), 1)
        .await
        .expect("commit");

    let err = store
        .truncate(Index::new(2))
        .await
        .expect_err("a truncation below the commit was taken");
    assert!(
        matches!(
            err,
            StorageError::BelowCommit {
                offset: 2,
                commit: 4
            }
        ),
        "{err}"
    );
    assert_eq!(store.tail_index_now(), Index::new(6));
    store
        .truncate(Index::new(4))
        .await
        .expect("a truncation at the commit");
    assert_eq!(store.tail_index_now(), Index::new(4));
}

/// **A roll during an fsync does not let the bound pass what was synced.**
/// The held fsync covers the old active segment; frames appended after it
/// roll into new segments no fsync of theirs has covered yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_roll_during_an_fsync_keeps_the_bound_at_what_it_covered() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 1).await;
    store.sync().await.expect("sync");
    put(&store, 1, 1).await;
    // A roll before the hold starts a flush of its own, which can sync
    // through the tail first and leave the explicit sync nothing to fsync.
    assert_eq!(store.seals(), 0, "rolled before the fsync was held");

    store.hold_fsyncs();
    let started = store.fsyncs_started();
    let syncing = tokio::spawn({
        let store = store.clone();
        async move { store.sync().await }
    });
    let reached = until(|| store.fsyncs_started() > started).await;
    // One roll: a second would wait for the first one's seal, which the
    // held fsync holds back.
    let mut tail = 2;
    while store.seals() == 0 && tail < 30 {
        put(&store, tail, 1).await;
        tail += 1;
    }
    let rolled = store.seals() > 0;
    store.pass_fsyncs(1);
    let answered = tokio::time::timeout(BOUND, syncing).await;
    let through = store.durable_next_index();
    store.release_fsyncs();
    assert!(reached, "the sync never reached its fsync");
    assert!(rolled, "the appends did not roll a segment");
    answered.expect("synced").expect("task").expect("sync");
    assert_eq!(
        through,
        Index::new(2),
        "the bound passed what the held fsync covered"
    );
    store.sync().await.expect("sync");
    assert_eq!(store.durable_next_index(), Index::new(tail));
}

/// Append `count` one-record entries at `first`, written by generation 1.
async fn put(store: &FrameStore, first: u64, count: u64) {
    let records = (0..count)
        .map(|_| AppendRecord {
            payload: bytes::Bytes::from_static(b"x"),
            timestamp_micros: 0,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        })
        .collect();
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(first), records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(
        appended.is_some(),
        "an append at {first} did not follow the log"
    );
}

/// 2 MiB more as four entries from index `at`, in one append.
async fn put_big(store: &FrameStore, at: u64) {
    let records = (0..4)
        .map(|_| AppendRecord {
            payload: bytes::Bytes::from(vec![7_u8; 512 * 1024]),
            timestamp_micros: 0,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        })
        .collect();
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    store
        .append_pending_at_timed(Index::new(at), records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append")
        .expect("followed the log");
}

/// Poll `done` for up to [`BOUND`].
async fn until(done: impl Fn() -> bool) -> bool {
    let deadline = tokio::time::Instant::now() + BOUND;
    while !done() {
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    true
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
        positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == Index::new(1))),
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
        positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == Index::new(1))),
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
        positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == Index::new(1))),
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
    assert!(store.synced_now(Index::new(1)).expect("stopped").is_err());
}

/// **A poisoned frame log forgets the boot,** as a record log's poison does: a
/// crash after it may have lost entries the log acknowledged, so the next
/// start must not keep the storage id.
#[test]
fn a_poisoned_store_forgets_the_boot() {
    let root = tempdir().expect("root");
    let begun = crate::run_state::begin(
        root.path(),
        true,
        None,
        Some(crate::run_state::BootId::from_bytes([1; 16])),
        || false,
        || [7; 16],
    )
    .expect("begin");
    crate::run_state::watch_poison(root.path());
    let store = open_store(&root.path().join("shard"), FsyncMode::None);
    store.poison("test".to_owned());
    assert_eq!(
        crate::run_state::read(root.path(), begun.id).expect("read"),
        crate::run_state::LastRun::Crashed {
            relaxed: true,
            boot: None
        }
    );
}

/// **A saved commit at or below the purged id survives a reopen.** A
/// re-form start saves the commit there for the vouch rule (#2640); held as
/// 0, the next save would write a lower one over it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_at_the_purged_id_is_kept_at_open() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(
        &mut raft,
        &[
            blank(1, 0),
            normal(1, 1, "a"),
            normal(1, 2, "b"),
            normal(1, 3, "c"),
        ],
    )
    .await;
    raft.save_committed(Some(log_id(1, 2)))
        .await
        .expect("committed");
    raft.frame_store().commit_written().await;
    raft.purge(log_id(1, 2)).await.expect("purge");
    let saved = saved_committed(dir.path()).expect("saved");
    assert_eq!(saved.0, Index::new(3));
    raft.frame_store().crash_for_tests();
    drop(raft);

    let mut raft = open_frames(&dir);
    assert_eq!(raft.frame_store().committed(), saved);
    assert_eq!(
        raft.read_committed().await.expect("committed"),
        Some(log_id(1, 2)),
        "read back as the purged id"
    );
    raft.save_committed(Some(log_id(1, 1)))
        .await
        .expect("committed");
    assert_eq!(saved_committed(dir.path()).expect("saved"), saved);
}

/// A commit the interval held back is written once it passes and at close,
/// so a group that goes quiet leaves the file at its last commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_held_back_by_the_interval_is_written_later_and_at_close() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries: Vec<_> = (0..6).map(|index| normal(1, index, "x")).collect();
    append_flushed(&mut raft, &entries).await;
    raft.save_committed(Some(log_id(1, 1)))
        .await
        .expect("first");
    raft.frame_store().commit_written().await;
    raft.save_committed(Some(log_id(1, 3)))
        .await
        .expect("second");
    // The second came inside the interval, so only the first is on disk.
    assert_eq!(saved_committed(dir.path()).expect("saved").0, Index::new(2));

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while saved_committed(dir.path()).expect("saved").0 < Index::new(4) {
        assert!(tokio::time::Instant::now() < deadline, "never written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    raft.save_committed(Some(log_id(1, 5)))
        .await
        .expect("third");
    assert_eq!(saved_committed(dir.path()).expect("saved").0, Index::new(4));
    raft.frame_store().close().await.expect("close");
    assert_eq!(
        saved_committed(dir.path()).expect("saved").0,
        Index::new(6),
        "the close writes the last commit"
    );
}

/// **`save_committed` never waits on the commit file's write.** openraft
/// awaits it before it applies, so a leader whose disk is slow or failing
/// would otherwise hold back, or stop before answering, an entry its
/// followers already hold. The write is held here by the fence, which every
/// change to the directory takes; it lands once that goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_commit_save_returns_while_its_write_is_held() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    let (held, release) = (std::sync::mpsc::channel(), std::sync::mpsc::channel::<()>());
    let holder = std::thread::spawn({
        let inner = Arc::clone(&store.inner);
        move || {
            let _fence = inner.fence.write();
            held.0.send(()).expect("held");
            let _ = release.1.recv();
        }
    });
    held.1.recv().expect("the fence is held");
    let saved = tokio::time::timeout(
        Duration::from_secs(2),
        RaftStore::save_committed(&store, Index::new(4), 1),
    )
    .await;
    drop(release.0);
    holder.join().expect("holder");
    saved
        .expect("the save waited on the commit file's write")
        .expect("save");
    assert_eq!(RaftStore::committed(&store), (Index::new(5), 1));
    assert!(
        until(|| saved_committed(dir.path()).is_ok_and(|saved| saved == (Index::new(5), 1))).await,
        "the commit was never written"
    );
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
    raft.frame_store().commit_written().await;
    raft.frame_store().crash_for_tests();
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

    // A cut below the commit is refused, so the file is what names an id
    // past the log, as a crash that took the tail after it was saved would.
    raft.frame_store().crash_for_tests();
    drop(raft);
    let (offset, generation) = saved_committed(dir.path()).expect("saved");
    store_committed(dir.path(), offset.forward(5), generation).expect("store");
    let mut raft = open_frames(&dir);
    assert_eq!(
        raft.read_committed().await.expect("committed"),
        Some(log_id(1, 2)),
        "lowered to the log's end"
    );
    assert_eq!(all(&raft).await.expect("read").len(), 3);
}

/// **A small append that fits the active segment is written on the
/// caller's thread**, as a record log writes one. A large one, or one that
/// finds the log's lock taken, goes to the blocking pool and still lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_small_append_is_written_inline_and_the_rest_on_the_pool() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let inline = || store.inner.inline_appends.load(Ordering::Relaxed);

    put(&store, 0, 4).await;
    assert_eq!(inline(), 1, "a small append is written inline");

    let large = vec![AppendRecord {
        payload: bytes::Bytes::from(vec![b'x'; 200 << 10]),
        timestamp_micros: 0,
        mark: RecordMark::None,
        publisher: None,
        headers: None,
    }];
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(4), large, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(appended.is_some());
    assert_eq!(inline(), 1, "a large append goes to the pool");

    let held = store.inner.log.read();
    let waiting = tokio::spawn({
        let store = store.clone();
        async move { put(&store, 5, 1).await }
    });
    // Blocks this worker, not the one the append runs on.
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !waiting.is_finished(),
        "the append waits for the lock on the pool"
    );
    drop(held);
    tokio::time::timeout(BOUND, waiting)
        .await
        .expect("the append lands once the lock is free")
        .expect("task");
    assert_eq!(
        inline(),
        1,
        "an append that finds the lock taken goes to the pool"
    );
    assert_eq!(store.inner.log.read().next_index(), Index::new(6));

    // The producers table is held through an fsync by a snapshot install,
    // so an inline append that finds it taken goes to the pool as well.
    let held = store.inner.producers.lock();
    let waiting = tokio::spawn({
        let store = store.clone();
        async move { put(&store, 6, 1).await }
    });
    std::thread::sleep(Duration::from_millis(50));
    assert!(
        !waiting.is_finished(),
        "the append waits for the producers on the pool"
    );
    drop(held);
    tokio::time::timeout(BOUND, waiting)
        .await
        .expect("the append lands once the producers are free")
        .expect("task");
    assert_eq!(
        inline(),
        1,
        "an append that finds the producers taken goes to the pool"
    );
    assert_eq!(store.inner.log.read().next_index(), Index::new(7));
}

/// **An append's clock splits a slow write from a wait** (#4050), inline and
/// on the pool: the warning about a slow append says which it was, and a
/// slow disk must not read as a busy thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_reports_its_write_and_its_wait() {
    const SLOW: Duration = Duration::from_millis(80);
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let append = |at: u64, bytes: usize| {
        let store = store.clone();
        async move {
            let clock = Arc::new(WriteClock::default());
            let record = AppendRecord {
                payload: bytes::Bytes::from(vec![b'x'; bytes]),
                timestamp_micros: 0,
                mark: RecordMark::None,
                publisher: None,
                headers: None,
            };
            let writers = WrittenBy::Writers(vec![crate::log::Epoch {
                generation: 1,
                start_offset: 0,
            }]);
            store
                .append_pending_at_timed(Index::new(at), vec![record], writers, Some(&clock))
                .await
                .map_err(|_| "refused")
                .expect("append")
                .expect("followed the log");
            clock.read()
        }
    };

    let inline = store.inner.inline_appends.load(Ordering::Relaxed);
    store.delay_next_write(SLOW);
    let (waited, wrote) = append(0, 1).await;
    assert_eq!(
        store.inner.inline_appends.load(Ordering::Relaxed),
        inline + 1
    );
    assert!(wrote >= SLOW, "inline: wrote {wrote:?}, waited {waited:?}");
    assert!(waited < SLOW, "inline: wrote {wrote:?}, waited {waited:?}");

    store.delay_next_write(SLOW);
    let (_, wrote) = append(1, 200 << 10).await;
    assert!(wrote >= SLOW, "on the pool: wrote {wrote:?}");

    // The time is a wait, not a write, while a lock is held against it.
    for (at, lock) in [(2, "log"), (3, "producers")] {
        let log = (lock == "log").then(|| store.inner.log.read());
        let producers = (lock == "producers").then(|| store.inner.producers.lock());
        let waiting = tokio::spawn(append(at, 1));
        // Blocks this worker, not the one the append runs on.
        std::thread::sleep(SLOW);
        drop((log, producers));
        let (waited, wrote) = waiting.await.expect("task");
        assert!(
            waited >= SLOW / 2 && wrote < SLOW / 2,
            "{lock}: wrote {wrote:?}, waited {waited:?}"
        );
    }
}

/// An inline append that finds a lock taken after its write waits for it on
/// the caller's thread, and that is a wait too, not the disk's time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_inline_append_reports_a_lock_after_its_write_as_a_wait() {
    const HELD: Duration = Duration::from_millis(80);
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let clock = Arc::new(WriteClock::default());
    let trim = AppendRecord {
        payload: bytes::Bytes::new(),
        timestamp_micros: 0,
        mark: RecordMark::Trim { floor: 0 },
        publisher: None,
        headers: None,
    };
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);

    // A trim takes the head's lock once it is written.
    let head = store.inner.head.lock();
    let appending = tokio::spawn({
        let (store, clock) = (store.clone(), Arc::clone(&clock));
        async move {
            store
                .append_pending_at_timed(Index::new(0), vec![trim], writers, Some(&clock))
                .await
                .map_err(|_| "refused")
                .expect("append")
                .expect("followed the log");
        }
    });
    // Blocks this worker, not the one the append runs on.
    std::thread::sleep(HELD);
    drop(head);
    appending.await.expect("task");

    assert_eq!(store.inner.inline_appends.load(Ordering::Relaxed), 1);
    let (waited, wrote) = clock.read();
    assert!(
        waited >= HELD / 2 && wrote < HELD / 2,
        "wrote {wrote:?}, waited {waited:?}"
    );
}

/// **A close waits for a write already past its check.** Once the close
/// returns, the store changes nothing in its directory: a purge's removal
/// that outlived the close would unlink segments that a later open, or a
/// copy of the closed log, holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[expect(
    clippy::await_holding_lock,
    reason = "the seal lock is held on purpose, to stop a purge part way"
)]
async fn nothing_reaches_the_directory_after_a_close() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 5).await;
    store.sync().await.expect("sync");
    let segments = {
        let dir = dir.path().to_path_buf();
        move || {
            let mut names: Vec<_> = crate::fs::read_dir(&dir)
                .expect("dir")
                .map(|entry| entry.expect("entry").file_name())
                .filter(|name| {
                    crate::segment::frame::parse_frame_segment_file_name(
                        name.to_str().expect("name"),
                    )
                    .is_some()
                })
                .collect();
            names.sort();
            names
        }
    };
    let before = segments();

    // The purge passes its check, then waits for the seal lock, which a
    // close does not take.
    let held = store.inner.seal.lock();
    let purge = tokio::spawn({
        let store = store.clone();
        async move { store.trim_before(Index::new(3)).await }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let closing = tokio::spawn({
        let store = store.clone();
        let segments = segments.clone();
        async move {
            store.close().await.expect("close");
            segments()
        }
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(held);
    let at_close = tokio::time::timeout(BOUND, closing)
        .await
        .expect("closed")
        .expect("task");
    let _ = tokio::time::timeout(BOUND, purge)
        .await
        .expect("purged")
        .expect("task");
    assert_eq!(
        segments(),
        at_close,
        "the store unlinked a segment after its close returned"
    );
    assert!(
        at_close.len() < before.len(),
        "the purge removed nothing: {before:?}"
    );
}

/// What a flush records, by metric name: histogram samples and counter
/// totals.
#[derive(Default)]
struct Flushes(std::sync::Arc<parking_lot::Mutex<std::collections::HashMap<String, Vec<f64>>>>);

struct Sample(
    String,
    std::sync::Arc<parking_lot::Mutex<std::collections::HashMap<String, Vec<f64>>>>,
);

impl metrics::HistogramFn for Sample {
    fn record(&self, value: f64) {
        self.1.lock().entry(self.0.clone()).or_default().push(value);
    }
}

impl metrics::CounterFn for Sample {
    fn increment(&self, value: u64) {
        self.1
            .lock()
            .entry(self.0.clone())
            .or_default()
            .push(value as f64);
    }

    fn absolute(&self, _: u64) {}
}

impl metrics::Recorder for Flushes {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }
    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        let sample = Sample(key.name().to_string(), std::sync::Arc::clone(&self.0));
        metrics::Counter::from_arc(std::sync::Arc::new(sample))
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        key: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        let sample = Sample(key.name().to_string(), std::sync::Arc::clone(&self.0));
        metrics::Histogram::from_arc(std::sync::Arc::new(sample))
    }
}

/// **A flush is counted as a record log counts one**, so a broker on frame
/// logs reports its device flushes and the group-commit fan-in.
#[test]
fn a_flush_records_the_storage_flush_metrics() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    runtime.block_on(put(&store, 0, 3));
    let flushes = Flushes::default();
    metrics::with_local_recorder(&flushes, || store.inner.sync_now().expect("sync"));
    let seen = flushes.0.lock();
    assert_eq!(seen.get(crate::metrics_names::SYNC_TOTAL), Some(&vec![1.0]));
    assert_eq!(
        seen.get(crate::metrics_names::SYNC_BATCH_APPENDS),
        Some(&vec![3.0]),
        "the fan-in counts the records the flush covered"
    );
    assert!(seen.contains_key(crate::metrics_names::SYNC_DURATION_SECONDS));
    drop(seen);

    // Two appends before the next flush: it counts both, and only them.
    // A new leader's blank is an entry but holds no record.
    runtime.block_on(put(&store, 3, 2));
    let blank = AppendRecord {
        payload: bytes::Bytes::new(),
        timestamp_micros: 0,
        mark: RecordMark::GenerationStart,
        publisher: None,
        headers: None,
    };
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = runtime
        .block_on(store.append_pending_at_timed(Index::new(5), vec![blank], writers, None))
        .map_err(|_| "refused")
        .expect("append");
    assert!(appended.is_some());
    runtime.block_on(put(&store, 6, 1));
    metrics::with_local_recorder(&flushes, || store.inner.sync_now().expect("sync"));
    assert_eq!(
        flushes
            .0
            .lock()
            .get(crate::metrics_names::SYNC_BATCH_APPENDS),
        Some(&vec![3.0, 3.0])
    );
}

/// **A frame log counts its appends as a record log does**, per write and by
/// record: a blank holds none, and a batch entry holds several.
#[test]
fn an_append_records_the_storage_append_metrics() {
    use crate::metrics_names::{APPEND_BATCH_RECORDS, APPEND_BYTES_TOTAL, APPEND_RECORDS_TOTAL};
    use crate::segment::frame::{Frame, FrameBody, FrameKind, FrameRecord};

    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let mut log = store.inner.log.write();
    let frame = |index: u64, offset: u64, records: usize| Frame {
        switched: false,
        kind: match records {
            0 => FrameKind::Blank,
            _ => FrameKind::Data { producer: None },
        },
        index: Index::new(index),
        generation: 1,
        base_offset: offset,
        body: match records {
            0 => FrameBody::Opaque(bytes::Bytes::from(1u64.to_be_bytes().to_vec())),
            _ => FrameBody::Records(vec![
                FrameRecord {
                    timestamp_micros: 0,
                    payload: bytes::Bytes::from_static(b"x"),
                    headers: None,
                    publisher: None,
                };
                records
            ]),
        },
    };
    let (index, offset) = (log.next_index().get(), log.next_offset());
    let first = [frame(index, offset, 1), frame(index + 1, offset + 1, 0)];
    // The blank takes an offset, and is still no record.
    let after_blank = crate::segment::frame::offset_after(offset + 1, 0, false).expect("offset");
    let second = [frame(index + 2, after_blank, 3)];
    let last = crate::segment::frame::offset_after(after_blank, 3, false).expect("offset");
    let only_blank = [frame(index + 3, last, 0)];
    let bytes: Vec<f64> = [&first[..], &second[..], &only_blank[..]]
        .iter()
        .map(|frames| frames.iter().map(Frame::encoded_len).sum::<u64>() as f64)
        .collect();

    let appends = Flushes::default();
    metrics::with_local_recorder(&appends, || {
        log.append(&first).expect("append");
        log.append(&second).expect("append");
        log.append(&only_blank).expect("append");
    });
    let seen = appends.0.lock();
    assert_eq!(seen.get(APPEND_RECORDS_TOTAL), Some(&vec![1.0, 3.0]));
    assert_eq!(seen.get(APPEND_BATCH_RECORDS), Some(&vec![1.0, 3.0]));
    assert_eq!(seen.get(APPEND_BYTES_TOTAL), Some(&bytes));
}

/// One record, as [`put`] writes it.
fn one_record(mark: RecordMark) -> AppendRecord {
    AppendRecord {
        payload: bytes::Bytes::from_static(b"x"),
        timestamp_micros: 0,
        mark,
        publisher: None,
        headers: None,
    }
}

/// Append the borrowed frames a broker's append builds from `records`, and
/// return what was recorded and the bytes the segment grew by.
fn count_append(store: &FrameStore, records: &[AppendRecord]) -> (Flushes, f64) {
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let mut log = store.inner.log.write();
    let start = (log.next_offset(), log.next_switched());
    let frames = super::writer::frames(records, log.next_index(), start, &writers).expect("frames");
    let before = log.active().size_bytes();
    let appends = Flushes::default();
    metrics::with_local_recorder(&appends, || log.append(&frames).expect("append"));
    let grew = (log.active().size_bytes() - before) as f64;
    (appends, grew)
}

/// **The broker's borrowed frames are counted as owned ones are**: a blank
/// holds no record, and a batch entry each of its own.
#[test]
fn an_append_of_borrowed_frames_counts_their_records() {
    use crate::metrics_names::{APPEND_BATCH_RECORDS, APPEND_BYTES_TOTAL, APPEND_RECORDS_TOTAL};

    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let mut packed = crate::segment::frame::PackedRecords::with_capacity(2, 2);
    for payload in [b"a", b"b"] {
        packed.push(0, payload, None, None);
    }
    let (count, payload) = packed.finish();
    let batch = AppendRecord {
        payload,
        ..one_record(RecordMark::Batch(crate::log::EntryBatch {
            count,
            sequenced: false,
            producer_id: 0,
            sequence: 0,
        }))
    };
    let blank = AppendRecord {
        payload: bytes::Bytes::new(),
        ..one_record(RecordMark::GenerationStart)
    };
    let (appends, grew) = count_append(&store, &[one_record(RecordMark::None), blank, batch]);
    let seen = appends.0.lock();
    assert_eq!(seen.get(APPEND_RECORDS_TOTAL), Some(&vec![3.0]));
    assert_eq!(seen.get(APPEND_BATCH_RECORDS), Some(&vec![3.0]));
    assert_eq!(seen.get(APPEND_BYTES_TOTAL), Some(&vec![grew]));
}

/// **A sealed segment's append counts the seal tag**, which is on disk.
#[test]
fn a_sealed_append_counts_the_bytes_written_tag_included() {
    use crate::metrics_names::APPEND_BYTES_TOTAL;

    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let mut config = frame_config(FsyncMode::OnCommit);
    config.frames.segment_bytes = 1 << 20;
    config.frames.keys = Some(crate::raft_log::frame_log::SegmentKeys::new(
        crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    ));
    let sealed_dir = tempdir().expect("dir");
    let sealed = FrameStore::open(sealed_dir.path(), "t/ns/raft/0", config).expect("open");
    let clear_dir = tempdir().expect("dir");
    let clear = open_store_unrolled(clear_dir.path(), FsyncMode::OnCommit);

    let record = [one_record(RecordMark::None)];
    let (_, clear_grew) = count_append(&clear, &record);
    let (appends, grew) = count_append(&sealed, &record);
    assert_eq!(
        grew,
        clear_grew + crate::segment::frame::SEAL_TAG_LEN as f64
    );
    assert_eq!(appends.0.lock().get(APPEND_BYTES_TOTAL), Some(&vec![grew]));
}

/// **A write the disk refused counts nothing.** The fault is process-wide, so
/// it is armed in a child process that runs only this test.
#[test]
fn a_failed_append_counts_nothing() {
    const CHILD: &str = "FELIX_TEST_FAILED_APPEND_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let name = std::thread::current().name().expect("name").to_owned();
        let out = std::process::Command::new(std::env::current_exe().expect("exe"))
            .args([name.as_str(), "--exact", "--nocapture"])
            .env(CHILD, "1")
            .output()
            .expect("run");
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success() && text.contains("1 passed"),
            "{text}{}",
            String::from_utf8_lossy(&out.stderr)
        );
        return;
    }
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let records = [one_record(RecordMark::None)];
    let mut log = store.inner.log.write();
    let start = (log.next_offset(), log.next_switched());
    let frames =
        super::writer::frames(&records, log.next_index(), start, &writers).expect("frames");
    let appends = Flushes::default();
    crate::fault::set_write_failure(crate::fault::WriteFailure::Io);
    let failed = metrics::with_local_recorder(&appends, || log.append(&frames));
    crate::fault::set_write_failure(crate::fault::WriteFailure::None);
    failed.expect_err("the write was refused");
    assert!(appends.0.lock().is_empty(), "{:?}", appends.0.lock());
}

/// **A new segment and its spare start with a small reservation**, not a
/// whole segment's blocks, which hundreds of shards on one disk would run
/// out of.
#[test]
fn a_new_segment_reserves_a_megabyte_at_most() {
    let mut config = frame_config(FsyncMode::OnCommit);
    config.frames.segment_bytes = 256 << 20;
    config.frames.preallocate = true;
    let dir = tempdir().expect("dir");
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open");
    let log = store.inner.log.read();
    assert_eq!(log.active().reserved_bytes(), 1 << 20);
}

/// **A poisoned log still serves reads**, as a record log does, so a
/// member stopped by a failed flush can still be read for what it holds.
/// A closed one refuses them.
#[tokio::test]
async fn a_poisoned_log_serves_reads_and_a_closed_one_refuses_them() {
    use crate::log::AppendOnlyLog;
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 3).await;
    store.inner.poison("a test".to_string());
    let range = ReadRange {
        start: 0,
        max_bytes: 1 << 20,
    };
    let page = AppendOnlyLog::read_range(&store, range.clone())
        .await
        .expect("a poisoned log reads");
    assert_eq!(page.records.len(), 3);
    store
        .close()
        .await
        .expect_err("a poisoned close reports the poison");
    AppendOnlyLog::read_range(&store, range)
        .await
        .expect_err("a closed log refuses reads");
}

/// **An append never reserves blocks itself.** It holds the log's write
/// lock, which reads and the flusher wait on, so the reservation it brings
/// due is made on the blocking pool after it, and the segment's reserved
/// blocks still grow as it fills.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_leaves_its_reservation_to_the_blocking_pool() {
    let mut config = frame_config(FsyncMode::OnCommit);
    config.frames.segment_bytes = 64 << 20;
    config.frames.preallocate = true;
    let dir = tempdir().expect("dir");
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open");
    let writers = || {
        WrittenBy::Writers(vec![crate::log::Epoch {
            generation: 1,
            start_offset: 0,
        }])
    };
    let before = store.inner.log.read().active().reserved_bytes();
    let reserved = crate::io::PREALLOCATIONS.with(std::cell::Cell::get);
    // The spare `open` builds and any reservation take the log's write lock
    // on the pool, which turns an inline append away. Both run under
    // `spare_build`, so holding it keeps them out until the appends finish.
    let pool = store.inner.spare_build.lock();
    // On this thread, without an await, so the count is this thread's.
    for index in 0..12 {
        let record = AppendRecord {
            payload: bytes::Bytes::from(vec![b'x'; 100 << 10]),
            timestamp_micros: 0,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        };
        let step = store
            .inner
            .append_inline(Index::new(index), vec![record], writers(), None)
            .map_err(|_| "not inline")
            .expect("inline");
        assert!(matches!(step, Ok(AppendStep::Done(..))));
    }
    assert_eq!(
        crate::io::PREALLOCATIONS.with(std::cell::Cell::get),
        reserved,
        "an append reserved blocks on its own thread"
    );
    assert!(store.inner.log.read().active().reserved_bytes() > before);
    drop(pool);
    apply_extensions(&store.inner);
    assert!(
        until(|| store.inner.extensions_applied.load(Ordering::Relaxed) > 0).await,
        "the pool made the reservation"
    );
}

/// A restore point is an index, so the log's index range bounds it, not its
/// offsets. Entries 4 to 7 hold offsets 2 to 6, entry 5 two of them: the
/// log's next index 8 is its tail and 9 is past it, though offset 7 ends the
/// log. Index 4, its first, has offset 2 at the base.
#[tokio::test]
async fn a_restore_point_is_bounded_by_the_logs_indexes() {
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
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    store
        .reset_to_at_for_tests(Index::new(4), 2)
        .await
        .expect("reset");
    store
        .append_for_tests(Index::new(4), records(1), 1)
        .await
        .expect("entry 4");
    store
        .append_batch_for_tests(Index::new(5), records(2), 1)
        .await
        .expect("batch");
    store
        .append_for_tests(Index::new(6), records(2), 1)
        .await
        .expect("entries 6, 7");

    let past = store.restore_to(Index::new(9), None).await;
    assert!(
        matches!(past, Err(StorageError::OutsideLog { .. })),
        "{past:?}"
    );
    store
        .restore_to(Index::new(8), None)
        .await
        .expect("the tail is in the log");
    assert_eq!(RaftStore::committed(&store).0, Index::new(8));
    assert_eq!(store.tail_index_now(), Index::new(8));
    store
        .restore_to(Index::new(4), Some(1))
        .await
        .expect("the first index is in the log");
    assert_eq!(store.tail_index_now(), Index::new(4));
    store.close().await.expect("close");
}

/// **A wait for a record offset to be durable syncs the entry holding it.**
/// Past the offset-rule marker entries that hold no record take no offset,
/// so the offset read as an index names an entry far below the record's,
/// one an earlier sync already covered.
#[tokio::test]
async fn a_durable_wait_past_the_marker_syncs_the_records_entry() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    let marks = std::iter::once(RecordMark::OffsetRule)
        .chain((0..20).map(|_| RecordMark::Trim { floor: 0 }))
        .map(|mark| AppendRecord {
            payload: bytes::Bytes::new(),
            timestamp_micros: 0,
            mark,
            publisher: None,
            headers: None,
        })
        .collect();
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    store
        .append_pending_at_timed(Index::new(10), marks, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append")
        .expect("followed the log");
    store.sync().await.expect("sync");
    assert_eq!(store.durable_next_index(), Index::new(31));
    put(&store, 31, 10).await;
    let last = store
        .next_offset_after(Index::new(40))
        .expect("read")
        .expect("held");
    assert!(last < 31, "offsets run behind indexes: {last}");

    store.ensure_durable(last).await.expect("durable");
    assert_eq!(store.durable_next_index(), Index::new(41));
}

/// **A durable wait for a record a reset left below the log answers at
/// once.** The snapshot the reset installed holds the record, so no sync is
/// owed for it, and the entry after the log's end is not one to wait for.
#[tokio::test]
async fn a_durable_wait_below_a_reset_log_answers_at_once() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    store
        .reset_to_at_for_tests(Index::new(60), 40)
        .await
        .expect("reset");
    store.ensure_durable(5).await.expect("below the log");
    store.ensure_durable(40).await.expect("below the log");
}

#[tokio::test]
async fn begin_sealing_rolls_plaintext_segment_and_reads_both() {
    use crate::encryption::test_keys::TestKeys;
    use crate::encryption::{KeyringSource, RotationPolicy};
    use crate::segment::frame::FrameSegmentHeader;
    use std::sync::Arc;

    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 5).await;
    store.sync().await.expect("sync plaintext");
    assert!(store.segment_keys().is_none());
    assert!(!RaftStore::seals(&store));

    let first_seg = dir.path().join(format!("{:020}.frames", 0));
    let bytes0 = std::fs::read(&first_seg).expect("read seg 0");
    let header0 = FrameSegmentHeader::decode(&bytes0).expect("read header 0");
    assert!(header0.seal.is_none());

    let tenant_keys = Arc::new(TestKeys::default());
    tenant_keys.rotate("t1");
    let source =
        KeyringSource::new("cluster", tenant_keys).with_rotation(RotationPolicy::default());
    let keys = source
        .open(dir.path(), "t1")
        .expect("open keyring")
        .expect("keyring created");

    store
        .begin_sealing(keys.clone())
        .await
        .expect("begin sealing");
    assert!(store.segment_keys().is_some());
    assert!(RaftStore::seals(&store));

    put(&store, 5, 5).await;
    store.sync().await.expect("sync sealed");
    let firsts = store.segment_firsts();
    assert_eq!(
        firsts.len(),
        2,
        "expected roll to sealed segment: {firsts:?}"
    );
    let second_seg = dir.path().join(format!("{:020}.frames", firsts[1].get()));
    let bytes1 = std::fs::read(&second_seg).expect("read seg 1");
    let header1 = FrameSegmentHeader::decode(&bytes1).expect("read header 1");
    assert!(header1.seal.is_some());
    store.close().await.expect("close");

    let mut config = frame_config(FsyncMode::OnCommit);
    config.frames.segment_bytes = 1 << 20;
    config.frames.keys = Some(keys);
    let reopened = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("reopen");
    let read = reopened
        .read_held(Index::new(0), Index::new(10))
        .expect("read all");
    assert_eq!(read.len(), 10);
    reopened.close().await.expect("close reopened");
}
