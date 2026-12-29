//! The Raft log keeps its marks: the vote mark before `save_vote` returns,
//! the exact log mark before Raft hears of a flush, the batched one once per
//! interval and never past the flush, and a truncation brings the log mark
//! down first.

use futures_util::FutureExt;
use openraft::storage::RaftLogStorage;
use openraft::type_config::alias::VoteOf;
use openraft::vote::{RaftLeaderId, RaftVote};

use super::writes::{append, append_flushed};
use super::{Codec, Types, log_id, normal};
use crate::DiskLog;
use crate::log::{FsyncMode, LogConfig};
use crate::raft_copy::tests::{Root, SHARD, config, point, vote};
use crate::raft_copy::{CopyRoot, LogMarkMode, OpenedCopy};
use crate::raft_log::RaftLog;

type Log = RaftLog<Types, Codec, crate::raft_log::FrameStore>;

fn raft_vote(term: u64, node: u64, committed: bool) -> VoteOf<Types> {
    let leader = <Types as openraft::RaftTypeConfig>::LeaderId::new(term, node);
    VoteOf::<Types>::from_leader_id(leader, committed)
}

async fn opened(root: &Root, copies: &CopyRoot, mode: LogMarkMode) -> (OpenedCopy, Log) {
    let opened = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
        .await
        .expect("open copy");
    let log = Log::on_frames(
        opened.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    log.mark_with(opened.marks.clone(), mode).expect("marks");
    (opened, log)
}

/// The vote mark is on disk when `save_vote` returns: a crash right after
/// it, before the vote is answered, cannot leave a vote above its mark that
/// a restore could take back unseen.
#[tokio::test]
async fn save_vote_returns_after_the_vote_mark_is_synced() {
    let root = Root::new();
    let copies = root.open();
    let (opened, mut log) = opened(&root, &copies, LogMarkMode::Exact).await;
    for (term, node, committed) in [(1, 1, false), (2, 3, false), (2, 2, true)] {
        log.save_vote(&raft_vote(term, node, committed))
            .await
            .expect("vote");
        let marks = root.marks_on_disk().expect("marks");
        assert_eq!(marks.copy, opened.copy);
        assert_eq!(
            marks.vote,
            vote(term + 1, &node.to_string(), committed),
            "term {term}"
        );
    }
}

/// A vote the log refuses marks nothing.
#[tokio::test]
async fn a_refused_vote_marks_nothing() {
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(&root, &copies, LogMarkMode::Exact).await;
    log.save_vote(&raft_vote(3, 1, false)).await.expect("vote");
    log.save_vote(&raft_vote(2, 1, false))
        .await
        .expect_err("goes back");
    assert_eq!(
        root.marks_on_disk().expect("marks").vote,
        vote(4, "1", false)
    );
}

/// Raft hears an append is on disk only once its exact mark is too, and
/// the mark never names an entry the flush has not covered.
#[tokio::test]
async fn the_exact_log_mark_is_synced_before_the_callback() {
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(&root, &copies, LogMarkMode::Exact).await;
    let disk = log.frame_store().clone();
    let held = disk.hold_syncs().await;
    let mut flushed = append(&mut log, &[normal(1, 0, "a"), normal(1, 1, "b")])
        .await
        .expect("append");
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(
        flushed.as_mut().now_or_never().is_none(),
        "fired before the flush"
    );
    assert_eq!(
        root.marks_on_disk().expect("marks").log,
        None,
        "marked before the flush"
    );
    // The flush lands, and the mark write after it is held: the callback
    // waits for the mark.
    let marking = copies.mark_log().hold_writer().await;
    drop(held);
    while copies.mark_log().queued() == 0 {
        tokio::task::yield_now().await;
    }
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert!(
        flushed.as_mut().now_or_never().is_none(),
        "fired before the mark was synced"
    );
    drop(marking);
    flushed.await.expect("flush");
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 1)));
}

/// Concurrent appends' marks share one write per flush round.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn appends_in_one_flush_round_share_a_mark_write() {
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(&root, &copies, LogMarkMode::Exact).await;
    let before = copies.mark_log().sequence();
    let disk = log.frame_store().clone();
    let held = disk.hold_syncs().await;
    let mut callbacks = Vec::new();
    for index in 0..10 {
        callbacks.push(
            append(&mut log, &[normal(1, index, "x")])
                .await
                .expect("append"),
        );
    }
    drop(held);
    for flushed in callbacks {
        flushed.await.expect("flush");
    }
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 9)));
    let writes = copies.mark_log().sequence() - before;
    assert!(writes < 10, "{writes} mark writes for one flush round");
}

/// The mark comes down before the cut, so a crash after the cut leaves no
/// mark above the log to rotate it for nothing.
#[tokio::test]
async fn a_truncation_lowers_the_log_mark_first() {
    for mode in [
        LogMarkMode::Exact,
        LogMarkMode::Batched(std::time::Duration::from_secs(3600)),
    ] {
        let root = Root::new();
        let copies = root.open();
        let (_opened, mut log) = opened(&root, &copies, mode).await;
        let entries: Vec<_> = (0..5).map(|index| normal(1, index, "x")).collect();
        append(&mut log, &entries)
            .await
            .expect("append")
            .await
            .expect("flush");
        copies.mark_log().mark_batched().await.expect("batch");
        assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 4)));
        log.truncate_after(Some(log_id(1, 2))).await.expect("cut");
        assert_eq!(
            root.marks_on_disk().expect("marks").log,
            Some(point(1, 2)),
            "{mode:?}"
        );
        // The batch does not put it back up.
        copies.mark_log().mark_batched().await.expect("batch");
        assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 2)));
    }
}

/// The batched mark trails the log until the batch runs, then covers every
/// shard that moved in one write.
#[tokio::test]
async fn the_batched_mark_trails_the_log_until_the_batch() {
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(
        &root,
        &copies,
        LogMarkMode::Batched(std::time::Duration::from_secs(3600)),
    )
    .await;
    // The batcher's first run, at once.
    tokio::task::yield_now().await;
    append(&mut log, &[normal(1, 0, "a"), normal(1, 1, "b")])
        .await
        .expect("append")
        .await
        .expect("flush");
    assert_eq!(root.marks_on_disk().expect("marks").log, None);
    let before = copies.mark_log().sequence();
    copies.mark_log().mark_batched().await.expect("batch");
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 1)));
    assert_eq!(copies.mark_log().sequence(), before + 1);
    copies
        .mark_log()
        .mark_batched()
        .await
        .expect("nothing moved");
    assert_eq!(copies.mark_log().sequence(), before + 1);
}

/// The batch marks the flushed position, never the written one: an entry
/// that is not on disk yet is not marked, so a crash cannot leave a mark
/// above the log and rotate the copy for nothing.
#[tokio::test]
async fn the_batched_mark_never_passes_the_flushed_log() {
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(
        &root,
        &copies,
        LogMarkMode::Batched(std::time::Duration::from_secs(3600)),
    )
    .await;
    append(&mut log, &[normal(1, 0, "a"), normal(1, 1, "b")])
        .await
        .expect("append")
        .await
        .expect("flush");
    let disk = log.frame_store().clone();
    let held = disk.hold_syncs().await;
    let mut unflushed = append(&mut log, &[normal(1, 2, "c"), normal(1, 3, "d")])
        .await
        .expect("append");
    assert_eq!(log.positions().borrow().written, Some(point(1, 3)));
    copies.mark_log().mark_batched().await.expect("batch");
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 1)));
    assert!(unflushed.as_mut().now_or_never().is_none());
    drop(held);
    unflushed.await.expect("flush");
    copies.mark_log().mark_batched().await.expect("batch");
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 3)));
}

/// Under a steady stream of flushes the batched mark costs one synced
/// write per interval, not one per flush round, and it still catches up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_batched_mark_writes_once_per_interval_under_load() {
    let interval = std::time::Duration::from_millis(100);
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(&root, &copies, LogMarkMode::Batched(interval)).await;
    let before = copies.mark_log().sequence();
    let started = std::time::Instant::now();
    let mut index = 0;
    while started.elapsed() < std::time::Duration::from_millis(600) {
        append(&mut log, &[normal(1, index, "x")])
            .await
            .expect("append")
            .await
            .expect("flush");
        index += 1;
    }
    let elapsed = started.elapsed();
    let writes = copies.mark_log().sequence() - before;
    let intervals = (elapsed.as_millis() / interval.as_millis()) as u64;
    assert!(index > intervals + 1, "only {index} flushes in {elapsed:?}");
    assert!(
        writes <= intervals + 1,
        "{writes} mark writes for {index} flushes in {elapsed:?}"
    );
    let last = Some(point(1, index - 1));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while root.marks_on_disk().expect("marks").log != last {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the mark never caught up"
        );
        tokio::time::sleep(interval / 4).await;
    }
}

/// A copy reopened before its batch ran is marked at what it recovered:
/// with no append after the reopen the batch has nothing to mark, and the
/// mark would otherwise trail the log for as long as the shard is idle.
#[tokio::test]
async fn a_reopened_log_marks_what_it_recovered() {
    let batched = LogMarkMode::Batched(std::time::Duration::from_secs(3600));
    let root = Root::new();
    let copies = root.open();
    let (opened, mut log) = opened(&root, &copies, batched).await;
    append(&mut log, &[normal(1, 0, "a"), normal(1, 1, "b")])
        .await
        .expect("append")
        .await
        .expect("flush");
    assert_eq!(root.marks_on_disk().expect("marks").log, None);
    drop(log);
    let reopened = Log::on_frames(
        opened.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    reopened
        .mark_with(opened.marks.clone(), batched)
        .expect("marks");
    reopened.mark_recovered().await.expect("recovered");
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 1)));
}

/// The ballot is synced whatever the log's fsync mode: a Raft log refuses
/// any mode but on-commit, but the vote does not rely on that.
#[tokio::test]
async fn a_vote_is_synced_in_every_fsync_mode() {
    for fsync_mode in [
        FsyncMode::None,
        FsyncMode::Periodic {
            interval: std::time::Duration::from_secs(3600),
        },
        FsyncMode::OnCommit,
    ] {
        let dir = tempfile::tempdir().expect("dir");
        let log = DiskLog::open(
            dir.path(),
            "t/ns/orders/0",
            LogConfig {
                fsync_mode,
                ..config()
            },
        )
        .expect("open");
        // Counts the steps of the ballot's write: the temporary, its fsync,
        // the rename and the directory's sync.
        crate::disk_log::crash_point::watch(dir.path(), None);
        log.save_vote(2, "1", false).await.expect("vote");
        let steps = crate::disk_log::crash_point::unwatch(dir.path());
        assert!(steps >= 4, "{fsync_mode:?}: {steps} steps");
        log.close().await.expect("close");
    }
}

/// A batched mark write that fails stops the mark log, so the batched
/// mark can no longer follow the log. From then on the log takes no
/// appends rather than run ahead of its mark without bound.
#[tokio::test]
async fn a_failed_batched_mark_fails_later_appends() {
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(
        &root,
        &copies,
        LogMarkMode::Batched(std::time::Duration::from_millis(10)),
    )
    .await;
    append(&mut log, &[normal(1, 0, "a")])
        .await
        .expect("append")
        .await
        .expect("flush");
    copies.mark_log().fail_next_write();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut index = 1;
    loop {
        match append(&mut log, &[normal(1, index, "b")]).await {
            Ok(flushed) => {
                flushed.await.expect("flush");
                index += 1;
            }
            Err(_) => break,
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "appends went on after the batched mark failed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert!(copies.mark_log().failure().is_some());
}

/// On a relaxed root Raft hears of an append at the write, but the batched
/// mark still names only what is synced: a mark above the log would read as
/// a lost entry after a crash and rotate the copy for nothing.
#[tokio::test]
async fn the_batched_mark_of_a_written_commit_log_names_only_synced_entries() {
    let root = Root::new();
    crate::run_state::begin(root.path(), true, None, None, || false, || [7; 16]).expect("begin");
    let copies = root.open();
    let relaxed = LogConfig {
        fsync_mode: FsyncMode::None,
        ..config()
    };
    let opened = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", relaxed)
        .await
        .expect("open copy");
    let mut log = Log::on_frames(
        opened.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a written-commit log");
    let batched = LogMarkMode::Batched(std::time::Duration::from_secs(3600));
    log.mark_with(opened.marks.clone(), batched).expect("marks");
    append(&mut log, &[normal(1, 0, "a"), normal(1, 1, "b")])
        .await
        .expect("append")
        .await
        .expect("counted before any fsync");
    copies.mark_log().mark_batched().await.expect("batch");
    assert_eq!(root.marks_on_disk().expect("marks").log, None);
    log.frame_store().sync().await.expect("sync");
    let mut positions = log.positions();
    positions
        .wait_for(|at| at.flushed == Some(point(1, 1)))
        .await
        .expect("flushed");
    copies.mark_log().mark_batched().await.expect("batch");
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(1, 1)));
}

/// On a relaxed root the callback has fired before the exact mark is
/// written, so a mark write that fails stops the log instead of leaving
/// `flushed` stuck below what it holds.
#[tokio::test]
async fn a_failed_exact_mark_of_a_written_commit_log_stops_the_log() {
    let root = Root::new();
    crate::run_state::begin(root.path(), true, None, None, || false, || [7; 16]).expect("begin");
    let copies = root.open();
    let relaxed = LogConfig {
        fsync_mode: FsyncMode::None,
        ..config()
    };
    let opened = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", relaxed)
        .await
        .expect("open copy");
    let mut log = Log::on_frames(
        opened.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a written-commit log");
    log.mark_with(opened.marks.clone(), LogMarkMode::Exact)
        .expect("marks");
    copies.mark_log().fail_next_write();
    append(&mut log, &[normal(1, 0, "a")])
        .await
        .expect("append")
        .await
        .expect("counted before any fsync");
    log.frame_store().sync().await.expect("sync");
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !log.frame_store().is_poisoned() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the failed mark stops the log");
    assert_eq!(log.positions().borrow().flushed, None);
}

/// A record with headers marks the data root as it is written, on every
/// member, so a copy holding one refuses a fleet that cannot read them.
#[tokio::test]
async fn a_record_with_headers_marks_the_root() {
    let root = Root::new();
    let copies = root.open();
    let (_opened, mut log) = opened(&root, &copies, LogMarkMode::Exact).await;
    let marked = || crate::run_state::has_record_headers(root.path()).expect("read");
    append_flushed(&mut log, &[normal(1, 0, "a")]).await;
    assert!(!marked(), "marked for a record without headers");
    append_flushed(&mut log, &[normal(1, 1, "headers:k")]).await;
    assert!(marked());
}

/// A log that seals marks the data root before its first write, and one
/// that does not never does.
#[tokio::test]
async fn a_sealing_log_marks_the_root_before_it_writes() {
    let root = Root::new();
    let copies = root.open();
    let marked = || crate::run_state::has_encrypted_storage(root.path()).expect("read");
    let (opened, mut log) = opened(&root, &copies, LogMarkMode::Exact).await;
    append_flushed(&mut log, &[normal(1, 0, "a")]).await;
    assert!(!marked(), "marked by a plaintext log");
    drop(log);
    opened.log.close().await.expect("close");
    drop(opened.log);

    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::raft_log::frame_log::SegmentKeys::new(
        crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    );
    let mut store = crate::raft_log::FrameStoreConfig::from(&config());
    store.frames.keys = Some(keys);
    let sealing = crate::raft_log::FrameStore::open(&root.shard_dir(), "t/ns/orders/0", store)
        .expect("open sealing");
    let mut log = Log::on_frames(
        sealing.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    log.mark_with(opened.marks.clone(), LogMarkMode::Exact)
        .expect("marks");
    log.mark_ahead(false, false).await;
    assert!(marked(), "not marked ahead of the append");
    append_flushed(&mut log, &[normal(1, 1, "b")]).await;
    assert!(marked());
}

/// A copy holding an adopted base: entries 0..=2 in term 1 written before
/// the mark, as an adoption renames them in.
async fn adopted_copy(root: &Root, copies: &CopyRoot) -> u64 {
    let opened = copies
        .open_copy(SHARD, &root.shard_dir(), "t/ns/orders/0", config())
        .await
        .expect("open copy");
    let mut log = Log::on_frames(
        opened.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("a Raft log");
    append(
        &mut log,
        &[normal(1, 0, "a"), normal(1, 1, "b"), normal(1, 2, "c")],
    )
    .await
    .expect("append")
    .await
    .expect("flush");
    drop(log);
    opened.log.close().await.expect("close");
    crate::raft_log::adopted::store(&root.shard_dir()).expect("mark");
    opened.copy
}

/// Open the copy as a member does: marks kept, then marked as recovered.
async fn recovered(root: &Root, copies: &CopyRoot) -> (OpenedCopy, Log) {
    let (opened, log) = opened(root, copies, LogMarkMode::Exact).await;
    log.mark_recovered().await.expect("recovered");
    (opened, log)
}

/// **A hidden base raises no mark.** openraft sees an adopted base as a
/// blank log, so the marks do too: reopening it marks nothing, and the
/// discard that drops it is not read as a log below its mark, which would
/// rotate the copy as a power cut.
#[tokio::test]
async fn an_adopted_base_raises_no_mark_and_its_discard_keeps_the_copy() {
    let root = Root::new();
    let copies = root.open();
    let copy = adopted_copy(&root, &copies).await;
    for _ in 0..2 {
        let (opened, log) = recovered(&root, &copies).await;
        assert_eq!(opened.rotation, None);
        assert_eq!(opened.copy, copy);
        assert_eq!(root.marks_on_disk().expect("marks").log, None);
        drop(log);
        opened.log.close().await.expect("close");
    }
    crate::raft_copy::request_discard(&root.shard_dir(), 8, std::time::Duration::from_secs(3600))
        .expect("discard");
    let (opened, log) = recovered(&root, &copies).await;
    assert_eq!(opened.rotation, None, "a discard is no power cut");
    assert_eq!(opened.copy, copy);
    assert_eq!(
        crate::log::AppendOnlyLog::tail_offset(&opened.log)
            .await
            .expect("tail"),
        0
    );
    drop(log);
    opened.log.close().await.expect("close");
}

/// Once the install purges over the base the marks follow the log as any
/// copy's: a reopen marks the entry written past the gap.
#[tokio::test]
async fn an_installed_base_is_marked_as_any_log() {
    let root = Root::new();
    let copies = root.open();
    let copy = adopted_copy(&root, &copies).await;
    let (opened, mut log) = recovered(&root, &copies).await;
    log.purge(log_id(2, 7)).await.expect("purge");
    append(&mut log, &[normal(3, 8, "next")])
        .await
        .expect("append")
        .await
        .expect("flush");
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(3, 8)));
    drop(log);
    opened.log.close().await.expect("close");

    let (opened, log) = recovered(&root, &copies).await;
    assert_eq!(opened.rotation, None);
    assert_eq!(opened.copy, copy);
    assert_eq!(root.marks_on_disk().expect("marks").log, Some(point(3, 8)));
    drop(log);
    opened.log.close().await.expect("close");
}

/// #4151: Root marker written flags live per root (`MarkLog`), not per log:
/// two shards sharing a root write each marker once, and a sealing copy open
/// plus a Raft group `mark_ahead` writes `encrypted-storage` once. A freshly
/// opened `MarkLog` on the same root never assumes an existing file on disk
/// was synced before a crash, so its first mark still syncs once.
#[tokio::test]
async fn root_markers_are_written_once_per_root_and_not_assumed_from_disk() {
    let root = Root::new();
    let copies = root.open();
    let dir_a = root.path().join("shards/a");
    let dir_b = root.path().join("shards/b");
    let opened_a = copies
        .open_copy("t/ns/orders/0", &dir_a, "t/ns/orders/0", config())
        .await
        .expect("open a");
    let opened_b = copies
        .open_copy("t/ns/orders/1", &dir_b, "t/ns/orders/1", config())
        .await
        .expect("open b");
    let log_a = Log::on_frames(
        opened_a.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("log a");
    log_a
        .mark_with(opened_a.marks.clone(), LogMarkMode::Exact)
        .expect("mark a");
    let log_b = Log::on_frames(
        opened_b.log.clone(),
        Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("log b");
    log_b
        .mark_with(opened_b.marks.clone(), LogMarkMode::Exact)
        .expect("mark b");

    let mark_log = opened_a.marks.mark_log();
    assert_eq!(mark_log.root_marker_writes(), (0, 0, 0));

    // Concurrent trims/headers across two logs share one synced write each.
    tokio::join!(log_a.mark_ahead(true, true), log_b.mark_ahead(true, true));
    assert_eq!(mark_log.root_marker_writes(), (1, 1, 0));
    assert!(!log_a.marks_due(true, true));
    assert!(!log_b.marks_due(true, true));

    // Marking encrypted-storage on the root (as CopyRoot::mark_sealing does)
    // satisfies every sealing log on that root without a second write.
    mark_log.mark_encrypted_storage().await.expect("mark enc");
    assert_eq!(mark_log.root_marker_writes(), (1, 1, 1));
    mark_log
        .mark_encrypted_storage()
        .await
        .expect("mark enc again");
    assert_eq!(mark_log.root_marker_writes(), (1, 1, 1));

    drop(log_a);
    drop(log_b);
    opened_a.log.close().await.expect("close a");
    opened_b.log.close().await.expect("close b");
    drop(opened_a);
    drop(opened_b);
    drop(copies);

    // A fresh MarkLog (simulating a restart after a crash) must not skip
    // syncing merely because the marker files already exist on disk.
    let reopened = root.open();
    let again = reopened
        .open_copy("t/ns/orders/0", &dir_a, "t/ns/orders/0", config())
        .await
        .expect("reopen a");
    let fresh_log = again.marks.mark_log();
    assert!(!fresh_log.is_head_trimmed_marked());
    assert!(!fresh_log.is_record_headers_marked());
    assert!(!fresh_log.is_encrypted_storage_marked());
    fresh_log.mark_head_trimmed().await.expect("sync trim");
    fresh_log.mark_record_headers().await.expect("sync headers");
    fresh_log
        .mark_encrypted_storage()
        .await
        .expect("sync encrypted");
    assert_eq!(fresh_log.root_marker_writes(), (1, 1, 1));
    again.log.close().await.expect("close");
}

/// #4152: `packed_has_headers` detects headers inside a packed Raft batch
/// entry without copying, and ignores plain packed entries.
#[test]
fn packed_has_headers_detects_headered_records_in_a_packed_batch() {
    use crate::segment::frame::{PackedRecords, packed_has_headers};

    let mut plain = PackedRecords::with_capacity(2, 16);
    plain.push(1, b"a", None, None);
    plain.push(2, b"b", None, Some(b"pub"));
    let (count, body) = plain.finish();
    assert!(!packed_has_headers(&body, count));

    let mut headered = PackedRecords::with_capacity(2, 32);
    headered.push(1, b"a", None, None);
    headered.push(2, b"b", Some(b"hdr"), None);
    let (count, body) = headered.finish();
    assert!(packed_has_headers(&body, count));

    // Malformed / truncated body returns false rather than panicking.
    assert!(!packed_has_headers(&body[..4], count));
    assert!(!packed_has_headers(&body, 0));
}
