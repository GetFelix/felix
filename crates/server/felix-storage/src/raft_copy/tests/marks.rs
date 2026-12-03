//! The mark log: what a write leaves on disk, group commit, a torn tail,
//! damage, and the rewrite.

use super::*;

fn open(root: &Root) -> MarkLog {
    let id = storage_identity::load(root.path())
        .expect("id")
        .expect("an id");
    MarkLog::open(root.path(), id, Some(root.shm.path().to_path_buf())).expect("open")
}

fn file(root: &Root) -> PathBuf {
    root.path().join(super::super::marks::FILE_NAME)
}

#[tokio::test]
async fn marks_read_back_after_a_reopen_and_each_write_raises_the_sequence() {
    let root = Root::new();
    let log = open(&root);
    assert_eq!(log.sequence(), 0);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    let marks = log.for_copy(Arc::from(SHARD), 7);
    marks.vote(vote(3, "a#7", false)).await.expect("vote");
    marks.log(Some(point(2, 9))).await.expect("log");
    assert_eq!(log.sequence(), 3);
    // Saving what is already synced writes nothing.
    marks.log(Some(point(2, 9))).await.expect("again");
    assert_eq!(log.sequence(), 3);
    drop(log);

    let reopened = open(&root);
    assert_eq!(reopened.sequence(), 3);
    assert_eq!(
        reopened.marks(SHARD),
        Some(ShardMarks {
            copy: 7,
            vote: vote(3, "a#7", false),
            log: Some(point(2, 9)),
        })
    );
}

#[tokio::test]
async fn a_mark_for_another_copy_is_refused() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    let stale = log.for_copy(Arc::from(SHARD), 6);
    let err = stale.vote(vote(1, "a#6", false)).await.expect_err("stale");
    assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{err}");
    assert_eq!(log.marks(SHARD).expect("marks").vote, VoteMark::default());
}

/// Writers that queue while a write is in flight share the next one: one
/// append and one fsync, and the sequence rises once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writes_share_one_sync() {
    let root = Root::new();
    let log = open(&root);
    let shards: Vec<Arc<str>> = (0..64).map(|n| Arc::from(format!("shard-{n}"))).collect();
    for shard in &shards {
        log.fresh(Arc::clone(shard), 1).await.expect("fresh");
    }
    let before = log.sequence();
    let held = log.hold_writer().await;
    let writes: Vec<_> = shards
        .iter()
        .map(|shard| {
            let marks = log.for_copy(Arc::clone(shard), 1);
            tokio::spawn(async move { marks.vote(vote(5, "b#1", false)).await })
        })
        .collect();
    // Every writer has queued before the write in flight ends.
    while log.queued() < shards.len() {
        tokio::task::yield_now().await;
    }
    drop(held);
    for write in writes {
        write.await.expect("task").expect("vote");
    }
    assert_eq!(log.sequence(), before + 1);
    drop(log);
    let reopened = open(&root);
    for shard in &shards {
        assert_eq!(
            reopened.marks(shard).expect("marks").vote,
            vote(5, "b#1", false)
        );
    }
}

/// A lowering waits for a write that has left the queue but not yet landed:
/// that write may raise the mark above the cut, and a crash after the cut
/// would then leave a mark above the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lowering_waits_for_a_write_in_flight() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 1).await.expect("fresh");
    let marks = log.for_copy(Arc::from(SHARD), 1);
    marks.log(Some(point(1, 5))).await.expect("log");

    let stalled = log.stall_writes().await;
    let taken = log.writes_taken();
    let raise = {
        let marks = marks.clone();
        tokio::spawn(async move { marks.log(Some(point(1, 10))).await })
    };
    while log.writes_taken() == taken {
        tokio::task::yield_now().await;
    }
    let lower = {
        let marks = marks.clone();
        tokio::spawn(async move { marks.lower_log(Some(point(1, 7))).await })
    };
    while log.queued() == 0 && !lower.is_finished() {
        tokio::task::yield_now().await;
    }
    drop(stalled);
    raise.await.expect("task").expect("raise");
    lower.await.expect("task").expect("lower");
    assert_eq!(log.marks(SHARD).expect("marks").log, Some(point(1, 7)));
    drop(log);
    assert_eq!(
        open(&root).marks(SHARD).expect("marks").log,
        Some(point(1, 7))
    );
}

#[tokio::test]
async fn each_synced_write_reaches_the_witness() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    log.for_copy(Arc::from(SHARD), 7)
        .vote(vote(2, "a#7", false))
        .await
        .expect("vote");
    let recorded = crate::run_state::witness::recorded_sequence(root.path(), Some(root.shm.path()));
    assert_eq!(recorded, Some((log.storage_id(), 2)));
}

/// The last write was never synced, so nobody was answered for it: the
/// open cuts it and the marks before it stand.
#[tokio::test]
async fn a_torn_last_write_is_cut() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    log.for_copy(Arc::from(SHARD), 7)
        .vote(vote(2, "a#7", false))
        .await
        .expect("vote");
    let frames = log.file_len().await as usize;
    drop(log);
    let padded = std::fs::read(file(&root)).expect("read");
    let good = padded[..frames].to_vec();
    // Half of a copy of the last write over the zeros after it, as a power
    // cut mid-write leaves.
    let mut torn = padded.clone();
    torn[frames..frames + 15].copy_from_slice(&good[frames - 20..frames - 5]);
    std::fs::write(file(&root), &torn).expect("write");

    let reopened = open(&root);
    assert_eq!(reopened.sequence(), 2);
    assert_eq!(
        reopened.marks(SHARD).expect("marks").vote,
        vote(2, "a#7", false)
    );
    assert_eq!(std::fs::read(file(&root)).expect("read"), good);
    reopened
        .for_copy(Arc::from(SHARD), 7)
        .vote(vote(3, "a#7", false))
        .await
        .expect("a write after the cut");
    drop(reopened);
    assert_eq!(open(&root).sequence(), 3);
}

/// A write lands on zeros the file was grown with, so most writes change
/// neither its size nor its extents, and the open reads the zeros as the
/// end without cutting them.
#[tokio::test]
async fn writes_land_on_zeros_ahead_of_the_frames() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    let size = std::fs::metadata(file(&root)).expect("size").len();
    for term in 2..20 {
        log.for_copy(Arc::from(SHARD), 7)
            .vote(vote(term, "a#7", false))
            .await
            .expect("vote");
    }
    assert!(log.file_len().await < size, "the frames passed the zeros");
    assert_eq!(std::fs::metadata(file(&root)).expect("size").len(), size);
    drop(log);
    let reopened = open(&root);
    assert_eq!(reopened.sequence(), 19);
    assert_eq!(
        reopened.marks(SHARD).expect("marks").vote,
        vote(19, "a#7", false)
    );
    assert_eq!(std::fs::metadata(file(&root)).expect("size").len(), size);
    reopened
        .for_copy(Arc::from(SHARD), 7)
        .vote(vote(20, "a#7", false))
        .await
        .expect("a write after the reopen");
    drop(reopened);
    assert_eq!(open(&root).sequence(), 20);
}

#[tokio::test]
async fn damage_before_a_good_write_fails_the_open() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    log.for_copy(Arc::from(SHARD), 7)
        .vote(vote(2, "a#7", false))
        .await
        .expect("vote");
    drop(log);
    let mut bytes = std::fs::read(file(&root)).expect("read");
    // A byte inside the first write's body.
    bytes[18 + 16] ^= 0xff;
    std::fs::write(file(&root), &bytes).expect("write");
    let id = storage_identity::load(root.path())
        .expect("id")
        .expect("an id");
    let err = MarkLog::open(root.path(), id, None).err().expect("damaged");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
}

/// Past its floor the file is rewritten as the live marks alone, and the
/// sequence goes on from where it was.
#[tokio::test]
async fn a_rewrite_keeps_the_live_marks_and_the_sequence() {
    let root = Root::new();
    let log = open(&root);
    log.set_compaction_floor(2048).await;
    let shards: Vec<Arc<str>> = (0..3).map(|n| Arc::from(format!("shard-{n}"))).collect();
    for shard in &shards {
        log.fresh(Arc::clone(shard), 9).await.expect("fresh");
    }
    let mut written = 0;
    for term in 1..=200u64 {
        let shard = &shards[term as usize % shards.len()];
        log.for_copy(Arc::clone(shard), 9)
            .log(Some(point(term, term * 10)))
            .await
            .expect("log");
        written += 1;
    }
    let sequence = log.sequence();
    assert_eq!(sequence, 3 + written);
    assert!(log.file_len().await < 2048, "never rewritten");
    let live: Vec<_> = shards.iter().map(|shard| log.marks(shard)).collect();
    drop(log);

    let reopened = open(&root);
    assert_eq!(reopened.sequence(), sequence);
    let read: Vec<_> = shards.iter().map(|shard| reopened.marks(shard)).collect();
    assert_eq!(read, live);
    reopened
        .for_copy(Arc::clone(&shards[0]), 9)
        .log(Some(point(999, 1)))
        .await
        .expect("log");
    assert_eq!(reopened.sequence(), sequence + 1);
}

/// The caller that takes a batch writes it for everyone in it. Dropping
/// that caller's future part way answers nobody early, and the log can
/// still write afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_writer_answers_nobody_before_the_sync() {
    use futures_util::FutureExt;

    let root = Root::new();
    let log = open(&root);
    for shard in ["a", "b"] {
        log.fresh(Arc::from(shard), 1).await.expect("fresh");
    }
    let held = log.hold_writer().await;
    let first = log.for_copy(Arc::from("a"), 1);
    let mut cancelled = Box::pin(async move { first.vote(vote(2, "x#1", false)).await });
    assert!((&mut cancelled).now_or_never().is_none(), "queued");
    let second = log.for_copy(Arc::from("b"), 1);
    let answered = tokio::spawn(async move { second.vote(vote(2, "y#1", false)).await });
    while log.queued() < 2 {
        tokio::task::yield_now().await;
    }
    let taken = log.writes_taken();
    let stalled = log.stall_writes().await;
    drop(held);
    // The first caller takes both changes and stops before the file.
    while log.writes_taken() == taken {
        assert!((&mut cancelled).now_or_never().is_none(), "stalled");
        tokio::task::yield_now().await;
    }
    drop(cancelled);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(
        !answered.is_finished(),
        "a vote was answered before its mark was synced"
    );
    drop(stalled);
    answered.await.expect("task").expect("vote");
    assert_eq!(log.marks("b").expect("marks").vote, vote(2, "y#1", false));
    log.for_copy(Arc::from("a"), 1)
        .vote(vote(3, "x#1", false))
        .await
        .expect("a later write");
    assert_eq!(
        open(&root).marks("a").expect("marks").vote,
        vote(3, "x#1", false)
    );
}

/// A taker that dies part way (here its runtime shuts down) fails the
/// batch it took: a caller in that batch gets an error, not an Ok for a
/// mark that never reached the disk, and later writes fail too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_aborted_taker_fails_its_batch() {
    let root = Root::new();
    let log = open(&root);
    for shard in ["a", "b"] {
        log.fresh(Arc::from(shard), 1).await.expect("fresh");
    }
    let other = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .build()
        .expect("runtime");
    let held = log.hold_writer().await;
    let first = log.for_copy(Arc::from("a"), 1);
    other.spawn(async move { first.vote(vote(2, "x#1", false)).await });
    while log.queued() < 1 {
        tokio::task::yield_now().await;
    }
    // Let its taker reach the writer lock first, so it takes the batch.
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let second = log.for_copy(Arc::from("b"), 1);
    let answered = tokio::spawn(async move { second.vote(vote(2, "y#1", false)).await });
    while log.queued() < 2 {
        tokio::task::yield_now().await;
    }
    let taken = log.writes_taken();
    let stalled = log.stall_writes().await;
    drop(held);
    // The first caller's taker, on `other`, takes both changes and stops
    // before the file.
    while log.writes_taken() == taken {
        tokio::task::yield_now().await;
    }
    tokio::task::spawn_blocking(move || drop(other))
        .await
        .expect("shut down");
    drop(stalled);
    answered
        .await
        .expect("task")
        .expect_err("a batched vote answered Ok without a sync");
    log.for_copy(Arc::from("a"), 1)
        .vote(vote(3, "x#1", false))
        .await
        .expect_err("a write after the abandoned one");
}

/// A batch that finds its shard reopened under another copy drops that
/// position instead of failing, since a failed batch stops the whole log.
#[tokio::test]
async fn a_batch_for_a_replaced_copy_is_dropped_not_failed() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    log.fresh(Arc::from(SHARD), 8).await.expect("rotated");
    let ticket = log
        .enqueue_batched_log(SHARD, 7, point(1, 4))
        .expect("dropped, not failed");
    assert_eq!(ticket, None);
    assert!(log.failure().is_none());
    assert_eq!(log.marks(SHARD).expect("marks").log, None);
}

/// A batch whose write hangs never errors and stops nothing, but once the
/// marks are `STALL_INTERVALS` intervals old the batched shards' appends
/// wait for them. They go on, and nothing failed, once the write completes.
#[tokio::test(start_paused = true)]
async fn a_hung_batch_holds_batched_appends() {
    use crate::raft_log::LogPositions;
    use std::time::Duration;

    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 1).await.expect("fresh");
    let marks = log.for_copy(Arc::from(SHARD), 1);
    let (positions, receiver) = tokio::sync::watch::channel(LogPositions::default());
    marks.batch_from(receiver, Duration::from_secs(1));
    positions.send_modify(|at| at.flushed = Some(point(1, 5)));
    tokio::time::sleep(Duration::from_secs(10)).await;
    log.caught_up().await.expect("not held");
    assert_eq!(log.marks(SHARD).expect("marks").log, Some(point(1, 5)));

    let stalled = log.stall_writes().await;
    positions.send_modify(|at| at.flushed = Some(point(1, 9)));
    tokio::time::sleep(Duration::from_secs(3)).await;
    log.caught_up().await.expect("a short stall held appends");
    tokio::time::sleep(Duration::from_secs(4)).await;
    let held = log.caught_up();
    tokio::pin!(held);
    assert!(
        futures_util::poll!(&mut held).is_pending(),
        "an append went on with the mark more than the limit behind"
    );
    tokio::time::sleep(Duration::from_secs(30)).await;
    assert!(
        futures_util::poll!(&mut held).is_pending(),
        "the hold lapsed"
    );
    drop(stalled);
    tokio::time::timeout(Duration::from_secs(3), held)
        .await
        .expect("appends resume once the write completes")
        .expect("nothing failed");
    assert_eq!(log.marks(SHARD).expect("marks").log, Some(point(1, 9)));
    assert!(log.failure().is_none());
    marks
        .vote(vote(3, "a#7", false))
        .await
        .expect("a write after the stall");
}

/// A failed write stops the log, and a reopen while the disk still refuses
/// writes fails and leaves it stopped. Once the disk takes writes, the
/// reopen rewrites the marks as last synced, without the failed write or
/// the half frame it left, and later writes land.
#[tokio::test]
async fn a_reopen_after_the_disk_heals_starts_from_the_synced_marks() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 1).await.expect("fresh");
    let marks = log.for_copy(Arc::from(SHARD), 1);
    marks.vote(vote(2, "a#1", false)).await.expect("vote");
    assert!(!log.reopen().await.expect("healthy"));

    log.fail_writes(true);
    marks
        .vote(vote(3, "a#1", false))
        .await
        .expect_err("a refused write answered Ok");
    marks
        .vote(vote(4, "a#1", false))
        .await
        .expect_err("a write after a failed one");
    log.reopen()
        .await
        .expect_err("reopened on a disk that refuses writes");
    assert!(log.failure().is_some());

    log.fail_writes(false);
    assert!(log.reopen().await.expect("reopen"));
    assert!(log.failure().is_none());
    assert_eq!(log.sequence(), 2);
    assert_eq!(log.marks(SHARD).expect("marks").vote, vote(2, "a#1", false));
    marks
        .vote(vote(5, "a#1", false))
        .await
        .expect("after the reopen");
    drop((marks, log));

    let reopened = open(&root);
    assert_eq!(reopened.sequence(), 3);
    assert_eq!(
        reopened.marks(SHARD).expect("marks").vote,
        vote(5, "a#1", false)
    );
}

/// A write whose fsync failed is never tried again: after the reopen it is
/// not on disk, the sequence did not count it, and a change queued behind
/// the failure is dropped rather than written later.
#[tokio::test]
async fn a_failed_fsync_is_not_retried_by_the_reopen() {
    let root = Root::new();
    let log = open(&root);
    for shard in ["a", "b"] {
        log.fresh(Arc::from(shard), 1).await.expect("fresh");
    }
    let (a, b) = (
        log.for_copy(Arc::from("a"), 1),
        log.for_copy(Arc::from("b"), 1),
    );
    let sequence = log.sequence();
    log.fail_next_write();
    a.vote(vote(2, "x#1", false))
        .await
        .expect_err("a failed fsync answered Ok");
    b.vote(vote(2, "y#1", false))
        .await
        .expect_err("a write queued behind a failed one");
    assert_eq!(log.queued(), 1);

    assert!(log.reopen().await.expect("reopen"));
    assert_eq!(log.sequence(), sequence);
    a.vote(vote(3, "x#1", false))
        .await
        .expect("after the reopen");
    let never_voted = VoteMark::default;
    assert_eq!(log.marks("b").expect("marks").vote, never_voted());
    drop((a, b, log));

    let reopened = open(&root);
    assert_eq!(reopened.sequence(), sequence + 1);
    assert_eq!(
        reopened.marks("a").expect("marks").vote,
        vote(3, "x#1", false)
    );
    assert_eq!(reopened.marks("b").expect("marks").vote, never_voted());
}

/// A failed batch ends the batcher and stops the log. The reopen starts the
/// batcher again, and batched shards' appends go on.
#[tokio::test(start_paused = true)]
async fn a_reopen_restarts_the_batched_marks() {
    use crate::raft_log::LogPositions;
    use std::time::Duration;

    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 1).await.expect("fresh");
    let marks = log.for_copy(Arc::from(SHARD), 1);
    let (positions, receiver) = tokio::sync::watch::channel(LogPositions::default());
    marks.batch_from(receiver, Duration::from_secs(1));

    log.fail_writes(true);
    positions.send_modify(|at| at.flushed = Some(point(1, 5)));
    tokio::time::sleep(Duration::from_secs(3)).await;
    log.caught_up()
        .await
        .expect_err("appends went on past a failed batch");

    log.fail_writes(false);
    assert!(log.reopen().await.expect("reopen"));
    log.caught_up()
        .await
        .expect("appends go on after the reopen");
    positions.send_modify(|at| at.flushed = Some(point(1, 9)));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(log.marks(SHARD).expect("marks").log, Some(point(1, 9)));
    assert!(log.failure().is_none());
}

/// Callers that arrive while the vouched-unsynced marker is syncing wait for
/// that sync, and so does one that gave up on it: one write in all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_vouched_marker_syncs_once_for_concurrent_and_cancelled_callers() {
    let root = Root::new();
    let log = open(&root);
    let stalled = log.stall_vouch().await;
    let waiting: Vec<_> = (0..8)
        .map(|_| {
            let log = log.clone();
            tokio::spawn(async move { log.vouch_unsynced().await })
        })
        .collect();
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    drop(stalled);
    for caller in waiting {
        caller.await.expect("join").expect("vouch");
    }
    assert_eq!(log.vouch_writes(), 1);

    // As the early-ack race does: polled once, then dropped mid-write.
    let fresh = Root::new();
    let log = open(&fresh);
    for _ in 0..20 {
        let _ = tokio::time::timeout(std::time::Duration::ZERO, log.vouch_unsynced()).await;
    }
    log.vouch_unsynced().await.expect("vouch");
    assert_eq!(log.vouch_writes(), 1);
}

/// The flush queue's exact mark is set only while the copy's log is open.
/// Once a close returns, a reopen of the copy may cut the log below the
/// point, so a set queued after it would leave the mark above the log.
#[tokio::test]
async fn an_exact_mark_is_refused_once_the_copy_is_closed() {
    let root = Root::new();
    let log = open(&root);
    log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
    let marks = log.for_copy(Arc::from(SHARD), 7);
    let dir = tempfile::tempdir().expect("dir");
    let copy = crate::DiskLog::open(
        dir.path(),
        "t/ns/raft/0",
        LogConfig {
            raft_log: true,
            ..LogConfig::default()
        },
    )
    .expect("open");
    marks
        .log_while_open(&copy, Some(point(2, 9)))
        .await
        .expect("open copy");
    copy.close().await.expect("close");
    let refused = marks.log_while_open(&copy, Some(point(2, 12))).await;
    assert!(
        matches!(refused, Err(crate::StorageError::Closed(_))),
        "{refused:?}"
    );
    assert_eq!(log.marks(SHARD).expect("marks").log, Some(point(2, 9)));
}

/// A thread of its own running a runtime of its own, as a Raft group thread
/// does, and a way to keep it busy.
struct BusyThread {
    handle: tokio::runtime::Handle,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl BusyThread {
    fn start() -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let handle = runtime.handle().clone();
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let thread = std::thread::spawn(move || drop(runtime.block_on(stopped)));
        Self {
            handle,
            stop: Some(stop),
            thread: Some(thread),
        }
    }

    /// Keep the thread busy until the returned sender drops.
    async fn hold(&self) -> std::sync::mpsc::Sender<()> {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let (started, holding) = tokio::sync::oneshot::channel();
        drop(self.handle.spawn(async move {
            let _ = started.send(());
            let _ = held.recv();
        }));
        holding.await.expect("held");
        release
    }
}

impl Drop for BusyThread {
    fn drop(&mut self) {
        drop(self.stop.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// A write runs on the runtime the log was told to use, not on the thread of
/// the member that asked for it. A member whose thread is busy once its write
/// is under way does not hold the writer, so another member's mark is synced
/// meanwhile (#3503).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_does_not_wait_on_the_thread_that_asked_for_it() {
    const OTHER: &str = "t/ns/leases/0/Cache";
    let root = Root::new();
    let log = open(&root);
    log.run_on(tokio::runtime::Handle::current());
    log.fresh(Arc::from(SHARD), 1).await.expect("fresh");
    log.fresh(Arc::from(OTHER), 1).await.expect("fresh");
    let busy = BusyThread::start();

    let stalled = log.stall_writes().await;
    let taken = log.writes_taken();
    let first = {
        let marks = log.for_copy(Arc::from(SHARD), 1);
        busy.handle
            .spawn(async move { marks.log(Some(point(1, 5))).await })
    };
    while log.writes_taken() == taken {
        tokio::task::yield_now().await;
    }
    let held = busy.hold().await;
    drop(stalled);

    let other = log.for_copy(Arc::from(OTHER), 1);
    let marked = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        other.log(Some(point(1, 3))),
    )
    .await;
    assert!(
        matches!(marked, Ok(Ok(()))),
        "the mark waited on the busy thread: {marked:?}"
    );
    assert_eq!(log.marks(OTHER).expect("marks").log, Some(point(1, 3)));
    drop(held);
    first.await.expect("task").expect("first");
    assert_eq!(log.marks(SHARD).expect("marks").log, Some(point(1, 5)));
}

/// A power cut before, inside or after a mark write, whether the write grew
/// the file or landed on the zeros ahead of the frames. A write that
/// returned is kept; one cut short reads back as the marks before it or the
/// new ones, and the zeros read as the end. On the simulator's filesystem;
/// built with `sim`.
#[cfg(feature = "sim")]
#[tokio::test]
async fn a_power_cut_at_each_step_of_a_mark_write_keeps_the_old_marks_or_the_new() {
    use crate::disk_log::crash_point;

    // `before` writes ahead of the one cut: the first after `fresh` grows
    // the file, later ones land on its zeros.
    async fn setup(root: &Path, before: u64) -> (MarkLog, StorageId) {
        crate::sim_fs::register_root(root);
        let (id, _) = storage_identity::load_or_create(root, || [1; 16]).expect("storage id");
        let log = MarkLog::open(root, id, None).expect("open");
        log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
        for term in 2..2 + before {
            log.for_copy(Arc::from(SHARD), 7)
                .vote(vote(term, "a#7", false))
                .await
                .expect("vote");
        }
        (log, id)
    }

    for before in 0..4u64 {
        let new = vote(2 + before, "a#7", false);
        let steps = {
            let root = std::env::temp_dir().join(format!(
                "felix-simfs-marks-steps-{}-{before}",
                std::process::id()
            ));
            let (log, _) = setup(&root, before).await;
            crash_point::watch(&root, None);
            log.for_copy(Arc::from(SHARD), 7)
                .vote(new.clone())
                .await
                .expect("vote");
            let steps = crash_point::unwatch(&root);
            drop(log);
            crate::sim_fs::unregister_root(&root);
            steps
        };
        assert!(steps >= 2, "only {steps} steps");
        for stop in 0..=steps {
            for seed in 0..8 {
                let root = std::env::temp_dir().join(format!(
                    "felix-simfs-marks-{}-{before}-{stop}-{seed}",
                    std::process::id()
                ));
                let (log, id) = setup(&root, before).await;
                let old = log.marks(SHARD).expect("marks").vote;
                crash_point::watch(&root, Some(stop));
                let saved = log
                    .for_copy(Arc::from(SHARD), 7)
                    .vote(new.clone())
                    .await
                    .is_ok();
                crash_point::unwatch(&root);
                let at = format!("{before} before, stopped at step {stop} of {steps}, seed {seed}");
                assert_eq!(saved, stop == steps, "{at}");
                crate::sim_fs::crash(&root, seed).expect("crash");
                let reopened = MarkLog::open(&root, id, None).expect("reopen");
                let found = reopened.marks(SHARD).expect("marks").vote;
                if saved {
                    assert_eq!(found, new, "{at}: a returned write was lost");
                } else {
                    assert!(found == old || found == new, "{at}: read back {found:?}");
                }
                drop((log, reopened));
                crate::sim_fs::unregister_root(&root);
            }
        }
    }
}

/// A power cut after a mark write returns keeps it, whether the write grew
/// the file or landed on the zeros ahead of the frames, and the zeros read
/// back as the end. On the simulator's filesystem; built with `sim`.
#[cfg(feature = "sim")]
#[tokio::test]
async fn a_returned_mark_write_survives_a_power_cut() {
    for writes in 1..6u64 {
        for seed in 0..8 {
            let root = std::env::temp_dir().join(format!(
                "felix-simfs-marks-{}-{writes}-{seed}",
                std::process::id()
            ));
            crate::sim_fs::register_root(&root);
            let (id, _) = storage_identity::load_or_create(&root, || [1; 16]).expect("storage id");
            let log = MarkLog::open(&root, id, None).expect("open");
            log.fresh(Arc::from(SHARD), 7).await.expect("fresh");
            for term in 2..2 + writes {
                log.for_copy(Arc::from(SHARD), 7)
                    .vote(vote(term, "a#7", false))
                    .await
                    .expect("vote");
            }
            crate::sim_fs::crash(&root, seed).expect("crash");
            let reopened = MarkLog::open(&root, id, None).expect("reopen");
            let at = format!("{writes} writes, seed {seed}");
            assert_eq!(reopened.sequence(), 1 + writes, "{at}");
            assert_eq!(
                reopened.marks(SHARD).expect("marks").vote,
                vote(1 + writes, "a#7", false),
                "{at}"
            );
            drop((log, reopened));
            crate::sim_fs::unregister_root(&root);
        }
    }
}

/// The mark file's flushes are the ones `fsync_to=marks` fails: here the
/// header a new root's open writes.
#[test]
fn a_new_mark_file_is_flushed_as_a_mark() {
    let root = Root::new();
    crate::io::SYNC_SITES.with(|sites| sites.borrow_mut().clear());
    drop(open(&root));
    let sites = crate::io::SYNC_SITES.with(|sites| std::mem::take(&mut *sites.borrow_mut()));
    assert!(
        sites.contains(&crate::io::IoSite::Mark),
        "no mark flush in {sites:?}"
    );
}
