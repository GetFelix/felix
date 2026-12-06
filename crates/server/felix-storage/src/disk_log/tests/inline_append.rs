//! A small append on a Raft log writes on its caller's thread when the
//! append thread has nothing queued or running, and must still land in the
//! order the appends were made: never ahead of a job queued before it, and
//! never ahead of a cancelled one the thread has yet to skip.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::*;

fn raft_config() -> LogConfig {
    LogConfig {
        raft_log: true,
        segment_size_bytes: 1 << 20,
        ..config(FsyncMode::None)
    }
}

async fn open_led(dir: &TempDir) -> Arc<DiskLog> {
    let log = DiskLog::open(dir.path(), "t/ns/raft/0", raft_config()).expect("open");
    let generation = log.accepted_generation() + 1;
    log.accept_generation(generation, Some("a"))
        .await
        .expect("accept");
    let tail = log.tail_offset().await.expect("tail");
    log.record_generation(generation, tail).expect("record");
    log.lead_at(generation);
    Arc::new(log)
}

/// Occupy the append thread with a job that runs until the sender is used.
async fn hold_the_thread(log: &Arc<DiskLog>) -> std::sync::mpsc::Sender<()> {
    let (release, held) = std::sync::mpsc::channel::<()>();
    let (started, running) = tokio::sync::oneshot::channel();
    let holder = Arc::clone(log);
    tokio::spawn(async move {
        holder
            .inner
            .appender
            .run(move || {
                let _ = started.send(());
                let _ = held.recv();
                Ok(())
            })
            .await
    });
    running.await.expect("the held job started");
    release
}

async fn wait_for_pending(log: &DiskLog, jobs: usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while log.inner.appender.pending() < jobs {
        assert!(Instant::now() < deadline, "the append never queued");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

fn spawn_append(
    log: &Arc<DiskLog>,
    payload: &'static str,
) -> tokio::task::JoinHandle<Result<PendingAppend>> {
    let log = Arc::clone(log);
    tokio::spawn(async move { log.append_pending(&records(&[payload])).await })
}

/// An append made while another waits on the thread queues behind it,
/// instead of writing first on its own thread.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_never_passes_one_queued_before_it() {
    let dir = tempdir().expect("dir");
    let log = open_led(&dir).await;
    let release = hold_the_thread(&log).await;
    let first = spawn_append(&log, "first");
    wait_for_pending(&log, 2).await;

    let second = spawn_append(&log, "second");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !second.is_finished(),
        "the second append wrote while the first was still queued"
    );
    release.send(()).expect("release");
    let first = first.await.expect("join").expect("append");
    let second = second.await.expect("join").expect("append");
    assert_eq!(first.result.first_offset, 0);
    assert_eq!(second.result.first_offset, 1);
    assert_eq!(read_all(&log, 0).await, ["first", "second"]);

    // The thread still holds its turn briefly after replying (it writes the
    // sparse index first), so wait for the inline path to open.
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while log.inner.appender.try_inline().is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "the thread never gave up its turn"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    // With nothing queued, the next goes inline.
    let inline = log.inner.inline_appends.load(Ordering::Relaxed);
    log.append_pending(&records(&["third"]))
        .await
        .expect("append");
    assert_eq!(log.inner.inline_appends.load(Ordering::Relaxed), inline + 1);
}

/// A cancelled append still holds its place until the thread skips it, so
/// an append behind it waits for the thread and takes the offset it would
/// have had.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_behind_a_cancelled_one_waits_for_the_thread_to_skip_it() {
    let dir = tempdir().expect("dir");
    let log = open_led(&dir).await;
    let release = hold_the_thread(&log).await;
    let cancelled = spawn_append(&log, "cancelled");
    wait_for_pending(&log, 2).await;
    cancelled.abort();
    assert!(cancelled.await.expect_err("aborted").is_cancelled());

    let behind = spawn_append(&log, "behind");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        !behind.is_finished(),
        "the append wrote before the thread skipped the cancelled one"
    );
    release.send(()).expect("release");
    let behind = behind.await.expect("join").expect("append");
    assert_eq!(behind.result.first_offset, 0);
    assert_eq!(read_all(&log, 0).await, ["behind"]);
}

/// Under a burst where some appends go inline and some queue behind thread
/// jobs, each task's pair of appends lands in the order it made them, every
/// offset is used once, and each record is on disk where its append said.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_mixing_inline_and_queued_appends_keeps_their_order() {
    const TASKS: usize = 8;
    const PAIRS: usize = 150;
    let dir = tempdir().expect("dir");
    let log = open_led(&dir).await;

    // Thread jobs that are not appends, so appends keep finding it busy.
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let busy = {
        let log = Arc::clone(&log);
        let stop = Arc::clone(&stop);
        tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                log.settled_tail_offset().await.expect("tail");
                tokio::time::sleep(Duration::from_micros(200)).await;
            }
        })
    };

    let mut tasks = Vec::new();
    for task in 0..TASKS {
        let log = Arc::clone(&log);
        tasks.push(tokio::spawn(async move {
            let mut landed = Vec::new();
            for pair in 0..PAIRS {
                let a = vec![record(&format!("{task}-{pair}-a"))];
                let b = vec![record(&format!("{task}-{pair}-b"))];
                // Polled in order: `a` is written or queued before `b` is
                // first polled.
                let (a_at, b_at) =
                    futures_util::future::join(log.append_pending(&a), log.append_pending(&b))
                        .await;
                let (a_at, b_at) = (
                    a_at.expect("append").result.first_offset,
                    b_at.expect("append").result.first_offset,
                );
                assert!(a_at < b_at, "task {task} pair {pair}: {a_at} after {b_at}");
                landed.push((a_at, format!("{task}-{pair}-a")));
                landed.push((b_at, format!("{task}-{pair}-b")));
                // Gaps between pairs, so the thread is sometimes idle.
                if pair % 4 == task % 4 {
                    tokio::time::sleep(Duration::from_micros(100)).await;
                }
            }
            landed
        }));
    }
    let mut landed = Vec::new();
    for task in tasks {
        landed.extend(task.await.expect("join"));
    }
    stop.store(true, Ordering::Relaxed);
    busy.await.expect("join");

    landed.sort();
    let on_disk = read_all(&log, 0).await;
    assert_eq!(on_disk.len(), TASKS * PAIRS * 2);
    for (at, (offset, payload)) in landed.iter().enumerate() {
        assert_eq!(*offset, at as u64, "offsets are not contiguous");
        assert_eq!(
            &on_disk[at], payload,
            "offset {offset} holds another record"
        );
    }
    let inline = log.inner.inline_appends.load(Ordering::Relaxed);
    assert!(inline > 0, "no append went inline");
    assert!(
        inline < (TASKS * PAIRS * 2) as u64,
        "every append went inline, so none queued"
    );
}

/// A slow write, as a throttled one is, sends appends back to the thread for
/// a while, so a throttled log does not hold runtime workers.
#[tokio::test]
async fn a_slow_write_keeps_appends_on_the_thread() {
    let dir = tempdir().expect("dir");
    let log = open_led(&dir).await;
    log.append_pending(&records(&["a"])).await.expect("append");
    assert_eq!(log.inner.inline_appends.load(Ordering::Relaxed), 1);

    log.inner.note_write(Duration::from_secs(61));
    log.append_pending(&records(&["b"])).await.expect("append");
    assert_eq!(
        log.inner.inline_appends.load(Ordering::Relaxed),
        1,
        "an append went inline right after a slow write"
    );
}

/// Under a simulator a slow write is the host's load, not the log's, so it
/// must not move appends off the caller: that would change the seed's
/// schedule from one machine to the next.
#[tokio::test]
async fn a_slow_write_under_a_simulator_leaves_appends_inline() {
    let dir = tempdir().expect("dir");
    let log = open_led(&dir).await;

    log.inner.note_write_in(Duration::from_secs(61), true);
    log.append_pending(&records(&["a"])).await.expect("append");
    assert_eq!(
        log.inner.inline_appends.load(Ordering::Relaxed),
        1,
        "a write's wall time paused inline appends in a simulation"
    );
}
