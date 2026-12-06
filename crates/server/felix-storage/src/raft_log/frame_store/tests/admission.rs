//! A leader paces its writes to the disk when its log gets ahead (#3666).
//! Without that, the log ran into its ceiling with a seal pending and a few
//! appends waited a whole seal each.

use super::*;

/// A periodic store whose timer never comes during a test and whose
/// appends start no writeback, so the backlog only grows.
fn open_behind(dir: &Path) -> FrameStore {
    let store = open_store_unrolled(
        dir,
        FsyncMode::Periodic {
            interval: Duration::from_secs(3600),
        },
    );
    store.set_writeback_for_tests(u64::MAX);
    store
}

/// Like [`open_behind`], with segments big enough that these tests'
/// writes start no seal: a seal's own sync would land after a test's and
/// show the disk caught up.
fn open_behind_unsealed(dir: &Path) -> FrameStore {
    let mut config = frame_config(FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    });
    config.frames.segment_bytes = 16 << 20;
    let store = FrameStore::open(dir, "t/ns/raft/0", config).expect("open");
    store.set_writeback_for_tests(u64::MAX);
    store
}

/// 2 MB/s: an 8 KiB write's share is about 4 ms.
const RATE: f64 = 2_000_000.0;
const WRITE: u64 = 8 * 1024;
const WRITES: u64 = 100;

/// The longest any one admission may take. A share is about 4 ms; four
/// writers queue up to about 16 ms; the rest is timer slack on a busy
/// test machine.
const LONGEST: Duration = Duration::from_millis(35);

/// **Over the backlog bound, writes go at the measured rate and none waits
/// long.** Four writers in steady overload each wait a few ms per write,
/// and together they take about what their bytes take at that rate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_ahead_of_its_disk_spreads_the_wait_across_writes() {
    let dir = tempdir().expect("dir");
    let store = open_behind(dir.path());
    store.set_admission_for_tests(RATE, 1);
    put(&store, 0, 1).await;

    let next = Arc::new(tokio::sync::Mutex::new(1_u64));
    let started = tokio::time::Instant::now();
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let store = store.clone();
            let next = Arc::clone(&next);
            tokio::spawn(async move {
                let mut longest = Duration::ZERO;
                for _ in 0..WRITES / 4 {
                    let asked = tokio::time::Instant::now();
                    store.admit(WRITE).await;
                    longest = longest.max(asked.elapsed());
                    let mut at = next.lock().await;
                    put(&store, *at, 1).await;
                    *at += 1;
                }
                longest
            })
        })
        .collect();
    let mut longest = Duration::ZERO;
    for writer in writers {
        longest = longest.max(writer.await.expect("writer"));
    }
    let took = started.elapsed().as_secs_f64();
    let paced = (WRITES * WRITE) as f64 / RATE;
    assert!(
        took >= paced * 0.9,
        "{WRITES} writes took {took:.3} s, under the {paced:.3} s the rate allows"
    );
    assert!(
        longest <= LONGEST,
        "one admission waited {longest:?}, past {LONGEST:?}"
    );
    store.close().await.expect("close");
}

/// **A log the disk keeps up with is never paced.** Under the bound, and
/// again once a sync covers the backlog, an admission returns at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_its_disk_keeps_up_with_is_not_paced() {
    let dir = tempdir().expect("dir");
    let store = open_behind(dir.path());
    store.set_admission_for_tests(1.0, 1 << 30);
    put(&store, 0, 50).await;
    let asked = tokio::time::Instant::now();
    store.admit(1 << 20).await;
    assert!(
        asked.elapsed() < Duration::from_millis(10),
        "paced under the bound"
    );

    store.set_admission_for_tests(1.0, 1);
    store.sync().await.expect("sync");
    let asked = tokio::time::Instant::now();
    store.admit(1 << 20).await;
    assert!(
        asked.elapsed() < Duration::from_millis(10),
        "paced with nothing unsynced"
    );
    store.close().await.expect("close");
}

/// **Syncs measure the rate admission paces at.** The first sync only
/// starts the clock; the next one that covers at least the sample size
/// gives a rate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn syncs_measure_the_rate_admission_paces_at() {
    let dir = tempdir().expect("dir");
    let store = open_behind(dir.path());
    put(&store, 0, 1).await;
    store.sync().await.expect("first sync");
    assert_eq!(store.sync_rate(), 0.0, "one sync gave a rate");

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
        .append_pending_at_timed(1, records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append")
        .expect("followed the log");
    store.sync().await.expect("second sync");
    assert!(store.sync_rate() > 0.0, "a 2 MiB sync measured no rate");
    store.close().await.expect("close");
}

/// **A rate sample far too low holds a write only until a sync catches the
/// log up.** The wait it asks for is days, but a paced write sleeps in short
/// steps and rechecks the backlog, so it goes soon after the sync lands.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_skewed_rate_sample_holds_a_write_only_until_a_sync() {
    let dir = tempdir().expect("dir");
    let store = open_behind(dir.path());
    store.set_admission_for_tests(1.0, 1);
    put(&store, 0, 1).await;
    let admitting = {
        let store = store.clone();
        tokio::spawn(async move { store.admit(1 << 20).await })
    };
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!admitting.is_finished(), "the write was not paced");
    let synced = tokio::time::Instant::now();
    store.sync().await.expect("sync");
    tokio::time::timeout(Duration::from_secs(2), admitting)
        .await
        .expect("a paced write still waited 2 s after a sync caught the log up")
        .expect("admit");
    eprintln!("admitted {:?} after the sync", synced.elapsed());
    store.close().await.expect("close");
}

/// 2 MiB more at index `at`, in one append.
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
        .append_pending_at_timed(at, records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append")
        .expect("followed the log");
}

/// **A backlog the disk clears in a moment is not paced.** Under `Periodic`
/// a disk that keeps up still has an interval's writes unsynced; pacing
/// those would add latency for nothing. Only a backlog that would take the
/// measured rate a while to sync is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backlog_a_fast_disk_clears_at_once_is_not_paced() {
    let dir = tempdir().expect("dir");
    let store = open_behind_unsealed(dir.path());
    put(&store, 0, 1).await;
    put_big(&store, 1).await;
    falls_behind(&store, 5).await;
    store.set_admission_for_tests(1e9, 0);
    assert!(!store.paced(), "2 MiB at 1 GB/s was paced");
    store.set_admission_for_tests(1e6, 0);
    assert!(store.paced(), "2 MiB at 1 MB/s was not paced");
    store.close().await.expect("close");
}

/// **A disk that keeps up is not paced, whatever an interval leaves
/// unsynced.** Each sync measures a rate lower than the disk can take, so
/// pacing a log whose syncs finish ahead of its writes capped throughput
/// and added latency with nothing behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_whose_syncs_keep_up_is_not_paced() {
    let dir = tempdir().expect("dir");
    let store = open_behind_unsealed(dir.path());
    put(&store, 0, 1).await;
    put_big(&store, 1).await;
    store.sync().await.expect("sync");
    put_big(&store, 5).await;
    store.set_admission_for_tests(1e6, 0);
    assert!(
        !store.paced(),
        "paced after a sync that finished with nothing new written"
    );

    falls_behind(&store, 9).await;
    store.set_admission_for_tests(1e6, 0);
    assert!(store.paced(), "a sync outrun by its writes left pacing off");
    store.close().await.expect("close");
}

/// Sync while 4 MiB more is written from `at`, more than the sync covers.
async fn falls_behind(store: &FrameStore, at: u64) {
    store.hold_fsyncs();
    let started = store.fsyncs_started();
    let sync = {
        let store = store.clone();
        tokio::spawn(async move { store.sync().await })
    };
    assert!(
        until(|| store.fsyncs_started() > started).await,
        "the sync never reached its fsync"
    );
    put_big(store, at).await;
    put_big(store, at + 4).await;
    store.release_fsyncs();
    sync.await.expect("join").expect("sync");
}
