//! A leader paces its writes to the disk when its log gets ahead (#3666).
//! Without that, the log ran into its ceiling with a seal pending and a few
//! appends waited a whole seal each.

use super::*;
use crate::log::Index;

/// A periodic store whose timer never comes during a test, so the backlog
/// only grows.
fn open_behind(dir: &Path) -> FrameStore {
    open_store_unrolled(
        dir,
        FsyncMode::Periodic {
            interval: Duration::from_secs(3600),
        },
    )
}

/// Like [`open_behind`], with segments big enough that these tests'
/// writes start no seal: a seal's own sync would land after a test's and
/// show the disk caught up.
fn open_behind_unsealed(dir: &Path) -> FrameStore {
    let mut config = frame_config(FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    });
    config.frames.segment_bytes = 16 << 20;
    FrameStore::open(dir, "t/ns/raft/0", config).expect("open")
}

/// 2 MB/s: an 8 KiB write's share is about 4 ms.
const RATE: f64 = 2_000_000.0;
const WRITE: u64 = 8 * 1024;
const WRITES: u64 = 100;

/// The longest one admission may take, as a share of the whole run. Spread
/// across 100 writes, four writers each wait about 1/25 of it; one write
/// that took the backlog's whole wait would take nearly all of it. A share
/// rather than a fixed time, so a slow runner slows both alike.
const LONGEST_SHARE: f64 = 1.0 / 3.0;

/// How late this runtime's timers have fired at worst, so a wait the
/// machine's own stall made longer isn't blamed on the pacing.
struct Lateness {
    worst: Arc<std::sync::Mutex<Duration>>,
    probe: tokio::task::JoinHandle<()>,
}

impl Lateness {
    fn watch() -> Self {
        const TICK: Duration = Duration::from_millis(5);
        let worst = Arc::new(std::sync::Mutex::new(Duration::ZERO));
        let probe = tokio::spawn({
            let worst = Arc::clone(&worst);
            async move {
                loop {
                    let slept = tokio::time::Instant::now();
                    tokio::time::sleep(TICK).await;
                    let late = slept.elapsed().saturating_sub(TICK);
                    let mut worst = worst.lock().expect("lateness");
                    *worst = late.max(*worst);
                }
            }
        });
        Self { worst, probe }
    }

    fn worst(self) -> Duration {
        self.probe.abort();
        *self.worst.lock().expect("lateness")
    }
}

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
    let lateness = Lateness::watch();
    let started = tokio::time::Instant::now();
    let writers: Vec<_> = (0..4)
        .map(|_| {
            let store = store.clone();
            let next = Arc::clone(&next);
            tokio::spawn(async move {
                let mut longest = Duration::ZERO;
                for _ in 0..WRITES / 4 {
                    let asked = tokio::time::Instant::now();
                    store.admit(WRITE, tokio::time::Instant::now(), true).await;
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
    let late = lateness.worst();
    let paced = (WRITES * WRITE) as f64 / RATE;
    assert!(
        took >= paced * 0.9,
        "{WRITES} writes took {took:.3} s, under the {paced:.3} s the rate allows"
    );
    assert!(
        longest.saturating_sub(late).as_secs_f64() <= took * LONGEST_SHARE,
        "one admission waited {longest:?}, over 1/3 of the {took:.3} s run; \
         timers were at most {late:?} late"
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
    store
        .admit(1 << 20, tokio::time::Instant::now(), true)
        .await;
    assert!(
        asked.elapsed() < Duration::from_millis(10),
        "paced under the bound"
    );

    store.set_admission_for_tests(1.0, 1);
    store.sync().await.expect("sync");
    let asked = tokio::time::Instant::now();
    store
        .admit(1 << 20, tokio::time::Instant::now(), true)
        .await;
    assert!(
        asked.elapsed() < Duration::from_millis(10),
        "paced with nothing unsynced"
    );
    store.close().await.expect("close");
}

/// **A group that is its own only voter is never paced** (#3870), however
/// far its log is ahead of the disk: it has no heartbeats or quorum to
/// protect.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lone_voter_is_not_paced() {
    let dir = tempdir().expect("dir");
    let store = open_behind(dir.path());
    put(&store, 0, 50).await;
    store.set_admission_for_tests(1.0, 1);
    assert!(store.admission_due(), "the log is not behind");
    tokio::time::timeout(
        Duration::from_secs(5),
        store.admit(1 << 20, tokio::time::Instant::now(), false),
    )
    .await
    .expect("a lone voter's write was paced");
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
        .append_pending_at_timed(Index::new(1), records, writers, None)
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
        tokio::spawn(async move {
            store
                .admit(1 << 20, tokio::time::Instant::now(), true)
                .await
        })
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
    assert!(!store.admission_due(), "2 MiB at 1 GB/s was paced");
    store.set_admission_for_tests(1e6, 0);
    assert!(store.admission_due(), "2 MiB at 1 MB/s was not paced");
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
        !store.admission_due(),
        "paced after a sync that finished with nothing new written"
    );

    falls_behind(&store, 9).await;
    store.set_admission_for_tests(1e6, 0);
    assert!(
        store.admission_due(),
        "a sync outrun by its writes left pacing off"
    );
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

/// Whether an admission of a lone voter's write ends while `store`'s fsyncs
/// are held.
async fn admitted_while_held(store: &FrameStore) -> bool {
    let admit = store.admit(WRITE, tokio::time::Instant::now(), false);
    tokio::time::timeout(Duration::from_millis(300), admit)
        .await
        .is_ok()
}

/// **With the limit unsynced, a write waits until all written by then is
/// synced** (#3887), for a lone voter too. The sync already running covers
/// only part of it, so its end does not let the write go.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_over_the_unsynced_limit_waits_for_what_was_written() {
    let dir = tempdir().expect("dir");
    let store = open_behind_unsealed(dir.path());
    store.set_unsynced_limit_for_tests(3 << 20);
    put_big(&store, 0).await;
    store.hold_fsyncs();
    let first = {
        let store = store.clone();
        tokio::spawn(async move { store.sync().await })
    };
    assert!(
        until(|| store.fsyncs_started() > 0).await,
        "the sync never reached its fsync"
    );
    put_big(&store, 4).await;
    let began = store.fsyncs_started();
    let held = !admitted_while_held(&store).await;

    let admitting = {
        let store = store.clone();
        tokio::spawn(async move {
            store
                .admit(WRITE, tokio::time::Instant::now() + BOUND, false)
                .await;
            store.inner.durable.covers(Index::new(8))
        })
    };
    // Before any assert: a parked fsync would hang the runtime's shutdown.
    store.release_fsyncs();
    assert!(held, "the write was not held");
    first.await.expect("join").expect("sync");
    let covered = tokio::time::timeout(BOUND, admitting)
        .await
        .expect("held after the log was synced")
        .expect("join");
    assert!(covered, "the write went before the second sync landed");
    assert!(store.fsyncs_started() > began, "no second sync ran");
    store.close().await.expect("close");
}

/// **Half the limit unsynced starts a flush and holds nothing**, so a disk
/// that keeps up never reaches the limit between periodic syncs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn half_the_unsynced_limit_flushes_early() {
    let dir = tempdir().expect("dir");
    let store = open_behind_unsealed(dir.path());
    store.set_unsynced_limit_for_tests(4 << 20);
    put(&store, 0, 1).await;
    assert!(!store.admission_due(), "one small write was due a flush");
    put_big(&store, 1).await;
    assert!(store.admission_due(), "no flush was due at half the limit");
    assert!(admitted_while_held(&store).await, "held at half the limit");
    assert!(
        until(|| store.inner.durable.covers(Index::new(5))).await,
        "nothing flushed the log"
    );
    store.close().await.expect("close");
}

/// **An early flush that finds its writes synced lets the next one be asked
/// for.** It runs no sync of its own, so no sync is there to allow it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_early_flush_with_nothing_to_do_allows_the_next() {
    let dir = tempdir().expect("dir");
    let store = open_behind_unsealed(dir.path());
    put(&store, 0, 1).await;
    store.sync().await.expect("sync");
    let syncs = store.syncs();
    assert!(
        store.inner.pacing.ask_flush(),
        "a flush was already asked for"
    );
    store.request_flush();
    assert!(
        until(|| store.inner.pacing.ask_flush()).await,
        "the flush that had nothing to do blocks the next"
    );
    assert_eq!(store.syncs(), syncs, "the flush ran a sync");
    store.close().await.expect("close");
}

/// **A cut that leaves nothing unsynced leaves nothing to wait for.** The
/// bytes it dropped still count as unsynced, and no sync is owed for them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_write_after_a_cut_is_not_held_for_what_it_dropped() {
    let dir = tempdir().expect("dir");
    let store = open_behind_unsealed(dir.path());
    store.set_unsynced_limit_for_tests(1 << 20);
    put(&store, 0, 1).await;
    store.sync().await.expect("sync");
    put_big(&store, 1).await;
    RaftStore::truncate(&store, Index::new(1))
        .await
        .expect("truncate");
    assert!(admitted_while_held(&store).await, "held for dropped bytes");
    store.close().await.expect("close");
}

/// **Once an active segment reaches the hard ceiling behind a pending seal,
/// a leader waits past `SEAL_HOLD` until the seal settles** (#3748).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn active_segment_at_hard_ceiling_waits_past_seal_hold_until_seal_settles() {
    let dir = tempdir().expect("dir");
    let mut config = frame_config(FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    });
    config.frames.segment_bytes = 2 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open");
    store.set_seal_hold_for_tests(Duration::from_millis(50));
    // Keep the hard ceiling above the first append into the new active
    // segment, then cross it with a second append while the seal is held.
    store.set_hard_ceiling_for_tests(3 << 20);
    store.hold_fsyncs();

    let mut at = 0;
    while store.inner.log.read().sealing().is_none() {
        put_big(&store, at).await;
        at += 4;
    }
    assert!(
        store.inner.ceiling.over_hard_limit().is_none(),
        "hard ceiling fired immediately after rolling"
    );
    while store.inner.ceiling.over_hard_limit().is_none() {
        put_big(&store, at).await;
        at += 4;
    }
    assert!(
        store.admission_due(),
        "hard ceiling did not mark admission due"
    );

    let admitting = {
        let store = store.clone();
        tokio::spawn(async move {
            store.admit(WRITE, tokio::time::Instant::now(), false).await;
        })
    };
    // Sleep well past SEAL_HOLD (50 ms) while fsyncs remain held.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let still_held = !admitting.is_finished();
    // Release before asserting so a failure cannot hang runtime shutdown.
    store.release_fsyncs();
    assert!(
        still_held,
        "hard ceiling returned at SEAL_HOLD before seal settled"
    );

    tokio::time::timeout(BOUND, admitting)
        .await
        .expect("hard ceiling remained blocked after the seal settled")
        .expect("join");
    assert!(
        store.inner.ceiling.over_hard_limit().is_none(),
        "seal still appeared over the hard limit after admit returned"
    );
    store.close().await.expect("close");
}
