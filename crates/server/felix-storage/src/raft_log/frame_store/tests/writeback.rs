//! The unsynced backlog stays bounded (#3666): past the writeback size an
//! append starts a flush, and past the pace size it waits a little for
//! one. A backlog left to grow on a slow disk made one seal fsync take
//! about 7 s, while openraft's core awaited the append behind it.

use std::time::Instant;

use super::*;

/// A periodic store whose own timer never comes during a test, so every
/// flush seen here was started by an append.
fn open_quiet(dir: &Path) -> FrameStore {
    open_store_unrolled(
        dir,
        FsyncMode::Periodic {
            interval: Duration::from_secs(3600),
        },
    )
}

/// **Writeback starts with the backlog, not the timer.** Once the writeback
/// size is written past the last writeback and the last sync, an append
/// starts writeback and does not wait for it. On Linux that is
/// `sync_file_range`, which is not a sync: the durable bound stays where it
/// was. Elsewhere it falls back to a flush, which raises it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backlog_past_the_writeback_size_starts_writeback() {
    let dir = tempdir().expect("dir");
    let store = open_quiet(dir.path());
    store.set_writeback_for_tests(4 * 1024, u64::MAX);
    put(&store, 0, 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(store.writebacks(), 0, "writeback under the writeback size");

    put(&store, 1, 200).await;
    assert_eq!(
        store.writebacks(),
        1,
        "no writeback past the writeback size"
    );
    if cfg!(target_os = "linux") {
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            (store.syncs(), store.durable_offset()),
            (0, 0),
            "writeback counted as a sync"
        );
    } else {
        assert!(
            until(|| store.durable_offset() == 201).await,
            "the fallback flush never covered the backlog"
        );
    }
    // Until another writeback size is written, no other starts.
    put(&store, 201, 1).await;
    assert_eq!(store.writebacks(), 1);
    store.close().await.expect("close");
}

/// **The pace size follows the measured sync rate.** About 250 ms of it,
/// averaged over a few syncs, and kept between its floor and cap, so a
/// fast disk is never paced and a slow one's syncs stay short. Small syncs
/// do not count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pace_size_follows_the_sync_rate() {
    let dir = tempdir().expect("dir");
    let store = open_quiet(dir.path());
    assert_eq!(store.pace_bytes(), PACE_BYTES);
    store.measure_pace(PACE_SAMPLE_BYTES - 1, Duration::from_millis(1));
    assert_eq!(store.pace_bytes(), PACE_BYTES, "a small sync counted");

    // 8 GiB/s: a quarter second is past the cap.
    for _ in 0..64 {
        store.measure_pace(8 << 30, Duration::from_secs(1));
    }
    assert!(
        store.pace_bytes() > PACE_CAP - (1 << 20),
        "{}",
        store.pace_bytes()
    );
    // 40 MiB/s: a quarter second is under the floor.
    for _ in 0..64 {
        store.measure_pace(40 << 20, Duration::from_secs(1));
    }
    assert!(
        store.pace_bytes() < PACE_FLOOR + (1 << 20),
        "{}",
        store.pace_bytes()
    );
    // 400 MiB/s: about 100 MiB.
    for _ in 0..64 {
        store.measure_pace(400 << 20, Duration::from_secs(1));
    }
    let size = store.pace_bytes();
    assert!((95 << 20..=105 << 20).contains(&size), "{size}");
    store.close().await.expect("close");
}

/// **A backlog past the pace size makes the append wait, briefly.** With
/// no flush coming, the append waits about [`APPEND_WAIT`] and then writes
/// anyway: openraft's core awaits it. Once a flush has covered the
/// backlog, appends no longer wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_append_over_the_pace_size_waits_briefly_for_a_flush() {
    let dir = tempdir().expect("dir");
    let store = open_quiet(dir.path());
    store.set_writeback_for_tests(u64::MAX, 4 * 1024);
    put(&store, 0, 200).await;
    assert_eq!(store.paced(), 0);

    let asked = Instant::now();
    tokio::time::timeout(BOUND, put(&store, 200, 1))
        .await
        .expect("a paced append returned with no flush coming");
    let waited = asked.elapsed();
    assert!(
        waited >= APPEND_WAIT / 2,
        "the append did not wait on the backlog ({waited:?})"
    );
    assert_eq!(store.paced(), 1);
    assert_eq!(store.tail_now(), 201);

    store.sync().await.expect("sync");
    put(&store, 201, 1).await;
    assert_eq!(
        store.paced(),
        1,
        "an append waited after a flush covered the backlog"
    );
    store.close().await.expect("close");
}

/// **Under `None` nothing is paced or flushed unasked.** That mode syncs
/// only when told to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_that_syncs_only_when_asked_starts_no_flush() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::None);
    store.set_writeback_for_tests(1024, 1024);
    put(&store, 0, 200).await;
    put(&store, 200, 200).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!((store.syncs(), store.paced()), (0, 0));
    store.close().await.expect("close");
}
