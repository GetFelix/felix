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

/// **Writeback starts with the backlog, not the timer.** Once the bytes
/// written and not synced pass the writeback size, an append starts a
/// flush that covers them, and the append does not wait for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backlog_past_the_writeback_size_starts_a_flush() {
    let dir = tempdir().expect("dir");
    let store = open_quiet(dir.path());
    store.set_writeback_for_tests(4 * 1024, u64::MAX);
    put(&store, 0, 1).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(store.syncs(), 0, "a flush under the writeback size");

    put(&store, 1, 200).await;
    assert!(
        until(|| store.durable_offset() == 201).await,
        "no flush covered a backlog past the writeback size (syncs {})",
        store.syncs()
    );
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
