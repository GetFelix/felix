//! Writeback starts as a segment fills (#3666). A backlog left to grow on a
//! slow disk made one seal fsync take about 7 s, while openraft's core
//! awaited the append behind it.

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
    store.set_writeback_for_tests(4 * 1024);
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

/// **Under `None` nothing is written back or flushed unasked.** That mode syncs
/// only when told to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_that_syncs_only_when_asked_starts_no_flush() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::None);
    store.set_writeback_for_tests(1024);
    put(&store, 0, 200).await;
    put(&store, 200, 200).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!((store.syncs(), store.writebacks()), (0, 0));
    store.close().await.expect("close");
}
