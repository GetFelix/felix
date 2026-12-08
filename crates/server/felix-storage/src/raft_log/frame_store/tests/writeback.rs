//! Appends leave the disk to the syncs (#3732). Starting writeback every
//! 16 MiB written raised p99 on a periodic rf3 bench, and the ceiling budget
//! already keeps the Raft core off a slow seal.

use super::*;

/// **An append starts no flush of its own.** A periodic store whose timer
/// never comes during the test syncs nothing while far more is written
/// than any writeback threshold, until a sync is asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn appends_under_periodic_start_no_flush() {
    let dir = tempdir().expect("dir");
    let mut config = frame_config(FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    });
    // Big enough that 40 MiB rolls no segment, whose seal would flush.
    config.frames.segment_bytes = 64 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open");
    for at in (0..80).step_by(4) {
        put_big(&store, at).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        (store.syncs(), store.durable_offset()),
        (0, 0),
        "an append flushed the log"
    );
    store.sync().await.expect("sync");
    assert_eq!(store.durable_offset(), 80);
    store.close().await.expect("close");
}
