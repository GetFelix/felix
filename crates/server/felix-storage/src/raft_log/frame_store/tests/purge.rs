//! A purge drops its segments under the log's lock and unlinks them after
//! letting it go (#3263).

use super::*;
use crate::log::Index;
use crate::raft_log::frame_log::segment_firsts;

fn on_disk(dir: &Path) -> Vec<u64> {
    segment_firsts(dir)
        .expect("segments")
        .into_iter()
        .map(Index::get)
        .collect()
}

/// **An append completes while a purge's unlinks are held.** The unlinks
/// and their directory syncs run off the log's lock, so a slow device holds
/// the purge and nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_completes_while_a_purges_unlinks_are_held() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 40).await;
    store.sync().await.expect("sync");
    let before = on_disk(dir.path());
    assert!(before.len() > 2, "{before:?}");

    store.hold_unlinks();
    let trim = tokio::spawn({
        let store = store.clone();
        async move { store.trim_before(Index::new(30)).await }
    });
    let reached = until(|| store.unlinks_started() > 0).await;
    // In a task of its own: an append that blocks on the log's lock would
    // block the worker polling it, and with it any timeout around it.
    let append = tokio::spawn({
        let store = store.clone();
        async move { put(&store, 40, 1).await }
    });
    let appended = tokio::time::timeout(Duration::from_secs(2), append).await;
    let held = on_disk(dir.path());
    store.release_unlinks();

    assert!(reached, "the purge never reached its unlinks");
    appended
        .expect("an append waited for a purge's unlinks")
        .expect("append");
    assert_eq!(held.first(), before.first(), "removed while held");
    tokio::time::timeout(BOUND, trim)
        .await
        .expect("the purge finished")
        .expect("task")
        .expect("purge");
    assert!(on_disk(dir.path())[0] > before[0]);
}

/// **A crash between the drop and the unlink leaves a segment the next open
/// hides and the next purge removes.** The directory is copied while the
/// unlinks are held, which is what a crash at that point leaves on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_segment_a_crash_left_behind_a_purge_is_never_read() {
    let dir = tempdir().expect("dir");
    let crashed = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    let entries: Vec<_> = (0..40).map(|index| normal(1, index, "x")).collect();
    append_flushed(&mut raft, &entries).await;
    let before = on_disk(dir.path());

    store.hold_unlinks();
    raft.purge(log_id(1, 29)).await.expect("purge");
    let reached = until(|| store.unlinks_started() > 0).await;
    for entry in std::fs::read_dir(dir.path()).expect("dir") {
        let path = entry.expect("entry").path();
        if path.is_file() {
            std::fs::copy(&path, crashed.path().join(path.file_name().expect("name")))
                .expect("copy");
        }
    }
    store.release_unlinks();
    assert!(reached, "the purge never reached its unlinks");
    raft.drain_flushes().await.expect("drain");
    assert!(
        on_disk(dir.path())[0] > before[0],
        "the purge removed nothing"
    );

    let mut raft = open_frames(&crashed);
    assert_eq!(on_disk(crashed.path()), before, "the leftover is on disk");
    // An open cannot tell the leftover from a re-formed copy's base, so it
    // keeps both and hides them from Raft reads.
    assert_eq!(
        raft.frame_store().inner.log.read().first_index(),
        Index::new(30)
    );
    let state = raft.get_log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 29)));
    assert_eq!(state.last_log_id, Some(log_id(1, 39)));
    let mut reader = raft.get_log_reader().await;
    let read = reader.try_get_log_entries(30..40).await.expect("read");
    assert_eq!(
        read.iter()
            .map(|entry| entry.log_id.index)
            .collect::<Vec<_>>(),
        (30..40).collect::<Vec<_>>()
    );

    raft.purge(log_id(1, 35)).await.expect("purge");
    raft.drain_flushes().await.expect("drain");
    assert!(
        on_disk(crashed.path())[0] > before[0],
        "the next purge left the leftover"
    );
}
