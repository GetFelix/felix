//! A flush that fails while another sync of the same file runs, on the
//! simulator's filesystem, where a failed flush is reported to one fsync
//! only, as Linux reports a writeback error once per file.
//!
//! Built only with the `sim` feature.

use std::path::PathBuf;

use super::seal::{Releasing, Stop, roll_to, spare_ready};
use super::*;
use crate::sim_fs;

struct Root(PathBuf);

impl Root {
    fn new(name: &str) -> Self {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-dropped-flush-{}-{name}",
            std::process::id()
        ));
        sim_fs::register_root(&root);
        crate::io::create_dir_all_durable(&root.join("shard")).expect("dir");
        Self(root)
    }

    fn shard(&self) -> PathBuf {
        self.0.join("shard")
    }
}

impl Drop for Root {
    fn drop(&mut self) {
        sim_fs::unregister_root(&self.0);
    }
}

/// **A flush whose caller went away keeps its turn until its sync
/// returns.** Its sync of the active segment takes a one-time EIO. A second
/// flush must not sync beside it, see its own sync pass, and raise the
/// durable bound before the first has poisoned the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_flush_keeps_its_turn_until_its_sync_returns() {
    let root = Root::new("turn");
    let store = open_store_unrolled(&root.shard(), FsyncMode::OnCommit);
    let _release = Releasing(store.clone());
    spare_ready(&store).await;
    put(&store, 0, 3).await;
    store.sync().await.expect("sync");
    put(&store, 3, 2).await;
    let durable = store.durable_next_index();

    store.hold_fsyncs();
    store.hold_seal(SealStep::SyncFailed);
    let started = store.fsyncs_started();
    let sync = |store: &FrameStore| {
        let store = store.clone();
        tokio::spawn(async move { store.sync().await })
    };
    let dropped = sync(&store);
    let reached = until(|| store.fsyncs_started() > started).await;
    dropped.abort();
    let _ = dropped.await;
    sim_fs::fail_flush(&root.0, 0).expect("arm the failure");
    let second = sync(&store);
    tokio::time::sleep(Duration::from_millis(200)).await;

    // One sync goes and fails. If both reached the gate, the other follows.
    store.pass_fsyncs(1);
    let failed = until(|| store.seal_reached(SealStep::SyncFailed) == 1).await;
    store.release_fsyncs();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let through = store.durable_next_index();
    let early = second.is_finished();
    store.release_seals();

    assert!(reached, "the first flush never reached its fsync");
    assert!(failed, "no sync took the failure");
    assert_eq!(
        through, durable,
        "a flush raised the durable bound while another's sync had failed"
    );
    assert!(
        !early,
        "a flush returned before the failed one poisoned the log"
    );
    let second = tokio::time::timeout(BOUND, second)
        .await
        .expect("the second flush finished")
        .expect("task");
    assert!(
        second.is_err(),
        "a flush passed after a failed one: {second:?}"
    );
    assert!(
        store.inner.failed.lock().is_some(),
        "the log is not poisoned"
    );
    assert!(sim_fs::flush_failed(&root.0).expect("root"));
}

/// **A seal does not raise the durable bound after a spare's directory sync
/// failed.** The spare's sync takes the directory's one-time EIO after the
/// seal's rename and has not poisoned the log yet. The seal's own directory
/// sync would pass without the rename on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_seal_after_a_spare_whose_directory_sync_failed_raises_nothing() {
    let root = Root::new("spare");
    let store = open_store(&root.shard(), FsyncMode::OnCommit);
    let mut raft = RaftLog::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process())
        .expect("a Raft log");
    let _release = Releasing(store.clone());
    spare_ready(&store).await;
    roll_to(&mut raft, &super::seal::history(0..40), Stop::Renamed).await;
    let durable = store.durable_next_index();
    assert!(
        durable < store.tail_index_now(),
        "nothing for the seal to raise"
    );

    // The roll took the spare, so this builds one.
    store.hold_seal(SealStep::SpareSyncFailed);
    sim_fs::fail_flush(&root.0, 0).expect("arm the failure");
    build_spare(&store.inner);
    let failed = until(|| store.seal_reached(SealStep::SpareSyncFailed) == 1).await;
    store.release_seal(SealStep::Renamed);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let through = store.durable_next_index();
    store.release_seals();

    assert!(failed, "the spare's directory sync did not fail");
    assert_eq!(
        store.seal_reached(SealStep::DirSynced),
        0,
        "the seal's directory sync passed"
    );
    assert_eq!(
        through, durable,
        "a seal raised the durable bound while a spare's sync had failed"
    );
    assert!(
        until(|| store.inner.failed.lock().is_some()).await,
        "the spare's failed sync left the log usable"
    );
    assert!(sim_fs::flush_failed(&root.0).expect("root"));
    assert!(store.sync().await.is_err(), "a poisoned store synced");
    assert_eq!(store.durable_next_index(), durable);
}

/// **A vote is not saved on a directory sync that passed after another
/// failed.** A spare's directory sync takes the one-time EIO and has not
/// poisoned the log yet. The vote's own sync of the directory then passes,
/// but its rename may not be on disk: granting it could let the node vote
/// twice in one term after a power cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_vote_after_a_failed_directory_sync_is_refused() {
    let root = Root::new("vote");
    let store = open_store(&root.shard(), FsyncMode::OnCommit);
    let _release = Releasing(store.clone());
    spare_ready(&store).await;
    let spare = store.inner.log.write().take_spare().expect("a spare");
    crate::fs::remove_file(spare.path()).expect("remove the spare");

    store.hold_seal(SealStep::SpareSyncFailed);
    sim_fs::fail_flush(&root.0, 0).expect("arm the failure");
    build_spare(&store.inner);
    let failed = until(|| store.seal_reached(SealStep::SpareSyncFailed) == 1).await;
    let saved = store.save_vote(2, "b2", false).await;
    store.release_seals();

    assert!(failed, "the spare's directory sync did not fail");
    assert!(
        saved.is_err(),
        "a vote was saved after a failed sync: {saved:?}"
    );
    assert!(
        until(|| store.inner.failed.lock().is_some()).await,
        "the log is not poisoned"
    );
    assert!(sim_fs::flush_failed(&root.0).expect("root"));
}

/// **A failed directory sync outlives the store, until the directory goes.**
/// A store opened again at the same path in this process keeps the failure,
/// since nothing in its open rewrites what the failure may have dropped. A
/// store opened after the directory was removed and made again starts clean.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_directory_outlives_its_store_until_it_is_removed() {
    let root = Root::new("reopen");
    let store = open_store(&root.shard(), FsyncMode::OnCommit);
    spare_ready(&store).await;
    // The vote's file sync passes and its directory sync fails.
    sim_fs::fail_flush(&root.0, 1).expect("arm");
    let failed = store.save_vote(2, "b2", false).await;
    assert!(failed.is_err(), "the armed failure");
    assert!(sim_fs::flush_failed(&root.0).expect("root"));
    assert!(
        store.inner.failed.lock().is_some(),
        "the log is not poisoned"
    );
    let _ = store.close().await;
    drop(store);

    // Opened again in place: the open or the next vote fails.
    let reopened = FrameStore::open(
        &root.shard(),
        "t/ns/raft/0",
        frame_config(FsyncMode::OnCommit),
    );
    if let Ok(store) = reopened {
        let saved = store.save_vote(3, "b3", false).await;
        assert!(saved.is_err(), "a reopen forgot the failed sync: {saved:?}");
        let _ = store.close().await;
    }

    crate::fs::remove_dir_all(root.shard()).expect("delete the shard");
    crate::io::create_dir_all_durable(&root.shard()).expect("make it again");
    let store = open_store(&root.shard(), FsyncMode::OnCommit);
    store
        .save_vote(3, "b3", false)
        .await
        .expect("a vote in the new shard");
    store.close().await.expect("close");
    drop(store);
    assert!(
        until(|| !crate::io::dir_syncs::tracked(&root.shard())).await,
        "a closed store left its directory tracked"
    );
}

/// **A store opened again while an old one's seal syncs the directory waits
/// for that sync.** The old store's seal renamed its segment and its
/// directory sync took the one-time EIO. The store was never closed, so
/// nothing waited for the seal. A vote in the new store must not
/// pass on its own sync of the directory beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_store_waits_for_an_old_seals_failed_sync() {
    let root = Root::new("reopen-seal");
    let store = open_store(&root.shard(), FsyncMode::OnCommit);
    let mut raft = RaftLog::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process())
        .expect("a Raft log");
    let _release = Releasing(store.clone());
    spare_ready(&store).await;
    roll_to(&mut raft, &super::seal::history(0..40), Stop::Renamed).await;

    let (parked, release) = crate::io::dir_syncs::tests::park_next(&root.shard());
    sim_fs::fail_flush(&root.0, 0).expect("arm the failure");
    store.release_seal(SealStep::Renamed);
    let at = tokio::task::spawn_blocking(move || parked.recv_timeout(BOUND))
        .await
        .expect("task");
    at.expect("the seal's directory sync parked");

    // A close waits for the seal, so no reopen gets the lock this early.
    // The lock is handed over by hand to check that the tracker holds if
    // some path ever lets it go sooner.
    let lock = store.inner.dir_lock.lock().take().expect("the lock");
    let shard = root.shard();
    let voting = tokio::spawn(async move {
        let store = tokio::task::spawn_blocking(move || {
            FrameStore::open_holding(
                &shard,
                "t/ns/raft/0",
                frame_config(FsyncMode::OnCommit),
                lock,
            )
        })
        .await
        .expect("task")?;
        let saved = store.save_vote(3, "b3", false).await;
        let _ = store.close().await;
        saved
    });
    tokio::time::sleep(Duration::from_millis(200)).await;
    let early = voting.is_finished();
    drop(release);

    assert!(
        !early,
        "the new store's vote returned beside the old seal's sync"
    );
    let saved = tokio::time::timeout(BOUND, voting)
        .await
        .expect("the vote finished")
        .expect("task");
    assert!(
        saved.is_err(),
        "a vote was saved after the old seal's sync failed: {saved:?}"
    );
    assert_eq!(store.seal_reached(SealStep::DirSynced), 0);
    assert!(sim_fs::flush_failed(&root.0).expect("root"));
}
