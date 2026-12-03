//! Power cuts around the frame store's group commit, on the simulator's
//! filesystem. What reopens must hold every entry whose callback fired, or
//! that `flushed` named, be a prefix of what was written, and take the next
//! append.
//!
//! Built only with the `sim` feature.

use std::path::PathBuf;

use super::*;
use crate::raft_log::tests::TestEntry;
use crate::sim_fs;

const SEEDS: u64 = 8;

struct Sim(PathBuf);

impl Sim {
    fn new(name: &str, seed: u64) -> Self {
        let root = std::env::temp_dir().join(format!(
            "felix-simfs-frame-store-{}-{name}-{seed}",
            std::process::id()
        ));
        sim_fs::register_root(&root);
        crate::io::create_dir_all_durable(&root.join("shard")).expect("dir");
        Self(root)
    }

    fn open(&self, mode: FsyncMode) -> Raft {
        let store = open_store(&self.0.join("shard"), mode);
        RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process())
            .expect("a Raft log")
    }

    fn open_written(&self, mode: FsyncMode) -> Raft {
        crate::run_state::begin(&self.0, true, None, None, || false, || [7; 16]).expect("begin");
        self.open(mode)
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        sim_fs::unregister_root(&self.0);
    }
}

fn entries(range: std::ops::Range<u64>) -> Vec<TestEntry> {
    range
        .map(|index| match index % 10 {
            0 => blank(1 + index / 10, index),
            _ => normal(
                1 + index / 10,
                index,
                &format!("{index}:{}", "x".repeat(40)),
            ),
        })
        .collect()
}

/// Open what the cut left. It must hold at least the first `kept` of
/// `written` and nothing that is not a prefix of it, then take an append
/// that survives a reopen. Returns how many came back.
async fn recover(sim: &Sim, kept: usize, written: &[TestEntry], at: &str) -> usize {
    let mut raft = sim.open(FsyncMode::OnCommit);
    let found = all(&raft).await.expect("read after the cut");
    assert!(found.len() >= kept, "{at}: {} of {kept} kept", found.len());
    assert!(
        found.len() <= written.len() && found == written[..found.len()],
        "{at}: not a prefix of what was written"
    );
    assert_eq!(
        raft.log_state().await.expect("state").last_log_id,
        found.last().map(|entry| entry.log_id),
        "{at}"
    );
    let next = normal(1_000, found.len() as u64, "after the cut");
    append_flushed(&mut raft, std::slice::from_ref(&next)).await;
    drop(raft);
    let reopened = all(&sim.open(FsyncMode::OnCommit)).await.expect("read");
    assert_eq!(reopened.last(), Some(&next), "{at}");
    found.len()
}

/// The cut lands while appends wait on one sync. None of their callbacks
/// fired, so they may go, but nothing synced before does. The cut keeps any
/// subset of the unsynced pages, so it also tears frames part way. (An
/// armed cut inside the write is for record segments only: the simulator
/// does not know frame segments.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_with_appends_waiting_on_the_sync_keeps_what_was_synced() {
    for seed in 0..SEEDS {
        let sim = Sim::new("queued", seed);
        let mut raft = sim.open(FsyncMode::OnCommit);
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;

        let store = raft.frame_store().clone();
        let held = store.hold_syncs().await;
        let mut waiting = Vec::new();
        for batch in written[20..].chunks(2) {
            waiting.push(append(&mut raft, batch).await.expect("append"));
        }
        assert_eq!(all(&raft).await.expect("read"), written);
        for flushed in &mut waiting {
            assert!(flushed.as_mut().now_or_never().is_none(), "seed {seed}");
        }
        sim_fs::crash(&sim.0, seed).expect("crash");
        store.poison("cut".to_owned());
        drop(held);
        drop((raft, store, waiting));

        recover(&sim, 20, &written, &format!("seed {seed}")).await;
    }
}

/// The cut lands after the callback fired: every entry is there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_after_the_callback_keeps_the_entries() {
    for seed in 0..SEEDS {
        let sim = Sim::new("flushed", seed);
        let mut raft = sim.open(FsyncMode::OnCommit);
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;
        append(&mut raft, &written[20..])
            .await
            .expect("append")
            .await
            .expect("flush");
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop(raft);

        let kept = recover(&sim, 26, &written, &format!("seed {seed}")).await;
        assert_eq!(kept, 26, "seed {seed}");
    }
}

/// **Under written commit, `flushed` names only what a sync covered.** The
/// cut lands after callbacks fired for entries no sync reached: those may
/// go, and everything `flushed` named stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_under_written_commit_keeps_everything_flushed_named() {
    for seed in 0..SEEDS {
        let sim = Sim::new("written", seed);
        let mut raft = sim.open_written(FsyncMode::None);
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;
        RaftStore::sync(raft.frame_store()).await.expect("sync");
        let mut positions = raft.positions();
        tokio::time::timeout(
            BOUND,
            positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == 19)),
        )
        .await
        .expect("flushed")
        .expect("open");
        // Counted by Raft, never synced.
        append_flushed(&mut raft, &written[20..]).await;
        let flushed = raft.positions().borrow().flushed.map(|at| at.index);
        assert_eq!(
            flushed,
            Some(19),
            "seed {seed}: flushed ran ahead of the sync"
        );
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop(raft);

        recover(&sim, 20, &written, &format!("seed {seed}")).await;
    }
}
