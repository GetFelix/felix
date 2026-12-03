//! Power cuts around the frame store's group commit, on the simulator's
//! filesystem. What reopens must hold every entry whose callback fired, or
//! that `flushed` named, be a prefix of what was written, and take the next
//! append.
//!
//! Built only with the `sim` feature.

use std::path::PathBuf;
use std::sync::Arc;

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
    raft.frame_store().crash_for_tests();
    drop(raft);
    let reopened = all(&sim.open(FsyncMode::OnCommit)).await.expect("read");
    assert_eq!(reopened.last(), Some(&next), "{at}");
    found.len()
}

/// Arm a cut for the next frame append under `sim`. Returns where it
/// landed once it has: the torn segment and its length just before the
/// reboot, which is everything the process wrote to it.
fn arm(sim: &Sim, seed: u64) -> Arc<parking_lot::Mutex<Option<PathBuf>>> {
    let landed = Arc::new(parking_lot::Mutex::new(None));
    let on_cut = Arc::clone(&landed);
    sim_fs::arm_power_cut(&sim.0, seed, move |path, _| {
        *on_cut.lock() = Some(path.to_path_buf());
    })
    .expect("arm");
    landed
}

/// Reboot into what the armed cut left, and check it took bytes the
/// process had written to the torn frame segment.
fn reboot_short(sim: &Sim, landed: &parking_lot::Mutex<Option<PathBuf>>, at: &str) {
    let path = landed.lock().clone().expect("the armed cut never went off");
    assert!(
        path.extension().is_some_and(|ext| ext == "frames"),
        "{at}: the cut tore {path:?}, not a frame segment"
    );
    let written = sim_fs::file_len(&sim.0, &path)
        .expect("len")
        .expect("the segment");
    assert!(sim_fs::reboot(&sim.0).expect("reboot"), "{at}: no cut");
    let kept = sim_fs::file_len(&sim.0, &path).expect("len").unwrap_or(0);
    assert!(
        kept < written,
        "{at}: the cut dropped nothing ({kept} of {written} bytes kept)"
    );
}

/// The cut tears the first of several appends waiting on one sync. None of
/// their callbacks fired, so they may go, but nothing synced before does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_with_appends_waiting_on_the_sync_keeps_what_was_synced() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("queued", seed);
        let mut raft = sim.open(FsyncMode::OnCommit);
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;

        let store = raft.frame_store().clone();
        let held = store.hold_syncs().await;
        let landed = arm(&sim, seed);
        let mut waiting = Vec::new();
        for batch in written[20..].chunks(2) {
            waiting.push(append(&mut raft, batch).await.expect("append"));
        }
        for flushed in &mut waiting {
            assert!(flushed.as_mut().now_or_never().is_none(), "{at}");
        }
        store.poison("cut".to_owned());
        store.crash_for_tests();
        drop(held);
        drop((raft, store, waiting));
        reboot_short(&sim, &landed, &at);

        // The first waiting batch, 20 and 21, was torn: 21 cannot be whole.
        let kept = recover(&sim, 20, &written, &at).await;
        assert!(kept <= 21, "{at}: {kept} kept past the torn append");
    }
}

/// Entries whose callback fired survive a cut that tears the append after
/// them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_after_the_callback_keeps_the_entries() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("flushed", seed);
        let mut raft = sim.open(FsyncMode::OnCommit);
        let written = entries(0..30);
        append_flushed(&mut raft, &written[..20]).await;
        append(&mut raft, &written[20..26])
            .await
            .expect("append")
            .await
            .expect("flush");
        let landed = arm(&sim, seed);
        let torn = append(&mut raft, &written[26..]).await.expect("append");
        let store = raft.frame_store().clone();
        store.poison("cut".to_owned());
        store.crash_for_tests();
        drop((raft, store, torn));
        reboot_short(&sim, &landed, &at);

        let kept = recover(&sim, 26, &written, &at).await;
        assert!(kept < 30, "{at}: the torn append came back whole");
    }
}

/// **Under written commit, `flushed` names only what a sync covered.** The
/// cut tears an append whose callback fired before any sync reached it:
/// that append may go, and everything `flushed` named stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_under_written_commit_keeps_everything_flushed_named() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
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
        // Counted by Raft, never synced, and torn by the cut.
        let landed = arm(&sim, seed);
        append_flushed(&mut raft, &written[20..]).await;
        let flushed = raft.positions().borrow().flushed.map(|at| at.index);
        assert_eq!(flushed, Some(19), "{at}: flushed ran ahead of the sync");
        let store = raft.frame_store().clone();
        store.poison("cut".to_owned());
        store.crash_for_tests();
        drop((raft, store));
        reboot_short(&sim, &landed, &at);

        let kept = recover(&sim, 20, &written, &at).await;
        assert!(kept < 26, "{at}: the torn append came back whole");
    }
}
