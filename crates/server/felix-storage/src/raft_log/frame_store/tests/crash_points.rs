//! Power cuts around the frame store's group commit, on the simulator's
//! filesystem. What reopens must hold every entry whose callback fired, or
//! that `flushed` named, be a prefix of what was written, and take the next
//! append.
//!
//! Built only with the `sim` feature.

use crate::log::Index;
use std::path::PathBuf;
use std::sync::Arc;

use super::*;
use crate::raft_log::frame_store::writer::APPEND_WAIT;
use crate::raft_log::tests::TestEntry;
use crate::segment::frame::{FRAME_SEGMENT_HEADER_LEN, FRAME_SEGMENT_SUFFIX, FrameSegmentHeader};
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

    fn open_unrolled(&self, mode: FsyncMode) -> Raft {
        let store = open_store_unrolled(&self.0.join("shard"), mode);
        RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process())
            .expect("a Raft log")
    }

    fn open_written_unrolled(&self, mode: FsyncMode) -> Raft {
        crate::run_state::begin(&self.0, true, None, None, || false, || [7; 16]).expect("begin");
        self.open_unrolled(mode)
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
    let before = frame_lengths(sim, path.parent().expect("a directory"));
    assert!(sim_fs::reboot(&sim.0).expect("reboot"), "{at}: no cut");
    let Some(kept) = sim_fs::file_len(&sim.0, &path).expect("len") else {
        // Its create never reached the disk: everything written went.
        return;
    };
    let written = match before.get(&path) {
        Some(&written) => written,
        // A provisional segment a flush renamed after the cut. The reboot
        // undid the rename, and its header names where it went.
        None => {
            let bytes = sim_fs::unobserved(|| crate::fs::read(sim.0.join(&path))).expect("read");
            let Some(header) = bytes
                .get(..FRAME_SEGMENT_HEADER_LEN as usize)
                .and_then(|header| FrameSegmentHeader::decode(header).ok())
            else {
                // The process wrote a whole header before any frame.
                return;
            };
            let live =
                path.with_file_name(format!("{:020}{FRAME_SEGMENT_SUFFIX}", header.first_index));
            *before
                .get(&live)
                .unwrap_or_else(|| panic!("{at}: {path:?} was neither there nor renamed"))
        }
    };
    assert!(
        kept < written,
        "{at}: the cut dropped nothing ({kept} of {written} bytes kept)"
    );
}

/// The length of every frame segment in `dir` below the root, by path.
fn frame_lengths(sim: &Sim, dir: &std::path::Path) -> std::collections::HashMap<PathBuf, u64> {
    crate::fs::read_dir(sim.0.join(dir))
        .expect("list")
        .map(|entry| dir.join(entry.expect("entry").file_name()))
        .filter(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .filter_map(|path| {
            let len = sim_fs::file_len(&sim.0, &path).expect("len")?;
            Some((path, len))
        })
        .collect()
}

/// The cut tears the first of several appends waiting on one sync. None of
/// their callbacks fired, so they may go, but nothing synced before does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_with_appends_waiting_on_the_sync_keeps_what_was_synced() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("queued", seed);
        let mut raft = sim.open_unrolled(FsyncMode::OnCommit);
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
        // No roll, which asks for a flush of its own.
        let mut raft = sim.open_written_unrolled(FsyncMode::None);
        let written = entries(0..26);
        append_flushed(&mut raft, &written[..20]).await;
        RaftStore::sync(raft.frame_store()).await.expect("sync");
        let mut positions = raft.positions();
        tokio::time::timeout(
            BOUND,
            positions.wait_for(|at| at.flushed.is_some_and(|at| at.index == Index::new(19))),
        )
        .await
        .expect("flushed")
        .expect("open");
        // Counted by Raft, never synced, and torn by the cut.
        let landed = arm(&sim, seed);
        append_flushed(&mut raft, &written[20..]).await;
        let flushed = raft.positions().borrow().flushed.map(|at| at.index);
        assert_eq!(
            flushed,
            Some(Index::new(19)),
            "{at}: flushed ran ahead of the sync"
        );
        let store = raft.frame_store().clone();
        store.poison("cut".to_owned());
        store.crash_for_tests();
        drop((raft, store));
        reboot_short(&sim, &landed, &at);

        let kept = recover(&sim, 20, &written, &at).await;
        assert!(kept < 26, "{at}: the torn append came back whole");
    }
}

use super::seal::{Releasing, STOPS, Stop, history, release, roll_to, spare_ready, until};

/// The modes a seal is cut in. A broker never gives a Raft log `None` (it
/// maps it to `Periodic`), so that run repeats the written-commit cases.
const MODES: [FsyncMode; 3] = [
    FsyncMode::OnCommit,
    FsyncMode::Periodic {
        interval: Duration::from_secs(3600),
    },
    FsyncMode::None,
];

impl Sim {
    fn open_in(&self, mode: FsyncMode) -> Raft {
        if mode == FsyncMode::OnCommit {
            self.open(mode)
        } else {
            self.open_written(mode)
        }
    }

    /// The provisional files, as paths below the root.
    fn provisional(&self) -> Vec<PathBuf> {
        let mut names: Vec<PathBuf> = crate::fs::read_dir(self.0.join("shard"))
            .expect("list")
            .map(|entry| entry.expect("entry").file_name())
            .filter(|name| name.to_string_lossy().starts_with("pending-"))
            .map(|name| PathBuf::from("shard").join(name))
            .collect();
        names.sort();
        names
    }
}

/// Open what a cut or a crash left, and check the open settled every
/// provisional file: only the new spare may be there.
async fn settled(sim: &Sim, at: &str) {
    let raft = sim.open(FsyncMode::OnCommit);
    let store = raft.frame_store().clone();
    spare_ready(&store).await;
    let spare = store.spare_path().expect("a spare");
    let spare = PathBuf::from("shard").join(spare.file_name().expect("a name"));
    assert_eq!(
        sim.provisional(),
        vec![spare],
        "{at}: a provisional file outlived the open"
    );
    store.close().await.expect("close");
}

/// **A power cut at each step of a seal keeps what was promised.** Under
/// every mode, the open succeeds, keeps a prefix no shorter than the
/// durable bound, and leaves no provisional file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_at_each_step_of_a_seal_keeps_the_durable_prefix() {
    for mode in MODES {
        for stop in STOPS {
            for seed in 0..SEEDS {
                let at = format!("{mode:?} {stop:?} seed {seed}");
                let sim = Sim::new(
                    &format!("seal-{stop:?}-{}", mode == FsyncMode::OnCommit),
                    seed,
                );
                let mut raft = sim.open_in(mode);
                let store = raft.frame_store().clone();
                let _release = Releasing(store.clone());
                let written = history(0..60);
                append_flushed(&mut raft, &written[..2]).await;
                spare_ready(&store).await;
                let appended = 2 + roll_to(&mut raft, &written[2..], stop).await;
                let durable = store.durable_next_index().get() as usize;
                store.poison("cut".to_owned());
                sim_fs::crash(&sim.0, seed).expect("crash");
                release(&store);
                drop((raft, store));

                settled(&sim, &at).await;
                recover(&sim, durable, &written[..appended], &at).await;
            }
        }
    }
}

/// **A process crash at each step of a seal loses no written entry.**
/// Under written commit every entry counts once written, so a seal the
/// crash interrupted must be finished at open, not thrown away: every
/// entry is there, and the saved commit id is not lowered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_crash_at_each_step_of_a_seal_keeps_every_written_entry() {
    for mode in &MODES[1..] {
        for stop in STOPS.iter().copied().map(Some).chain([None]) {
            let at = format!("{mode:?} {stop:?}");
            let sim = Sim::new(&format!("died-{stop:?}-{}", mode == &MODES[1]), 0);
            let mut raft = sim.open_written(*mode);
            let store = raft.frame_store().clone();
            let _release = Releasing(store.clone());
            let written = history(0..60);
            append_flushed(&mut raft, &written[..2]).await;
            let appended = match stop {
                Some(stop) => {
                    spare_ready(&store).await;
                    2 + roll_to(&mut raft, &written[2..], stop).await
                }
                // During a spare build: the one the seal starts.
                None => {
                    spare_ready(&store).await;
                    store.hold_seal(SealStep::SpareMade);
                    let appended = 2 + roll_to(&mut raft, &written[2..], Stop::Finished).await;
                    until("a spare build", || {
                        store.seal_reached(SealStep::SpareMade) > 0
                    })
                    .await;
                    appended
                }
            };
            let last = appended as u64 - 1;
            assert!(
                store
                    .commit_now(&written_at(last))
                    .is_some_and(|ok| ok.is_ok()),
                "{at}"
            );
            let WriterAt::Generation(generation) =
                store.writer_at(Index::new(last)).await.expect("writer")
            else {
                panic!("{at}: no writer at {last}");
            };
            RaftStore::save_committed(&store, Index::new(last), generation)
                .await
                .expect("save");
            store.commit_written().await;
            sim_fs::process_died(&sim.0);
            // The dead process's flush stays where it stopped while the
            // new one opens, and goes, poisoned, even if a check fails.
            let dead = Dead(store.clone());
            let reopened = sim.open_written(*mode);
            assert_eq!(
                all(&reopened).await.expect("read"),
                written[..appended],
                "{at}: a written entry was lost"
            );
            assert!(
                reopened.frame_store().committed().0 > Index::new(last),
                "{at}: the commit id went back to {:?}",
                reopened.frame_store().committed()
            );
            drop((dead, raft, store, reopened));
        }
    }
}

/// A dead process's store: poisoned and let go when dropped, so a stopped
/// flush can neither touch the new process's files nor hang the runtime.
struct Dead(FrameStore);

impl Drop for Dead {
    fn drop(&mut self) {
        self.0.poison("died".to_owned());
        release(&self.0);
    }
}

fn written_at(index: u64) -> FramePending {
    FramePending {
        target: Index::new(index + 1),
        holds_trim: false,
    }
}

/// **Only the flush that captured a seal finishes it.** F0 synced before
/// the roll and is held until the retired segment has more frames and the
/// new one exists. Its sync did not cover those frames, so it must not
/// name the new segment live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_flush_from_before_the_roll_leaves_the_seal_alone() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("f0", seed);
        let mut raft = sim.open_written(FsyncMode::None);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        let written = history(0..60);
        append_flushed(&mut raft, &written[..2]).await;
        spare_ready(&store).await;
        store.hold_seal(SealStep::Synced);
        let f0 = {
            let store = store.clone();
            tokio::spawn(async move { RaftStore::sync(&store).await })
        };
        until("F0's sync", || store.seal_reached(SealStep::Synced) > 0).await;
        store.hold_fsyncs();
        let appended = 2 + roll_to(&mut raft, &written[2..], Stop::Rolled).await;
        drop(
            append(&mut raft, &written[appended..appended + 2])
                .await
                .expect("append"),
        );
        let appended = appended + 2;
        store.release_seal(SealStep::Synced);
        let _ = tokio::time::timeout(BOUND, f0).await.expect("F0 finished");
        assert!(store.sealing().is_some(), "{at}: F0 finished the seal");
        let durable = store.durable_next_index().get() as usize;
        store.poison("cut".to_owned());
        sim_fs::crash(&sim.0, seed).expect("crash");
        release(&store);
        drop((raft, store));

        recover(&sim, durable, &written[..appended], &at).await;
    }
}

/// **A failed sync of the retired segment never leads to a rename.** Linux
/// reports a writeback error once, so the log is poisoned and the new
/// segment keeps its provisional name.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_seal_sync_poisons_the_log_and_renames_nothing() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("failed-seal", seed);
        let mut raft = sim.open_written(FsyncMode::None);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        let written = history(0..60);
        append_flushed(&mut raft, &written[..2]).await;
        spare_ready(&store).await;
        let turn = store.hold_syncs().await;
        let appended = 2 + roll_to(&mut raft, &written[2..], Stop::Rolled).await;
        store.hold_fsyncs();
        let before = store.fsyncs_started();
        drop(turn);
        until("the seal's flush", || store.fsyncs_started() > before).await;
        sim_fs::fail_flush(&sim.0, 0).expect("fail");
        store.release_fsyncs();
        until("the poison", || store.is_poisoned()).await;
        assert!(sim_fs::flush_failed(&sim.0).expect("failed"), "{at}");
        assert!(
            sim.provisional()
                .iter()
                .any(|path| sim_fs::file_len(&sim.0, path).expect("len") > Some(0)),
            "{at}: the new segment lost its provisional name"
        );
        let durable = store.durable_next_index().get() as usize;
        sim_fs::crash(&sim.0, seed).expect("crash");
        drop((raft, store));

        recover(&sim, durable, &written[..appended], &at).await;
    }
}

/// **A truncation against a stopped seal.** Below the new segment it
/// removes it and the flush finds its seal gone; at or past it, it
/// finishes the seal first, so every entry it keeps is durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_truncation_against_a_stopped_seal_keeps_exactly_what_it_kept() {
    for below in [true, false] {
        for seed in 0..SEEDS {
            let at = format!("below {below} seed {seed}");
            let sim = Sim::new(&format!("truncate-seal-{below}"), seed);
            let mut raft = sim.open_written(FsyncMode::None);
            let store = raft.frame_store().clone();
            let _release = Releasing(store.clone());
            let written = history(0..60);
            append_flushed(&mut raft, &written[..2]).await;
            spare_ready(&store).await;
            let appended = 2 + roll_to(&mut raft, &written[2..], Stop::SealedSynced).await;
            drop(
                append(&mut raft, &written[appended..appended + 1])
                    .await
                    .expect("append"),
            );
            let first = store.active_first();
            let kept = if below {
                first.get() - 1
            } else {
                first.get() + 1
            };
            // The store's own truncation: the Raft log's waits for the
            // flushes the stopped seal holds back.
            store.truncate(Index::new(kept)).await.expect("truncate");
            if below {
                // The truncation gave the seal up; its flush must find it gone.
                assert_eq!(store.sealing(), None, "{at}");
                release(&store);
                RaftStore::sync(&store).await.expect("sync");
                assert!(
                    !store.is_poisoned(),
                    "{at}: the flush tripped over the truncation"
                );
            }
            store.poison("cut".to_owned());
            sim_fs::crash(&sim.0, seed).expect("crash");
            release(&store);
            drop((raft, store));

            let found = recover(&sim, kept as usize, &written[..kept as usize], &at).await;
            assert_eq!(found, kept as usize, "{at}");
        }
    }
}

/// **Once a poison returns, the flush renames nothing.** A cut test
/// poisons the store and then reboots. A flush that checked the poison
/// just before must not rename on the disk the reboot left, where the new
/// segment's header may never have arrived: that file would take a live
/// name and the next open would find interior corruption.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_poison_waits_for_a_rename_it_raced() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("poison-rename", seed);
        let mut raft = sim.open(FsyncMode::OnCommit);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        let written = entries(0..30);
        append_flushed(&mut raft, &written[..20]).await;
        append(&mut raft, &written[20..26])
            .await
            .expect("append")
            .await
            .expect("flush");
        // This append rolls, and the cut tears its first frame, in the new
        // segment. The roll's flush stops once it has checked the poison,
        // after the append returns: from there a check of the log waits.
        store.hold_fsyncs();
        let landed = arm(&sim, seed);
        let torn = append(&mut raft, &written[26..]).await.expect("append");
        assert!(landed.lock().is_some(), "{at}: the cut never went off");
        store.hold_seal(SealStep::PoisonChecked);
        store.release_fsyncs();
        until("the rename's poison check", || {
            store.seal_reached(SealStep::PoisonChecked) > 0
        })
        .await;
        let dying = store.clone();
        let root = sim.0.clone();
        let rebooted = std::thread::spawn(move || {
            dying.poison("cut".to_owned());
            sim_fs::reboot(&root).expect("reboot")
        });
        // Without a fence the poison and the reboot finish at once, and the
        // rename released below lands on the rebooted disk.
        let deadline = std::time::Instant::now() + Duration::from_millis(200);
        while !rebooted.is_finished() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        release(&store);
        assert!(rebooted.join().expect("reboot"), "{at}: no cut");
        drop((raft, store, torn));

        let kept = recover(&sim, 26, &written, &at).await;
        assert!(kept < 30, "{at}: the torn append came back whole");
    }
}

/// **Once a poison returns, a truncation removes nothing.** A truncation
/// that checked the poison just before one must finish before the poison
/// returns, or it would remove segments from the disk a crash test has
/// just rebooted into.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_poison_waits_for_a_truncation_it_raced() {
    for seed in 0..SEEDS {
        let at = format!("seed {seed}");
        let sim = Sim::new("poison-truncate", seed);
        let mut raft = sim.open(FsyncMode::OnCommit);
        let store = raft.frame_store().clone();
        let _release = Releasing(store.clone());
        append_flushed(&mut raft, &entries(0..30)).await;
        store.hold_seal(SealStep::CutChecked);
        let truncation = {
            let store = store.clone();
            tokio::spawn(async move { store.truncate(Index::new(5)).await })
        };
        until("the truncation's poison check", || {
            store.seal_reached(SealStep::CutChecked) > 0
        })
        .await;
        let tree = crate::fs::tree_at(&sim.0).expect("a tree");
        let dying = store.clone();
        let poisoned = std::thread::spawn(move || {
            dying.poison("cut".to_owned());
            tree.save(std::path::Path::new("shard")).expect("save")
        });
        let deadline = std::time::Instant::now() + Duration::from_millis(200);
        while !poisoned.is_finished() && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        release(&store);
        let at_poison = poisoned.join().expect("poison");
        let _ = tokio::time::timeout(BOUND, truncation)
            .await
            .expect("the truncation finished");
        let after = crate::fs::tree_at(&sim.0)
            .expect("a tree")
            .save(std::path::Path::new("shard"))
            .expect("save");
        assert!(
            at_poison == after,
            "{at}: the directory changed after the poison returned"
        );
        drop((raft, store));
    }
}

/// **A leader's append at the ceiling waits a little, without a lock or a
/// blocking worker, and then lets the segment grow** (#3666). openraft's
/// core awaits the append, so an append that waited for the seal as long as
/// a slow fsync takes would hold back the leader's heartbeats and lose it
/// the leadership. With one blocking thread and every flush held back, an
/// append past the ceiling waits about [`APPEND_WAIT`], syncs nothing
/// itself, and writes on into the active segment with no second roll. The
/// seal then finishes as usual, and the log reads back whole.
#[test]
fn an_append_at_the_ceiling_waits_briefly_then_grows_the_segment() {
    let (waited, _) = at_the_ceiling("ceiling", true, APPEND_WAIT, None);
    assert!(
        waited >= APPEND_WAIT / 2,
        "the append did not wait at the ceiling ({waited:?})"
    );
}

/// **A follower's append at the ceiling does not wait on the seal at all.**
/// Its core awaits the append too, and a follower's core that waits on the
/// disk stops answering the leader and its votes. The append writes on past
/// the ceiling at once, as the leader's does after its wait.
#[test]
fn a_follower_append_at_the_ceiling_writes_on_at_once() {
    // A long budget, so a follower that waited would plainly show it.
    let (waited, _) = at_the_ceiling("ceiling-follower", false, Duration::from_secs(2), None);
    assert!(
        waited < Duration::from_millis(500),
        "a follower's append waited {waited:?} on a pending seal"
    );
}

/// **A leader's appends share one wait per pending seal.** Once they have
/// waited the budget, later appends at the ceiling write on at once until
/// that seal lands, so a seal that takes seconds does not hold every
/// append for the budget and cut the leader to a few appends a second.
#[test]
fn a_leader_waits_at_the_ceiling_once_per_seal() {
    let budget = Duration::from_secs(1);
    let (first, second) = at_the_ceiling("ceiling-budget", true, budget, None);
    assert!(
        first >= budget / 2,
        "the first append did not wait at the ceiling ({first:?})"
    );
    assert!(
        second < budget / 2,
        "a second append waited {second:?} on a seal whose budget was spent"
    );
}

/// **A leader does not wait at the ceiling for a seal its disk cannot
/// finish in the budget** (#3870). On a disk that syncs a few hundred MB/s,
/// a seal's flush takes seconds, so the budget always ran out and each wait
/// only stalled every in-flight ack. With a measured rate that puts the
/// seal far past the budget the append writes on at once; with one that
/// puts it inside the budget, the append still waits for it.
#[test]
fn a_leader_waits_at_the_ceiling_only_for_a_seal_that_can_land() {
    let budget = Duration::from_secs(1);
    let (slow, _) = at_the_ceiling("ceiling-slow-disk", true, budget, Some(1.0));
    assert!(
        slow < budget / 2,
        "the append waited {slow:?} for a seal its disk needs hours for"
    );
    let (fast, _) = at_the_ceiling("ceiling-fast-disk", true, budget, Some(1e12));
    assert!(
        fast >= budget / 2,
        "the append did not wait for a seal its disk finishes at once ({fast:?})"
    );
}

/// **Once a leader's appends write past a pending seal's ceiling, its
/// proposer holds new writes until the seal lands** (#3870). Writes that
/// went on only made the seal's flush longer, and on a slow disk the
/// kernel's throttling then stalled the Raft core instead. The hold is off
/// the core, ends when the seal settles, and is bounded per seal.
#[test]
fn a_leader_holds_new_writes_for_a_seal_past_its_ceiling() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    runtime.block_on(async {
        let sim = Sim::new("seal-hold", 0);
        let mut raft = sim.open_written(FsyncMode::None);
        let store = raft.frame_store().clone();
        // The seal is far past the ceiling's budget, so appends write on.
        store.set_admission_for_tests(1.0, u64::MAX);
        store.set_seal_hold_for_tests(BOUND);
        let _release = Releasing(store.clone());
        let written = history(0..80);
        append_flushed(&mut raft, &written[..2]).await;
        spare_ready(&store).await;
        let turn = store.hold_syncs().await;
        let appended = 2 + roll_to(&mut raft, &written[2..], Stop::Rolled).await;
        store.release_fsyncs();
        assert!(!store.paced(), "writes held before any passed the ceiling");
        drop(
            append(&mut raft, &written[appended..appended + 5])
                .await
                .expect("append"),
        );
        assert!(
            store.ceiling_stops() > 0,
            "the append never reached the ceiling"
        );
        assert!(store.paced(), "a seal past its ceiling held no write");
        let admitting = tokio::spawn({
            let store = store.clone();
            async move { store.admit(1).await }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !admitting.is_finished(),
            "a write went on past an overdue seal"
        );
        let released = std::time::Instant::now();
        drop(turn);
        tokio::time::timeout(BOUND, admitting)
            .await
            .expect("the write was held after the seal landed")
            .expect("admit");
        assert!(store.sealing().is_none(), "admitted before the seal landed");
        eprintln!(
            "admitted {:?} after the seal was released",
            released.elapsed()
        );
        assert!(!store.paced(), "writes still held after the seal landed");
        release(&store);
    });
    runtime.shutdown_background();
}

/// Roll with the seal's sync held, append past the ceiling twice on a log
/// that leads (or not) and waits at most `budget` per seal, and return how
/// long each append took. `rate` fixes the sync rate the log measured, in
/// bytes a second. Checks they synced nothing and rolled no second time,
/// that only the first stopped at the ceiling, and that the log reads back
/// whole once the seal lands.
fn at_the_ceiling(
    name: &str,
    leading: bool,
    budget: Duration,
    rate: Option<f64>,
) -> (Duration, Duration) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .expect("runtime");
    let waited = runtime.block_on(async {
        let sim = Sim::new(name, 0);
        let mut raft = sim.open_written(FsyncMode::None);
        let store = raft.frame_store().clone();
        store.set_leading(leading);
        store.set_ceiling_wait_for_tests(budget);
        if let Some(rate) = rate {
            // A backlog never reached, so nothing is paced.
            store.set_admission_for_tests(rate, u64::MAX);
        }
        let _release = Releasing(store.clone());
        let written = history(0..80);
        append_flushed(&mut raft, &written[..2]).await;
        spare_ready(&store).await;
        let turn = store.hold_syncs().await;
        let appended = 2 + roll_to(&mut raft, &written[2..], Stop::Rolled).await;
        store.release_fsyncs();
        let (syncs, fsyncs, seals) = (store.syncs(), store.fsyncs_started(), store.seals());
        let sealing = store.sealing();
        assert!(sealing.is_some(), "no seal pending");
        let mut waited = Vec::new();
        let mut stops = Vec::new();
        for at in [appended, appended + 5] {
            let stopped = store.ceiling_stops();
            let asked = std::time::Instant::now();
            drop(
                tokio::time::timeout(BOUND, append(&mut raft, &written[at..at + 5]))
                    .await
                    .expect("an append past the ceiling returned while the seal was held")
                    .expect("append"),
            );
            waited.push(asked.elapsed());
            stops.push(store.ceiling_stops() - stopped);
        }
        assert_eq!(
            stops,
            [1, 0],
            "appends after one passed the ceiling still stopped there"
        );
        assert_eq!((store.syncs(), store.fsyncs_started()), (syncs, fsyncs));
        assert_eq!((store.seals(), store.sealing()), (seals, sealing));
        assert_eq!(store.tail_index_now(), Index::new(appended as u64 + 10));
        drop(turn);
        until("the seal", || store.sealing().is_none()).await;
        let more = appended + 10;
        append_flushed(&mut raft, &written[more..more + 10]).await;
        assert_eq!(all(&raft).await.expect("read"), written[..more + 10]);
        release(&store);
        (waited[0], waited[1])
    });
    runtime.shutdown_background();
    waited
}

/// Fill the active segment past the ceiling while its predecessor's seal is
/// held unsynced: roll, then append three batches of ten, which wait at
/// the ceiling for the seal's budget and write on. Returns how many entries are
/// written, the held sync turn, and the appends' flush callbacks.
async fn past_the_ceiling<'a>(
    raft: &mut Raft,
    store: &'a FrameStore,
    written: &[TestEntry],
) -> (
    usize,
    tokio::sync::MutexGuard<'a, ()>,
    Vec<std::pin::Pin<Box<dyn std::future::Future<Output = std::io::Result<()>> + Send>>>,
) {
    append_flushed(raft, &written[..2]).await;
    spare_ready(store).await;
    let turn = store.hold_syncs().await;
    let mut appended = 2 + roll_to(raft, &written[2..], Stop::Rolled).await;
    store.release_fsyncs();
    let seals = store.seals();
    let mut waiting = Vec::new();
    for _ in 0..3 {
        waiting.push(
            append(raft, &written[appended..appended + 10])
                .await
                .expect("append"),
        );
        appended += 10;
    }
    assert_eq!(
        store.seals(),
        seals,
        "a second roll while the seal was held"
    );
    assert!(store.sealing().is_some(), "the seal finished");
    (appended, turn, waiting)
}

/// **A power cut with the active segment past the ceiling and its
/// predecessor unsynced keeps what was promised** (#3666). The cut tears an
/// append into the provisional segment. The open settles it, cuts the torn
/// tail and keeps a prefix no shorter than the durable bound, which under
/// `OnCommit` is everything acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cut_past_the_ceiling_with_the_seal_unsynced_keeps_the_durable_prefix() {
    for mode in &MODES[..2] {
        for seed in 0..SEEDS {
            let at = format!("{mode:?} seed {seed}");
            let sim = Sim::new(&format!("past-{}", mode == &MODES[0]), seed);
            let mut raft = sim.open_in(*mode);
            let store = raft.frame_store().clone();
            let _release = Releasing(store.clone());
            let written = history(0..120);
            let (appended, turn, waiting) = past_the_ceiling(&mut raft, &store, &written).await;
            let durable = store.durable_next_index().get() as usize;
            let landed = arm(&sim, seed);
            let torn = append(&mut raft, &written[appended..appended + 10])
                .await
                .expect("append");
            store.poison("cut".to_owned());
            store.crash_for_tests();
            drop(turn);
            release(&store);
            drop((raft, store, waiting, torn));
            reboot_short(&sim, &landed, &at);

            settled(&sim, &at).await;
            let kept = recover(&sim, durable, &written[..appended + 10], &at).await;
            assert!(
                kept < appended + 10,
                "{at}: the torn append came back whole"
            );
        }
    }
}

/// **A process crash with the active segment past the ceiling loses no
/// written entry** (#3666). Under written commit those entries count once
/// written, so the open must keep the provisional segment however far past
/// the ceiling it grew.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_process_crash_past_the_ceiling_keeps_every_written_entry() {
    let sim = Sim::new("died-past", 0);
    let mut raft = sim.open_written(MODES[1]);
    let store = raft.frame_store().clone();
    let _release = Releasing(store.clone());
    let written = history(0..120);
    let (appended, turn, waiting) = past_the_ceiling(&mut raft, &store, &written).await;
    sim_fs::process_died(&sim.0);
    // The dead process's seal stays held while the new one opens.
    let dead = Dead(store.clone());
    let reopened = sim.open_written(MODES[1]);
    assert_eq!(
        all(&reopened).await.expect("read"),
        written[..appended],
        "a written entry was lost"
    );
    drop(dead);
    drop(turn);
    drop((raft, store, waiting, reopened));
}

/// **A roll syncs nothing on the append path** (#3452). With every file
/// sync taking 3 s, an append that rolls returns at once, and reads go on
/// while the flush seals the old segment. The core awaits both.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_roll_returns_without_waiting_on_a_slow_sync() {
    const SLOW: Duration = Duration::from_secs(3);
    let sim = Sim::new("slow-roll", 0);
    let mut raft = sim.open(FsyncMode::OnCommit);
    let store = raft.frame_store().clone();
    let written = history(0..60);
    append_flushed(&mut raft, &written[..2]).await;
    spare_ready(&store).await;
    sim_fs::slow_flushes(&sim.0, Some(SLOW), None).expect("slow");
    let reading = std::sync::Arc::new(AtomicBool::new(true));
    let reader = {
        let (store, reading) = (store.clone(), reading.clone());
        tokio::spawn(async move {
            let mut longest = Duration::ZERO;
            while reading.load(Ordering::Acquire) {
                let asked = std::time::Instant::now();
                store.read_held(Index::new(0), Index::new(2)).expect("read");
                longest = longest.max(asked.elapsed());
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            longest
        })
    };
    let mut rolling = Duration::ZERO;
    for entry in &written[2..] {
        let asked = std::time::Instant::now();
        drop(
            append(&mut raft, std::slice::from_ref(entry))
                .await
                .expect("append"),
        );
        if store.seals() > 0 {
            rolling = asked.elapsed();
            break;
        }
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    reading.store(false, Ordering::Release);
    let longest = reader.await.expect("reader");
    eprintln!("rolling append {rolling:?}, longest read {longest:?}");
    assert!(store.seals() > 0, "no roll");
    assert!(
        rolling < Duration::from_millis(500),
        "the rolling append took {rolling:?}"
    );
    assert!(
        longest < Duration::from_millis(500),
        "a read waited {longest:?}"
    );
    sim_fs::slow_flushes(&sim.0, None, None).expect("fast");
    store.close().await.expect("close");
}

/// **A restore whose commit flush fails poisons the log**, as every other
/// commit flush does: the file may hold the old point, the new one or
/// neither, and a retry could pass for pages the kernel dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restore_whose_commit_flush_fails_poisons_the_log() {
    let sim = Sim::new("restore-commit", 0);
    let store = open_store_unrolled(&sim.0.join("shard"), FsyncMode::OnCommit);
    super::put(&store, 0, 4).await;
    store.sync().await.expect("sync");
    spare_ready(&store).await;
    sim_fs::fail_flush(&sim.0, 0).expect("fail");
    store
        .restore_to(Index::new(2), None, None)
        .await
        .expect_err("the commit flush failed");
    assert!(sim_fs::flush_failed(&sim.0).expect("failed"));
    assert!(store.is_poisoned(), "a failed commit flush poisons the log");
}
