//! Power loss around the root's head-trim and record-headers markers, on the
//! simulator's filesystem. At every point, a log that reopens with such an
//! entry has the marker.
//!
//! Built only with the `sim` feature.

use std::path::{Path, PathBuf};

use futures_util::FutureExt;
use openraft::storage::{RaftLogReader, RaftLogStorage};

use super::writes::{append, append_flushed};
use super::*;
use crate::raft_copy::tests::{NO_EVIDENCE, SHARD, config, minter};
use crate::raft_copy::{CopyRoot, Gate, LogMarkMode, OpenedCopy, check};
use crate::{run_state, sim_fs, storage_identity};

type Log = RaftLog<Types, Codec, FrameStore>;
type Marked = fn(&Path) -> crate::Result<bool>;

const SEEDS: u64 = 8;
/// Each marked entry's data, and what says the root has its marker.
const KINDS: [(&str, Marked); 2] = [
    ("trim:1", run_state::head_trimmed),
    ("headers:k", run_state::has_record_headers),
];

struct Sim(PathBuf);

impl Sim {
    fn new(name: &str) -> Self {
        let root =
            std::env::temp_dir().join(format!("felix-simfs-marker-{}-{name}", std::process::id()));
        sim_fs::register_root(&root);
        storage_identity::load_or_create(&root, || [1; 16]).expect("storage id");
        Self(root)
    }

    fn shard_dir(&self) -> PathBuf {
        self.0.join("shards").join("0")
    }

    /// A marked copy's log, as a member opens it, holding one plain entry.
    async fn open(&self) -> (CopyRoot, OpenedCopy, Log) {
        let Gate::Passed(passed) = check(&self.0, NO_EVIDENCE).expect("gate") else {
            panic!("a new root did not pass");
        };
        let copies = CopyRoot::open(&self.0, passed, minter());
        let opened = copies
            .open_copy(SHARD, &self.shard_dir(), "t/ns/orders/0", config())
            .await
            .expect("open copy");
        let mut log = Log::on_frames(
            opened.log.clone(),
            Codec,
            crate::raft_log::TailBudget::process(),
        )
        .expect("a Raft log");
        log.mark_with(opened.marks.clone(), LogMarkMode::Exact)
            .expect("marks");
        append_flushed(&mut log, &[normal(1, 0, "a")]).await;
        (copies, opened, log)
    }

    /// Cut the power, then say whether the entry came back and whether the
    /// marker did.
    async fn after_crash(&self, seed: u64, data: &str, marked: Marked) -> (bool, bool) {
        sim_fs::crash(&self.0, seed).expect("crash");
        let marked = marked(&self.0).expect("read");
        let store = FrameStore::open(
            &self.shard_dir(),
            "t/ns/orders/0",
            FrameStoreConfig::from(&config()),
        );
        let store = match store {
            Ok(store) => store,
            // A failed log sync poisoned the copy, which then rotates. That
            // flush comes after the marker's.
            Err(err) => {
                assert!(err.to_string().contains("poisoned"), "{err}");
                assert!(marked, "poisoned before the marker was written");
                return (false, marked);
            }
        };
        let mut log = Log::on_frames(store, Codec, crate::raft_log::TailBudget::process())
            .expect("a Raft log");
        let found = log
            .get_log_reader()
            .await
            .try_get_log_entries(0..2)
            .await
            .expect("read");
        (found.contains(&normal(1, 1, data)), marked)
    }
}

impl Drop for Sim {
    fn drop(&mut self) {
        sim_fs::unregister_root(&self.0);
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Cut {
    BeforeTheMarker,
    BetweenMarkerAndEntry,
    /// The entry written and not flushed.
    BeforeTheFlush,
    AfterTheFlush,
}

/// Cut before the marker, between it and its entry, and after the entry,
/// with the marker written ahead of the append or by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cut_never_leaves_a_marked_entry_without_its_marker() {
    use Cut::*;
    for (data, marked) in KINDS {
        let cuts = [
            BeforeTheMarker,
            BetweenMarkerAndEntry,
            BeforeTheFlush,
            AfterTheFlush,
        ];
        for (cut, ahead) in cuts.into_iter().flat_map(|cut| [(cut, false), (cut, true)]) {
            for seed in 0..SEEDS {
                let sim = Sim::new(&format!("{data}-{cut:?}-{ahead}-{seed}").replace(':', "-"));
                let (_copies, _opened, mut log) = sim.open().await;
                let disk = log.frame_store().clone();
                let mut held = None;
                if ahead && cut != BeforeTheMarker {
                    log.mark_ahead(data.starts_with("trim"), data.starts_with("headers"))
                        .await;
                }
                if matches!(cut, BeforeTheFlush | AfterTheFlush) {
                    if cut == BeforeTheFlush {
                        held = Some(disk.hold_syncs().await);
                    }
                    let mut flushed = append(&mut log, &[normal(1, 1, data)])
                        .await
                        .expect("append");
                    if cut == AfterTheFlush {
                        flushed.await.expect("flush");
                    } else {
                        assert!(flushed.as_mut().now_or_never().is_none());
                    }
                }
                let (entry, has_marker) = sim.after_crash(seed, data, marked).await;
                drop(held);

                let at = format!("{data}, {cut:?}, ahead {ahead}, seed {seed}");
                assert!(!entry || has_marker, "{at}: an entry without its marker");
                match cut {
                    BeforeTheMarker => assert!(!entry && !has_marker, "{at}"),
                    BetweenMarkerAndEntry => {
                        assert_eq!((entry, has_marker), (false, ahead), "{at}")
                    }
                    BeforeTheFlush => assert!(has_marker, "{at}: the marker was not synced"),
                    AfterTheFlush => assert!(entry && has_marker, "{at}"),
                }
            }
        }
    }
}

/// One flush under the root fails, each in turn, while the marker is written
/// ahead and the entry appended; then the power goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_sync_at_any_step_leaves_no_entry_without_its_marker() {
    for (data, marked) in KINDS {
        for skip in 0.. {
            let mut failed = false;
            for seed in 0..SEEDS {
                let sim = Sim::new(&format!("{data}-skip-{skip}-{seed}").replace(':', "-"));
                let (_copies, _opened, mut log) = sim.open().await;
                sim_fs::fail_flush(&sim.0, skip).expect("arm");
                log.mark_ahead(data.starts_with("trim"), data.starts_with("headers"))
                    .await;
                if let Ok(flushed) = append(&mut log, &[normal(1, 1, data)]).await {
                    let _ = flushed.await;
                }
                failed |= sim_fs::flush_failed(&sim.0).expect("tree");
                let (entry, has_marker) = sim.after_crash(seed, data, marked).await;
                assert!(
                    !entry || has_marker,
                    "{data}, flush {skip} failed, seed {seed}: an entry without its marker"
                );
            }
            // Past the last flush the steps make.
            if !failed {
                assert!(skip >= 3, "{data}: only {skip} flushes");
                break;
            }
        }
    }
}
