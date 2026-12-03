use std::cell::Cell;
use std::path::Path;

use openraft::storage::{RaftLogReader, RaftLogStorage};
use openraft::type_config::alias::{LogIdOf, VoteOf};
use openraft::vote::{RaftLeaderId, RaftVote};
use tempfile::tempdir;

use super::*;
use crate::log::FsyncMode;
use crate::raft_copy::epoch_file::{self, EpochBase, EpochFile, EpochLogId};
use crate::raft_log::purged::{self, Purged};
use crate::raft_log::tests::writes::append_flushed;
use crate::raft_log::tests::{
    Codec, TestEntry, Types, all, blank, frame_config, log_id, membership, normal,
};
use crate::raft_log::{FrameStore, RaftLog};

type Raft = RaftLog<Types, Codec, FrameStore>;

fn open(dir: &Path) -> Raft {
    let store =
        FrameStore::open(dir, "t/ns/raft/0", frame_config(FsyncMode::OnCommit)).expect("open");
    RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process()).expect("a Raft log")
}

async fn close(raft: Raft) {
    raft.frame_store().close().await.expect("close");
}

fn vote(term: u64, node: u64, committed: bool) -> VoteOf<Types> {
    let leader = <Types as openraft::RaftTypeConfig>::LeaderId::new(term, node);
    VoteOf::<Types>::from_leader_id(leader, committed)
}

/// A re-formed copy's log: a base of `0..12` with `0..=4` purged, an epoch
/// from 20 with the purged id at 19, three entries in the epoch, a
/// committed vote and a commit id.
async fn write_source(dir: &Path) {
    crate::io::create_dir_all_durable(dir).expect("dir");
    let mut raft = open(dir);
    let mut base = vec![membership(0, 0), blank(1, 1)];
    base.extend((2..12).map(|index| normal(1, index, &format!("command-{index}"))));
    append_flushed(&mut raft, &base[..9]).await;
    raft.purge(log_id(1, 4)).await.expect("purge");
    // The purged segments go with the next append.
    append_flushed(&mut raft, &base[9..]).await;
    close(raft).await;
    epoch_file::store(
        dir,
        &EpochFile {
            incarnation: 1,
            bases: vec![EpochBase {
                base_last: Some(EpochLogId {
                    index: 11,
                    epoch: 0,
                    term: 1,
                }),
                first_index: 20,
            }],
        },
    )
    .expect("epoch");
    purged::store(
        dir,
        &Purged {
            index: 19,
            generation: 2,
        },
    )
    .expect("purged");

    let mut raft = open(dir);
    append_flushed(
        &mut raft,
        &[
            normal(3, 20, "twenty"),
            normal(3, 21, "twenty-one"),
            blank(4, 22),
        ],
    )
    .await;
    raft.save_vote(&vote(4, 7, true)).await.expect("vote");
    raft.save_committed(Some(log_id(3, 21)))
        .await
        .expect("commit id");
    close(raft).await;
}

/// What a log opens to.
#[derive(Debug, PartialEq)]
struct Opened {
    first: u64,
    purged: Option<LogIdOf<Types>>,
    last: Option<LogIdOf<Types>>,
    vote: Option<VoteOf<Types>>,
    committed: Option<LogIdOf<Types>>,
    entries: Vec<TestEntry>,
}

async fn opened(dir: &Path) -> Opened {
    let mut raft = open(dir);
    let state = raft.log_state().await.expect("state");
    let opened = Opened {
        first: crate::raft_log::RaftStore::base_offset(raft.frame_store()),
        purged: state.last_purged_log_id,
        last: state.last_log_id,
        vote: raft.reader().read_vote().await.expect("vote"),
        committed: raft.read_committed().await.expect("committed"),
        entries: all(&raft).await.expect("entries"),
    };
    close(raft).await;
    opened
}

/// Each frame segment of `source` is in `dest` with the same bytes.
fn same_segments(source: &Path, dest: &Path) {
    let segments: Vec<_> = crate::fs::read_dir(source)
        .expect("source")
        .map(|entry| entry.expect("entry").file_name())
        .filter(|name| parse_frame_segment_file_name(name.to_str().expect("name")).is_some())
        .collect();
    assert!(segments.len() > 1, "one segment proves little");
    for name in segments {
        assert_eq!(
            crate::fs::read(source.join(&name)).expect("source segment"),
            crate::fs::read(dest.join(&name)).expect("copied segment"),
            "{name:?}"
        );
    }
}

fn no_crash() -> io::Result<()> {
    Ok(())
}

/// The copy opens where the source does: the same first index past the
/// purged segments, the gap to the epoch, the last log id, the vote and
/// the commit id, and every segment byte for byte.
#[tokio::test]
async fn a_copied_frame_log_opens_as_its_source_does() {
    let root = tempdir().expect("root");
    let source = root.path().join("source");
    let dest = root.path().join("dest");
    write_source(&source).await;
    let want = opened(&source).await;
    assert!(want.first > 0, "the purge removed no segment: {want:?}");
    assert_eq!(want.purged, Some(log_id(1, 19)));
    assert_eq!(want.last, Some(log_id(4, 22)));
    assert_eq!(want.vote, Some(vote(4, 7, true)));
    assert_eq!(want.committed, Some(log_id(3, 21)));

    copy_frame_log(&source, &dest, &no_crash).expect("copy");
    same_segments(&source, &dest);
    assert_eq!(opened(&dest).await, want);

    let mut raft = open(&dest);
    append_flushed(&mut raft, &[normal(4, 23, "after the copy")]).await;
    close(raft).await;
}

/// A copy never replaces a directory, and a building directory an
/// interrupted copy left is cleared by the next.
#[tokio::test]
async fn a_copy_refuses_an_existing_destination_and_clears_a_stale_build() {
    let root = tempdir().expect("root");
    let source = root.path().join("source");
    let dest = root.path().join("dest");
    write_source(&source).await;

    std::fs::create_dir(&dest).expect("dest");
    let refused = copy_frame_log(&source, &dest, &no_crash).expect_err("dest exists");
    assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists);
    std::fs::remove_dir(&dest).expect("remove");

    let stale = building_dir(&dest).expect("building");
    std::fs::create_dir(&stale).expect("stale");
    std::fs::write(stale.join("999.frames"), b"left by a crash").expect("stale file");
    copy_frame_log(&source, &dest, &no_crash).expect("copy");
    assert!(!stale.exists());
    assert!(!dest.join("999.frames").exists());
    assert_eq!(opened(&dest).await, opened(&source).await);
}

#[cfg(feature = "sim")]
mod power_cuts {
    use super::*;
    use crate::sim_fs;

    const SEEDS: u64 = 8;

    struct Sim(std::path::PathBuf);

    impl Sim {
        fn new(seed: u64, at: usize) -> Self {
            let root = std::env::temp_dir().join(format!(
                "felix-simfs-frame-copy-{}-{seed}-{at}",
                std::process::id()
            ));
            sim_fs::register_root(&root);
            crate::io::create_dir_all_durable(&root).expect("root");
            Self(root)
        }
    }

    impl Drop for Sim {
        fn drop(&mut self) {
            sim_fs::unregister_root(&self.0);
        }
    }

    /// A power cut after each step of a copy, and one after it returns. The
    /// destination is then absent, and a second copy makes it whole, or it
    /// is the whole copy. Once the copy has returned it is always there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_power_cut_leaves_the_copy_whole_or_absent() {
        let steps = {
            let sim = Sim::new(0, 0);
            write_source(&sim.0.join("source")).await;
            log_files(&sim.0.join("source")).expect("files").len() + 2
        };
        for seed in 0..SEEDS {
            for cut_at in 1..=steps + 1 {
                let at = format!("seed {seed}, cut after step {cut_at} of {steps}");
                let sim = Sim::new(seed, cut_at);
                let source = sim.0.join("source");
                let dest = sim.0.join("dest");
                write_source(&source).await;
                let want = opened(&source).await;

                let taken = Cell::new(0);
                let step = || {
                    taken.set(taken.get() + 1);
                    if taken.get() == cut_at {
                        sim_fs::crash(&sim.0, seed)?;
                        return Err(io::Error::other("power cut"));
                    }
                    Ok(())
                };
                let copied = copy_frame_log(&source, &dest, &step);
                if cut_at > steps {
                    copied.expect("the copy ran every step");
                    sim_fs::crash(&sim.0, seed).expect("cut");
                    assert!(
                        crate::fs::try_exists(&dest).expect("dest"),
                        "{at}: a copy that returned is gone"
                    );
                } else {
                    copied.expect_err("cut");
                }
                if !crate::fs::try_exists(&dest).expect("dest") {
                    copy_frame_log(&source, &dest, &no_crash).expect("copy again");
                }
                same_segments(&source, &dest);
                assert_eq!(opened(&dest).await, want, "{at}");
            }
        }
    }
}
