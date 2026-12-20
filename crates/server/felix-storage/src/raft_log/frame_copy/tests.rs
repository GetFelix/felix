use crate::log::Index;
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

/// Close `raft` once its purges have removed their segments, so the log on
/// disk is the same every run.
async fn close(raft: Raft) {
    raft.drain_flushes().await.expect("drain");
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
                first_offset: None,
                lost_end: None,
            }],
        },
    )
    .expect("epoch");
    purged::store(
        dir,
        &Purged {
            switched: false,
            index: Index::new(19),
            generation: 2,
            end: None,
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
        first: raft.frame_store().base_offset(),
        purged: state.last_purged_log_id,
        last: state.last_log_id,
        vote: raft.reader().read_vote().await.expect("vote"),
        committed: raft.read_committed().await.expect("committed"),
        entries: all(&raft).await.expect("entries"),
    };
    close(raft).await;
    opened
}

/// Each file of a log in `dir` that a copy carries, with its bytes.
fn log_bytes(dir: &Path) -> Vec<(String, Vec<u8>)> {
    log_files(dir)
        .expect("files")
        .into_iter()
        .map(|name| {
            let bytes = crate::fs::read(dir.join(&name)).expect("read");
            (name, bytes)
        })
        .collect()
}

/// `dest` holds exactly the files of `source` a copy carries, byte for
/// byte, and no other.
fn same_segments(source: &Path, dest: &Path) {
    let want = log_bytes(source);
    let segments = want
        .iter()
        .filter(|(name, _)| parse_frame_segment_file_name(name).is_some())
        .count();
    assert!(segments > 1, "one segment proves little");
    let got = log_bytes(dest);
    let names = |files: &[(String, Vec<u8>)]| -> Vec<String> {
        files.iter().map(|(name, _)| name.clone()).collect()
    };
    assert_eq!(names(&got), names(&want), "the copy's files");
    for ((name, got), (_, want)) in got.iter().zip(&want) {
        assert!(got == want, "{name} differs from the source");
    }
}

fn no_crash() -> io::Result<()> {
    Ok(())
}

/// Copy `source` under its lock.
fn copy(source: &Path, dest: &Path, step: &dyn Fn() -> io::Result<()>) -> io::Result<()> {
    copy_frame_log(&ClosedFrameLog::closed_in(source), dest, None, step)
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

    copy(&source, &dest, &no_crash).expect("copy");
    same_segments(&source, &dest);
    assert_eq!(opened(&dest).await, want);

    let mut raft = open(&dest);
    append_flushed(&mut raft, &[normal(4, 23, "after the copy")]).await;
    close(raft).await;
}

/// A copy reads a closed source, never replaces a directory, and clears a
/// building directory an interrupted copy left.
#[tokio::test]
async fn a_copy_refuses_an_existing_destination_and_clears_a_stale_build() {
    let root = tempdir().expect("root");
    let source = root.path().join("source");
    let dest = root.path().join("dest");
    write_source(&source).await;

    let raft = open(&source);
    let closed = ClosedFrameLog::close(raft.frame_store().clone())
        .await
        .expect("close");
    // A close stops every clone, so the log cannot move under the copy.
    assert!(crate::raft_log::RaftStore::is_closed(raft.frame_store()));
    drop(raft);
    std::fs::create_dir(&dest).expect("dest");
    let refused = copy_frame_log(&closed, &dest, None, &no_crash).expect_err("dest exists");
    assert_eq!(refused.kind(), io::ErrorKind::AlreadyExists);
    std::fs::remove_dir(&dest).expect("remove");

    let stale = building_dir(&dest).expect("building");
    std::fs::create_dir(&stale).expect("stale");
    std::fs::write(stale.join("999.frames"), b"left by a crash").expect("stale file");
    copy(&source, &dest, &no_crash).expect("copy");
    assert!(!stale.exists());
    assert!(!dest.join("999.frames").exists());
    assert_eq!(opened(&dest).await, opened(&source).await);
}

/// A learner's adopted base, copied before its gap snapshot installs, opens
/// as the source does: shown to openraft as no entry, with the base still
/// on disk.
#[tokio::test]
async fn an_adopted_base_is_copied_with_its_mark() {
    use crate::raft_copy::Staging;
    use crate::raft_copy::adopt_staged;
    use crate::raft_log::tests::Types;

    let root = tempdir().expect("root");
    let source = root.path().join("source");
    let dest = root.path().join("dest");
    crate::io::create_dir_all_durable(&source).expect("dir");
    let base: Vec<_> = (1..=5).map(|index| normal(2, index, "base")).collect();
    let at = crate::raft_log::CarriedEnd {
        end: 1,
        switched: false,
    };
    let mut staging =
        Staging::<FrameStore>::begin(&source, 1, at, &frame_config(FsyncMode::OnCommit))
            .await
            .expect("begin");
    staging
        .append::<Types, Codec>(&Codec, &base, at, 5)
        .await
        .expect("stage");
    staging
        .finish(EpochLogId {
            index: 5,
            epoch: 0,
            term: 2,
        })
        .await
        .expect("finish");
    assert!(adopt_staged(&source, (5, 2), &no_crash).expect("adopt"));
    let want = opened(&source).await;
    assert_eq!(want.last, None, "an adopted base is shown as no entry");
    assert!(want.entries.is_empty());

    copy(&source, &dest, &no_crash).expect("copy");
    assert_eq!(opened(&dest).await, want);
    assert!(dest.join(crate::raft_log::adopted::FILE_NAME).exists());
}

#[cfg(feature = "sim")]
mod power_cuts {
    use std::cell::Cell;

    use super::*;
    use crate::sim_fs;

    const SEEDS: u64 = 8;

    struct Sim(std::path::PathBuf);

    impl Sim {
        fn new(seed: u64, at: usize, stale: bool) -> Self {
            let root = std::env::temp_dir().join(format!(
                "felix-simfs-frame-copy-{}-{seed}-{at}-{stale}",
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
        for (seed, stale) in (0..SEEDS).flat_map(|seed| [(seed, false), (seed, true)]) {
            for cut_at in 1.. {
                let sim = Sim::new(seed, cut_at, stale);
                let source = sim.0.join("source");
                let dest = sim.0.join("dest");
                write_source(&source).await;
                let want = opened(&source).await;
                let source_files = log_bytes(&source);
                // A stale build adds a cut once it is cleared.
                let steps = source_files.len() + 2 + usize::from(stale);
                if cut_at > steps + 1 {
                    break;
                }
                let at =
                    format!("seed {seed}, stale build {stale}, cut after step {cut_at} of {steps}");
                if stale {
                    let building = building_dir(&dest).expect("building");
                    crate::io::create_dir_all_durable(&building).expect("stale");
                    crate::fs::write(building.join("999.frames"), b"left by a crash")
                        .expect("stale file");
                }

                let taken = Cell::new(0);
                let step = || {
                    taken.set(taken.get() + 1);
                    if taken.get() == cut_at {
                        sim_fs::crash(&sim.0, seed)?;
                        return Err(io::Error::other("power cut"));
                    }
                    Ok(())
                };
                let copied = copy(&source, &dest, &step);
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
                    copy(&source, &dest, &no_crash).expect("copy again");
                }
                same_segments(&source, &dest);
                assert!(
                    !crate::fs::try_exists(dest.join("999.frames")).expect("stale"),
                    "{at}"
                );
                assert_eq!(opened(&dest).await, want, "{at}");
                assert!(
                    log_bytes(&source) == source_files,
                    "{at}: the source changed after it was closed"
                );
            }
        }
    }
}
