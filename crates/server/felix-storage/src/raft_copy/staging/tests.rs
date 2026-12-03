use std::cell::Cell;

use tempfile::{TempDir, tempdir};

use super::*;
use crate::log::{FsyncMode, LogRecord, ReadRange, RecordMark};
use crate::raft_copy::start::{ADOPTING, adopt_staged};
use crate::raft_log::RaftLog;
use crate::raft_log::frame_log::FrameLogConfig;
use crate::raft_log::tests::writes::append_flushed;
use crate::raft_log::tests::{Codec, TestEntry, Types, all, blank, normal};
use crate::segment::frame::parse_frame_segment_file_name;
use crate::segment::parse_segment_file_name;

/// Run each test over both stores.
macro_rules! over_both {
    ($($test:ident),* $(,)?) => {
        $(
            mod $test {
                #[tokio::test]
                async fn disk_log() {
                    super::$test::<crate::DiskLog>().await;
                }

                #[tokio::test]
                async fn frame_log() {
                    super::$test::<crate::raft_log::FrameStore>().await;
                }
            }
        )*
    };
}

over_both!(
    a_staged_base_holds_the_sources_records_byte_for_byte,
    a_crash_in_the_adoption_leaves_the_copy_blank_or_rolls_forward,
    an_unfinished_or_other_base_is_discarded,
    a_chunk_out_of_place_is_refused_and_a_restart_empties,
    a_copy_that_holds_entries_keeps_them,
);

/// A store a source and a staging log are kept in.
trait Store: StagingStore {
    /// Whether a blank entry's record keeps the time it was written. A
    /// frame keeps none, so a staged blank is the voter's byte for byte.
    const BLANK_TIME: bool;

    fn test_config() -> Self::Config;
    fn raft(dir: &Path) -> RaftLog<Types, Codec, Self>;
    fn store(raft: &RaftLog<Types, Codec, Self>) -> &Self;
    fn is_segment(name: &str) -> bool;
}

impl Store for DiskLog {
    const BLANK_TIME: bool = true;

    fn test_config() -> LogConfig {
        LogConfig {
            // Small, so a base spans segments and an adoption renames several.
            segment_size_bytes: crate::segment::SEGMENT_HEADER_LEN + 200,
            fsync_mode: FsyncMode::OnCommit,
            preallocate_segments: false,
            raft_log: true,
            ..LogConfig::default()
        }
    }

    fn raft(dir: &Path) -> RaftLog<Types, Codec, Self> {
        let log = DiskLog::open(dir, "t/ns/raft/0", Self::test_config()).expect("open");
        RaftLog::new(log, Codec).expect("a Raft log")
    }

    fn store(raft: &RaftLog<Types, Codec, Self>) -> &Self {
        raft.disk_log()
    }

    fn is_segment(name: &str) -> bool {
        parse_segment_file_name(name).is_some()
    }
}

impl Store for FrameStore {
    const BLANK_TIME: bool = false;

    fn test_config() -> FrameStoreConfig {
        FrameStoreConfig {
            frames: FrameLogConfig {
                segment_bytes: 200,
                index_spacing_bytes: 48,
                preallocate: false,
                repair_checksum_tail: false,
            },
            fsync_mode: FsyncMode::OnCommit,
        }
    }

    fn raft(dir: &Path) -> RaftLog<Types, Codec, Self> {
        let store = FrameStore::open(dir, "t/ns/raft/0", Self::test_config()).expect("open");
        RaftLog::on_frames(store, Codec, crate::raft_log::TailBudget::process())
            .expect("a Raft log")
    }

    fn store(raft: &RaftLog<Types, Codec, Self>) -> &Self {
        raft.frame_store()
    }

    fn is_segment(name: &str) -> bool {
        parse_frame_segment_file_name(name).is_some()
    }
}

const BASE: EpochLogId = EpochLogId {
    index: 5,
    epoch: 0,
    term: 3,
};

/// A source log of a blank and records 1..=5 across two terms, and its
/// entries.
async fn source<S: Store>() -> (TempDir, Vec<TestEntry>) {
    let dir = tempdir().expect("dir");
    let read = source_in::<S>(dir.path()).await;
    (dir, read)
}

/// [`source`] in `dir`.
async fn source_in<S: Store>(dir: &Path) -> Vec<TestEntry> {
    let mut raft = S::raft(dir);
    let entries = vec![
        blank(2, 0),
        normal(2, 1, "one"),
        normal(2, 2, "headers:two"),
        blank(3, 3),
        normal(3, 4, "four"),
        normal(3, 5, "five"),
    ];
    append_flushed(&mut raft, &entries).await;
    let read = all(&raft).await.expect("entries");
    S::store(&raft).close_staging().await.expect("close");
    read
}

/// Stage `entries[1..]` in `copy` in two chunks and finish.
async fn stage<S: Store>(copy: &Path, entries: &[TestEntry]) {
    let mut staging = Staging::<S>::begin(copy, 1, &S::test_config())
        .await
        .expect("begin");
    // Another time than the source's: only blanks take it.
    staging
        .append::<Types, Codec>(&Codec, &entries[1..3], 5)
        .await
        .expect("first chunk");
    staging
        .append::<Types, Codec>(&Codec, &entries[3..], 5)
        .await
        .expect("second chunk");
    staging.finish(BASE).await.expect("finish");
}

async fn records<S: Store>(dir: &Path, start: u64) -> Vec<LogRecord> {
    let log = S::open_staging(dir, "t/ns/raft/0".to_owned(), &S::test_config()).expect("open");
    let records = log
        .read_range_with_trims(ReadRange {
            start,
            max_bytes: usize::MAX,
        })
        .await
        .expect("read");
    log.close_staging().await.expect("close");
    records
}

fn segments<S: Store>(dir: &Path) -> usize {
    crate::fs::read_dir(dir)
        .expect("dir")
        .filter(|entry| {
            let name = entry.as_ref().expect("entry").file_name();
            S::is_segment(name.to_str().expect("name"))
        })
        .count()
}

fn no_crash() -> io::Result<()> {
    Ok(())
}

/// A command's record comes out of the staging log byte for byte as the
/// voter holds it, with the generation that wrote it there. On a frame log
/// a blank's does too.
async fn a_staged_base_holds_the_sources_records_byte_for_byte<S: Store>() {
    let (source_dir, entries) = source::<S>().await;
    let copy = tempdir().expect("copy");
    stage::<S>(copy.path(), &entries).await;
    assert!(adopt_staged(copy.path(), (5, 3), &no_crash).expect("adopt"));
    assert!(!copy.path().join(STAGING_DIR).exists());
    assert!(!copy.path().join(ADOPTING).exists());

    let want = records::<S>(source_dir.path(), 1).await;
    let got = records::<S>(copy.path(), 1).await;
    assert_eq!(got.len(), want.len());
    for (got, want) in got.iter().zip(&want) {
        assert_eq!(got.offset, want.offset);
        assert_eq!(got.generation, want.generation, "at {}", got.offset);
        assert_eq!(got.mark, want.mark, "at {}", got.offset);
        if S::BLANK_TIME && got.mark == RecordMark::GenerationStart {
            assert_eq!(got.timestamp_micros, 5);
            continue;
        }
        assert_eq!(got.timestamp_micros, want.timestamp_micros);
        assert_eq!(got.payload, want.payload);
        assert_eq!(got.headers, want.headers);
        assert_eq!(got.checksum, want.checksum, "at {}", got.offset);
    }
}

/// A crash before the marker leaves the copy blank and the staged base
/// where it was; one after it is rolled forward to the whole base.
async fn a_crash_in_the_adoption_leaves_the_copy_blank_or_rolls_forward<S: Store>() {
    let (source_dir, entries) = source::<S>().await;
    let want = records::<S>(source_dir.path(), 1).await;
    for crash_at in 1..=4 {
        let copy = tempdir().expect("copy");
        stage::<S>(copy.path(), &entries).await;
        let steps = Cell::new(0);
        let crash = || {
            steps.set(steps.get() + 1);
            if steps.get() == crash_at {
                return Err(io::Error::other("crash"));
            }
            Ok(())
        };
        adopt_staged(copy.path(), (5, 3), &crash).expect_err("crashed");
        let marked = copy.path().join(ADOPTING).exists();
        if crash_at == 1 {
            assert!(!marked);
            assert_eq!(segments::<S>(copy.path()), 0, "a blank copy");
        } else {
            assert!(marked, "crash at step {crash_at}");
        }
        assert!(adopt_staged(copy.path(), (5, 3), &no_crash).expect("adopt"));
        let got = records::<S>(copy.path(), 1).await;
        assert_eq!(
            got.iter().map(|record| record.offset).collect::<Vec<_>>(),
            want.iter().map(|record| record.offset).collect::<Vec<_>>(),
            "crash at step {crash_at}"
        );
    }
}

/// An unfinished staging log, or one of another base, is never adopted.
async fn an_unfinished_or_other_base_is_discarded<S: Store>() {
    let (_source, entries) = source::<S>().await;
    let copy = tempdir().expect("copy");
    let mut staging = Staging::<S>::begin(copy.path(), 1, &S::test_config())
        .await
        .expect("begin");
    staging
        .append::<Types, Codec>(&Codec, &entries[1..3], 5)
        .await
        .expect("chunk");
    drop(staging);
    assert!(!adopt_staged(copy.path(), (5, 3), &no_crash).expect("adopt"));
    assert!(!copy.path().join(STAGING_DIR).exists());
    assert_eq!(segments::<S>(copy.path()), 0);

    stage::<S>(copy.path(), &entries).await;
    assert!(!adopt_staged(copy.path(), (5, 4), &no_crash).expect("adopt"));
    assert_eq!(segments::<S>(copy.path()), 0);
}

/// A chunk that does not start where the log ends is refused, and a
/// restart at a raised floor empties the log.
async fn a_chunk_out_of_place_is_refused_and_a_restart_empties<S: Store>() {
    let (_source, entries) = source::<S>().await;
    let copy = tempdir().expect("copy");
    let mut staging = Staging::<S>::begin(copy.path(), 1, &S::test_config())
        .await
        .expect("begin");
    let skipped = staging
        .append::<Types, Codec>(&Codec, &entries[2..3], 5)
        .await;
    assert!(skipped.is_err());
    staging
        .append::<Types, Codec>(&Codec, &entries[1..3], 5)
        .await
        .expect("chunk");
    staging.restart(4).await.expect("restart");
    assert_eq!(staging.next(), 4);
    staging
        .append::<Types, Codec>(&Codec, &entries[4..], 5)
        .await
        .expect("after the restart");
    staging.finish(BASE).await.expect("finish");
    assert!(adopt_staged(copy.path(), (5, 3), &no_crash).expect("adopt"));
    let got = records::<S>(copy.path(), 4).await;
    assert_eq!(
        got.iter().map(|record| record.offset).collect::<Vec<_>>(),
        vec![4, 5]
    );
}

/// A copy that took entries another way since the pull began may hold
/// acknowledged records: the staged base is dropped, never moved over them.
async fn a_copy_that_holds_entries_keeps_them<S: Store>() {
    let (_source, entries) = source::<S>().await;
    let copy = tempdir().expect("copy");
    let mut raft = S::raft(copy.path());
    append_flushed(&mut raft, &entries[..3]).await;
    S::store(&raft).close_staging().await.expect("close");
    stage::<S>(copy.path(), &entries).await;
    assert!(!adopt_staged(copy.path(), (5, 3), &no_crash).expect("adopt"));
    assert!(!copy.path().join(STAGING_DIR).exists());
    let raft = S::raft(copy.path());
    assert_eq!(all(&raft).await.expect("read"), entries[..3]);
    S::store(&raft).close_staging().await.expect("close");
}

#[cfg(feature = "sim")]
mod power_cuts {
    use super::*;

    over_both!(a_power_cut_in_the_adoption_leaves_the_copy_blank_or_whole);
    use crate::sim_fs;

    /// A power cut after each step of an adoption, and one after it
    /// returns, on the simulator's filesystem. Adopting again, as the next
    /// open does, leaves the copy holding the whole base and no staging
    /// log or marker.
    async fn a_power_cut_in_the_adoption_leaves_the_copy_blank_or_whole<S: Store>() {
        for seed in 0..32 {
            for cut_at in 1.. {
                let at = format!("seed {seed}, cut after step {cut_at}");
                let root = std::env::temp_dir().join(format!(
                    "felix-simfs-adopt-{}-{}-{seed}-{cut_at}",
                    std::process::id(),
                    S::BLANK_TIME
                ));
                sim_fs::register_root(&root);
                let source = root.join("source");
                let copy = root.join("copy");
                crate::io::create_dir_all_durable(&source).expect("source");
                crate::io::create_dir_all_durable(&copy).expect("copy");
                let entries = source_in::<S>(&source).await;
                let want = records::<S>(&source, 1).await;
                stage::<S>(&copy, &entries).await;

                let taken = Cell::new(0);
                let step = || {
                    taken.set(taken.get() + 1);
                    if taken.get() == cut_at {
                        sim_fs::crash(&root, seed)?;
                        return Err(io::Error::other("power cut"));
                    }
                    Ok(())
                };
                let returned = adopt_staged(&copy, (5, 3), &step).is_ok();
                if returned {
                    sim_fs::crash(&root, seed).expect("cut");
                }
                adopt_staged(&copy, (5, 3), &no_crash).expect("adopt again");
                assert!(!crate::fs::try_exists(copy.join(STAGING_DIR)).expect("staging"));
                assert!(!crate::fs::try_exists(copy.join(ADOPTING)).expect("marker"));
                let got = records::<S>(&copy, 1).await;
                assert_eq!(
                    got.iter().map(|record| record.offset).collect::<Vec<_>>(),
                    want.iter().map(|record| record.offset).collect::<Vec<_>>(),
                    "{at}"
                );
                sim_fs::unregister_root(&root);
                if returned {
                    break;
                }
            }
        }
    }
}
