//! A copy the check passes is one a member can open, and the check and the
//! restore never disagree.

use super::*;
use crate::StorageId;
use crate::disk_log::VoteFile;
use crate::disk_log::carried_floor::{self, CarriedFloor};
use crate::disk_log::durable_mark;
use crate::raft_log::state_file;
use crate::raft_log::tests::open_frames;

const LABEL: &str = "t/ns/raft/0";

fn stored(index: u64) -> StoredSnapshot {
    StoredSnapshot {
        last: Some(SnapshotId {
            term: 1,
            index: Index::new(index),
        }),
        meta: bytes::Bytes::new(),
        data: bytes::Bytes::new(),
    }
}

/// A closed copy with every file a member keeps: entries 0..=29 of term 1
/// over many segments, a snapshot through 11 and the log purged behind it.
async fn full_copy() -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries: Vec<_> = (0..30).map(|index| normal(1, index, "record")).collect();
    append_flushed(&mut raft, &entries).await;
    snapshot::store_in(dir.path(), None, &stored(11)).expect("snapshot");
    raft.purge(log_id(1, 11)).await.expect("purge");
    raft.drain_flushes().await.expect("drain");
    raft.save_committed(Some(log_id(1, 25)))
        .await
        .expect("save");
    raft.frame_store().close().await.expect("close");
    copy_file::store(
        dir.path(),
        &CopyFile {
            copy: 7,
            minted: StorageId::from_bytes([1; 16]),
        },
    )
    .expect("copy file");
    dir
}

fn segments(dir: &Path) -> Vec<PathBuf> {
    files(dir)
        .into_keys()
        .filter(|path| {
            let name = path.file_name().expect("name").to_string_lossy();
            name.ends_with(".frames") && !name.starts_with("pending-")
        })
        .collect()
}

fn clone_of(files: &BTreeMap<PathBuf, Vec<u8>>) -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    for (path, bytes) in files {
        std::fs::write(dir.path().join(path.file_name().expect("name")), bytes).expect("write");
    }
    dir
}

async fn cut(dir: &Path, point: Offset) -> crate::Result<()> {
    restore_copy(dir, dir, LABEL, point, Some(1), broker_config(), None).await
}

/// **A log that starts after a gap is refused.** A snapshot that was being
/// built when the copy began finishes and purges, so a copy can hold the
/// snapshot from before and the log from after.
#[tokio::test]
async fn an_older_snapshot_than_the_purge_is_refused() {
    let dir = full_copy().await;
    cut(clone_of(&files(dir.path())).path(), 28)
        .await
        .expect("the whole copy");

    snapshot::store_in(dir.path(), None, &stored(3)).expect("store");
    let err = cut(dir.path(), 28).await.expect_err("entries 4 to 11");
    assert!(err.to_string().contains("entries 4 to 11"), "{err}");

    // The purged id was read before the purge too.
    crate::raft_log::store_purged(dir.path(), Index::new(3), 1, 4, false).expect("purged");
    let err = cut(dir.path(), 28).await.expect_err("a gap in the log");
    assert!(err.to_string().contains("entries 4 to "), "{err}");
}

/// **A copy missing its oldest segment is refused.** Nothing in the log
/// itself says that it once started lower.
#[tokio::test]
async fn a_missing_oldest_segment_is_refused() {
    let dir = full_copy().await;
    std::fs::remove_file(&segments(dir.path())[0]).expect("remove");
    let err = cut(dir.path(), 28).await.expect_err("a gap");
    assert!(err.to_string().contains("entries 12 to "), "{err}");
}

/// A shard nothing was written to is cut at 0, and nowhere else.
#[tokio::test]
async fn an_empty_copy_is_cut_at_its_start() {
    let empty = || tempfile::tempdir().expect("dir");
    let at = async |point| {
        let dir = empty();
        restore_copy(
            dir.path(),
            dir.path(),
            LABEL,
            point,
            None,
            broker_config(),
            None,
        )
        .await
    };
    at(0).await.expect("nothing to cut");
    at(1).await.expect_err("nothing there");
}

/// **A copy marked poisoned is refused by both**, as an open refuses it.
#[tokio::test]
async fn a_poisoned_copy_is_refused() {
    let dir = full_copy().await;
    std::fs::write(dir.path().join(durable_mark::poison_file_name()), b"").expect("mark");
    let err = cut(dir.path(), 28).await.expect_err("poisoned");
    assert!(err.to_string().contains("poisoned"), "{err}");
}

/// **A point in a segment whose seal the copy caught half way is reached.**
/// An open gives such a segment its live name.
#[tokio::test]
async fn a_point_inside_a_provisional_segment_is_reached() {
    let dir = full_copy().await;
    for (path, _) in files(dir.path()) {
        if path.to_string_lossy().contains("pending-") {
            std::fs::remove_file(path).expect("remove");
        }
    }
    let last = segments(dir.path()).pop().expect("a segment");
    std::fs::rename(
        &last,
        dir.path().join("pending-00000000000000000009.frames"),
    )
    .expect("rename");
    cut(dir.path(), 30).await.expect("restore");
}

/// **A tail an open would cut does not refuse a point below it.** The copy
/// caught bytes the member had written and not synced.
#[tokio::test]
async fn an_unsynced_tail_past_the_point_is_cut() {
    let dir = committed_copy().await;
    let segment = segments(dir.path()).pop().expect("a segment");
    let mut bytes = std::fs::read(&segment).expect("read");
    let len = bytes.len();
    // Entry 9's last byte, with a mark that vouches for none of the segment.
    bytes[len - 1] ^= 0xFF;
    std::fs::write(&segment, &bytes).expect("write");
    let mark = durable_mark::DurableMark {
        segment: 0,
        synced_bytes: 0,
    };
    std::fs::write(dir.path().join("frames.mark"), mark.encode()).expect("mark");
    cut(dir.path(), 9).await.expect("restore");
    let err = cut(dir.path(), 10).await.expect_err("entry 9 is gone");
    assert!(err.to_string().contains("ends at offset 9"), "{err}");
}

/// **The check and the restore agree on every damaged copy**, and one they
/// pass is one a member opens: any byte flipped, any file missing, any
/// marker present. [`restore_copy`] here compares the two.
#[tokio::test]
async fn the_check_and_the_restore_agree_on_every_damaged_copy() {
    let dir = full_copy().await;
    let floor = CarriedFloor {
        offset: 12,
        floor: 13,
        headers: bytes::Bytes::new(),
    };
    carried_floor::raise(dir.path(), None, floor).expect("floor");
    drop(VoteFile::open(dir.path()).expect("vote"));
    let whole = files(dir.path());
    let mut verdicts = Vec::new();
    // Inside the log, and its end.
    for point in [20, 30] {
        cut(clone_of(&whole).path(), point).await.expect("whole");

        for path in whole.keys() {
            let dir = clone_of(&whole);
            std::fs::remove_file(dir.path().join(path.file_name().expect("name"))).expect("remove");
            verdicts.push(cut(dir.path(), point).await.is_ok());
        }
        for marker in [
            durable_mark::poison_file_name(),
            crate::raft_copy::start::BUILDING,
            crate::raft_log::adopted::FILE_NAME,
        ] {
            let dir = clone_of(&whole);
            state_file::store(dir.path(), marker, &[]).expect("marker");
            verdicts.push(cut(dir.path(), point).await.is_ok());
        }
        for (path, bytes) in &whole {
            for at in (0..bytes.len()).step_by(23) {
                let dir = clone_of(&whole);
                let mut rotten = bytes.clone();
                rotten[at] ^= 0xFF;
                std::fs::write(dir.path().join(path.file_name().expect("name")), rotten)
                    .expect("write");
                verdicts.push(cut(dir.path(), point).await.is_ok());
            }
        }
    }
    assert!(verdicts.contains(&true) && verdicts.contains(&false));
}
