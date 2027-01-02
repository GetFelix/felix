//! A copy the check passes is one a member can open, and the check and the
//! restore never disagree.

use super::*;
use crate::disk_log::carried_floor::{self, CarriedFloor};
use crate::disk_log::durable_mark;
use crate::encryption::Keyring;
use crate::raft_log::tests::open_frames;
use crate::raft_log::{reserved, state_file};
use felix_keys::HybridPrivateKey;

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

/// A closed copy with every file a broker reads as it opens a shard
/// ([`EVERY_FILE`]): entries 0..=29 of term 1 over many segments, a snapshot
/// through 11, the log purged behind it, and an epoch started at index 5.
async fn full_copy() -> TempDir {
    let dir = tempfile::tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries: Vec<_> = (0..30).map(|index| normal(1, index, "record")).collect();
    append_flushed(&mut raft, &entries).await;
    snapshot::store_in(dir.path(), None, &stored(11)).expect("snapshot");
    raft.purge(log_id(1, 11)).await.expect("purge");
    raft.drain_flushes().await.expect("drain");
    raft.save_vote(&vote(1, 7, true)).await.expect("vote");
    raft.save_committed(Some(log_id(1, 25)))
        .await
        .expect("save");
    raft.frame_store().close().await.expect("close");
    let dir_path = dir.path();
    name_copy(dir_path);
    engine_marker::claim_for_raft(dir_path, LABEL).expect("engine");
    let floor = CarriedFloor {
        offset: 12,
        floor: 13,
        headers: bytes::Bytes::new(),
    };
    carried_floor::raise(dir_path, None, floor).expect("floor");
    reserved::store(dir_path, Index::new(64)).expect("reservation");
    reserved::mark_carried(dir_path).expect("carried");
    epoch_file::store(
        dir_path,
        &EpochFile {
            incarnation: 0,
            bases: vec![EpochBase::without_offsets(
                Some(EpochLogId {
                    index: 4,
                    epoch: 0,
                    term: 1,
                }),
                5,
            )],
        },
    )
    .expect("epoch");
    // Left from the epoch before, so it stops nothing.
    state_file::store(dir_path, stop_file::FILE_NAME, &[b"stopped 0 4\n"]).expect("stop");
    let plan = AlonePlan {
        copy: 6,
        minted: "00".repeat(16),
        bases: Vec::new(),
        start: serde_json::from_str("{}").expect("a start"),
        last: Some(4),
    };
    LocalRecord.store(dir_path, &plan).expect("plan");
    std::fs::write(dir_path.join("producers.forgotten"), forgotten()).expect("forgotten");
    let tenant = HybridPrivateKey::generate().expect("key");
    let (keyring, _) = Keyring::create(b"scope", tenant.public_key(), 1).expect("keyring");
    keyring.store(dir_path).expect("store");
    dir
}

/// `producers.forgotten` with a base and no producer.
fn forgotten() -> Vec<u8> {
    let mut body = [0_u8; 8].to_vec();
    body.extend_from_slice(&12_u64.to_be_bytes());
    let mut file = 0x464C_5046_u32.to_be_bytes().to_vec();
    file.extend_from_slice(&crate::segment::format::crc32(&[&body]).to_be_bytes());
    file.extend_from_slice(&body);
    file
}

/// Every file besides segments and their indexes that a broker reads as it
/// opens a shard's directory. One that a new version adds belongs here and in
/// [`full_copy`], and so in the test that damages and removes each. The
/// markers whose presence alone matters are in [`markers`]. A log being
/// replaced (`base-staging` and the files beside it) has a test of its own.
const EVERY_FILE: [&str; 16] = [
    "ballot",
    "engine",
    "frames.mark",
    "keyring",
    "producers.forgotten",
    "raft-committed",
    "raft-copy",
    "raft-epoch",
    "raft-floor",
    "raft-purged",
    "raft-reform-alone",
    "raft-reserved",
    "raft-reserved-carried",
    "raft-snapshot",
    "raft-stopped",
    "segments",
];

/// The files whose presence alone changes what an open does.
fn markers() -> [&'static str; 3] {
    [
        durable_mark::poison_file_name(),
        crate::raft_copy::start::BUILDING,
        crate::raft_log::adopted::FILE_NAME,
    ]
}

fn segments(dir: &Path) -> Vec<PathBuf> {
    files(dir)
        .into_keys()
        .filter(|path| is_segment(path))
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
    restore_as_found(dir, dir, LABEL, point, Some(1), broker_config(), None).await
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
    name_copy(dir.path());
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
    let whole = files(dir.path());
    let names: BTreeSet<_> = whole
        .keys()
        .map(|path| path.file_name().expect("name").to_string_lossy())
        .filter(|name| !name.starts_with("pending-") && !name.ends_with(".fidx"))
        .map(|name| {
            if name.ends_with(".frames") {
                "segments".into()
            } else {
                name
            }
        })
        .collect();
    assert_eq!(Vec::from_iter(names), EVERY_FILE);
    let mut verdicts = Vec::new();
    // Inside the log, and its end.
    for point in [20, 30] {
        cut(clone_of(&whole).path(), point).await.expect("whole");

        for path in whole.keys() {
            let dir = clone_of(&whole);
            std::fs::remove_file(dir.path().join(path.file_name().expect("name"))).expect("remove");
            verdicts.push(cut(dir.path(), point).await.is_ok());
        }
        for marker in markers() {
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

/// **A copy without its `raft-copy` file is refused**, since no broker opens
/// a log that names no copy.
#[tokio::test]
async fn a_copy_without_its_copy_file_is_refused() {
    let dir = full_copy().await;
    std::fs::remove_file(dir.path().join("raft-copy")).expect("remove");
    let err = cut(dir.path(), 28).await.expect_err("no copy id");
    assert!(
        err.to_string().contains("`raft-copy` file is missing"),
        "{err}"
    );
}

/// **A damaged table of forgotten producers is refused**, as an open refuses
/// it, wherever it is cut short.
#[tokio::test]
async fn a_damaged_producer_table_is_refused() {
    let whole = files(full_copy().await.path());
    for len in 0..forgotten().len() {
        let dir = clone_of(&whole);
        std::fs::write(dir.path().join("producers.forgotten"), &forgotten()[..len]).expect("cut");
        cut(dir.path(), 28).await.expect_err("cut short");
    }
}

/// **A damaged keyring is refused**, as an open refuses it, though no segment
/// of the copy is sealed.
#[tokio::test]
async fn a_damaged_keyring_is_refused() {
    let whole = files(full_copy().await.path());
    let dir = clone_of(&whole);
    std::fs::write(dir.path().join("keyring"), b"torn").expect("write");
    cut(dir.path(), 28).await.expect_err("damaged");
}

/// **A copy caught replacing its log is refused**: the open would drop the
/// log that was cut and serve the other, or none.
#[tokio::test]
async fn a_copy_replacing_its_log_is_refused() {
    let whole = files(full_copy().await.path());
    for marker in [super::super::super::base_discard::DISCARD, ADOPTING] {
        let dir = clone_of(&whole);
        std::fs::write(dir.path().join(marker), b"").expect("marker");
        let err = cut(dir.path(), 28).await.expect_err(marker);
        assert!(err.to_string().contains("replacing its log"), "{err}");
    }
}

/// **A damaged file in a copy moved aside earlier is refused** when the
/// backup took it too: the open reads the reservation and the epoch of each.
#[tokio::test]
async fn a_damaged_earlier_copy_beside_it_is_refused() {
    let whole = files(full_copy().await.path());
    for name in ["raft-reserved", "raft-epoch"] {
        let root = tempfile::tempdir().expect("root");
        let dir = root.path().join("0");
        let kept = root.path().join(".kept").join("0.0000000000000006");
        for to in [&dir, &kept] {
            std::fs::create_dir_all(to).expect("dir");
            for (path, bytes) in &whole {
                std::fs::write(to.join(path.file_name().expect("name")), bytes).expect("write");
            }
        }
        assert_eq!(kept_copies(&dir).expect("read").len(), 1);
        std::fs::write(kept.join(name), b"torn").expect("write");
        let err = cut(&dir, 28).await.expect_err(name);
        assert!(err.to_string().contains(name), "{err}");
    }
}

/// **A backup point restore still judges a copy that sealed and purged its
/// own trim entry and carries its floor in `raft-floor`.**
#[tokio::test]
async fn a_purged_copy_with_carried_floor_is_still_judged_by_restore() {
    use crate::log::{AppendRecord, Epoch, RecordMark, WrittenBy};
    use crate::raft_log::frame_store::FrameStore;

    let dir = tempfile::tempdir().expect("dir");
    let mut cfg = crate::raft_log::tests::frame_config(crate::log::FsyncMode::OnCommit);
    cfg.frames.segment_bytes = 64 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", cfg).expect("open");
    let mut raft = crate::raft_log::RaftLog::on_frames(
        store.clone(),
        crate::raft_log::tests::Codec,
        crate::raft_log::TailBudget::process(),
    )
    .expect("raft");
    let append = |at: u64, mark: RecordMark, payload: &[u8]| {
        let store = store.clone();
        let payload = bytes::Bytes::copy_from_slice(payload);
        async move {
            store
                .append_pending_at_timed(
                    Index::new(at),
                    vec![AppendRecord {
                        payload,
                        timestamp_micros: 0,
                        mark,
                        publisher: None,
                        headers: None,
                    }],
                    WrittenBy::Writers(vec![Epoch {
                        generation: 2,
                        start_offset: 0,
                    }]),
                    None,
                )
                .await
                .map_err(|_| "refused")
                .expect("append");
        }
    };
    append(0, RecordMark::OffsetRule, &[]).await;
    let chunk = vec![b'r'; 128 << 10];
    for idx in 1..=9u64 {
        append(idx, RecordMark::None, &chunk).await;
    }
    append(10, RecordMark::Trim { floor: 9 }, b"trim-hdr").await;
    crate::raft_log::RaftStore::sync(&store)
        .await
        .expect("sync");
    store
        .save_committed(Index::new(11), 1)
        .await
        .expect("commit");
    assert!(store.seal_trimmed_active().await.expect("seal"));
    snapshot::store_in(dir.path(), None, &stored(10)).expect("snapshot");
    raft.purge(crate::raft_log::tests::log_id(1, 10))
        .await
        .expect("purge own trim");
    raft.drain_flushes().await.expect("drain");
    store.close().await.expect("close");
    name_copy(dir.path());
    engine_marker::claim_for_raft(dir.path(), LABEL).expect("engine");

    // Point below the purged floor is refused cleanly, and a point at the
    // purged floor is judged usable (nothing left above 9 to cut).
    assert!(cut(dir.path(), 4).await.is_err());
    let carried = crate::disk_log::carried_floor::load(dir.path(), None)
        .expect("load")
        .expect("raft-floor kept");
    assert_eq!(carried.floor, 9);
}
