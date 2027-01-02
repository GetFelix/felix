//! A purge drops its segments under the log's lock and unlinks them after
//! letting it go (#3263).

use super::*;
use crate::log::Index;
use crate::raft_log::frame_log::segment_firsts;

fn on_disk(dir: &Path) -> Vec<u64> {
    segment_firsts(dir)
        .expect("segments")
        .into_iter()
        .map(Index::get)
        .collect()
}

/// **An append completes while a purge's unlinks are held.** The unlinks
/// and their directory syncs run off the log's lock, so a slow device holds
/// the purge and nothing else.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_append_completes_while_a_purges_unlinks_are_held() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 40).await;
    store.sync().await.expect("sync");
    let before = on_disk(dir.path());
    assert!(before.len() > 2, "{before:?}");

    store.hold_unlinks();
    let trim = tokio::spawn({
        let store = store.clone();
        async move { store.trim_before(Index::new(30)).await }
    });
    let reached = until(|| store.unlinks_started() > 0).await;
    // In a task of its own: an append that blocks on the log's lock would
    // block the worker polling it, and with it any timeout around it.
    let append = tokio::spawn({
        let store = store.clone();
        async move { put(&store, 40, 1).await }
    });
    let appended = tokio::time::timeout(Duration::from_secs(2), append).await;
    let held = on_disk(dir.path());
    store.release_unlinks();

    assert!(reached, "the purge never reached its unlinks");
    appended
        .expect("an append waited for a purge's unlinks")
        .expect("append");
    assert_eq!(held.first(), before.first(), "removed while held");
    tokio::time::timeout(BOUND, trim)
        .await
        .expect("the purge finished")
        .expect("task")
        .expect("purge");
    assert!(on_disk(dir.path())[0] > before[0]);
}

/// **A crash between the drop and the unlink leaves a segment the next open
/// hides and the next purge removes.** The directory is copied while the
/// unlinks are held, which is what a crash at that point leaves on disk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_segment_a_crash_left_behind_a_purge_is_never_read() {
    let dir = tempdir().expect("dir");
    let crashed = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let store = raft.frame_store().clone();
    let entries: Vec<_> = (0..40).map(|index| normal(1, index, "x")).collect();
    append_flushed(&mut raft, &entries).await;
    let before = on_disk(dir.path());

    store.hold_unlinks();
    raft.purge(log_id(1, 29)).await.expect("purge");
    let reached = until(|| store.unlinks_started() > 0).await;
    for entry in std::fs::read_dir(dir.path()).expect("dir") {
        let path = entry.expect("entry").path();
        if path.is_file() {
            std::fs::copy(&path, crashed.path().join(path.file_name().expect("name")))
                .expect("copy");
        }
    }
    store.release_unlinks();
    assert!(reached, "the purge never reached its unlinks");
    raft.drain_flushes().await.expect("drain");
    assert!(
        on_disk(dir.path())[0] > before[0],
        "the purge removed nothing"
    );

    let mut raft = open_frames(&crashed);
    assert_eq!(on_disk(crashed.path()), before, "the leftover is on disk");
    // An open cannot tell the leftover from a re-formed copy's base, so it
    // keeps both and hides them from Raft reads.
    assert_eq!(
        raft.frame_store().inner.log.read().first_index(),
        Index::new(30)
    );
    let state = raft.get_log_state().await.expect("state");
    assert_eq!(state.last_purged_log_id, Some(log_id(1, 29)));
    assert_eq!(state.last_log_id, Some(log_id(1, 39)));
    let mut reader = raft.get_log_reader().await;
    let read = reader.try_get_log_entries(30..40).await.expect("read");
    assert_eq!(
        read.iter()
            .map(|entry| entry.log_id.index)
            .collect::<Vec<_>>(),
        (30..40).collect::<Vec<_>>()
    );

    raft.purge(log_id(1, 35)).await.expect("purge");
    raft.drain_flushes().await.expect("drain");
    assert!(
        on_disk(crashed.path())[0] > before[0],
        "the next purge left the leftover"
    );
}

/// **A purge that removes the last segments under a key drops the key.**
/// Each segment is sealed under a key of its own, so the purge leaves keys
/// no file names; they go in the background, off the log's lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purge_drops_the_keys_of_the_segments_it_removed() {
    use std::sync::Arc;

    use felix_keys::HybridPrivateKey;

    use crate::encryption::test_keys::TestKeys;

    let tenant = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
    let source = crate::encryption::KeyringSource::new("cluster", TestKeys::one("t", tenant))
        .with_rotation(crate::encryption::RotationPolicy {
            max_age: Duration::from_secs(1 << 40),
            max_bytes: 1,
        });
    let dir = tempdir().expect("dir");
    let keys = source.open(dir.path(), "t").expect("open").expect("sealed");
    let mut config = frame_config(FsyncMode::OnCommit);
    config.frames.keys = Some(keys.clone());
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", config).expect("open");
    store.set_ceiling_wait_for_tests(BOUND);
    for at in 0..40 {
        put(&store, at, 1).await;
        // A roll only starts a rotation; let it land before the next.
        keys.settle();
    }
    store.sync().await.expect("sync");
    keys.settle();
    let before: Vec<_> = keys.current().key_ids().collect();
    assert!(before.len() > 2, "segments under several keys: {before:?}");

    store.trim_before(Index::new(30)).await.expect("purge");
    keys.settle();
    let after: Vec<_> = keys.current().key_ids().collect();
    assert!(
        after.len() < before.len() && after[0] > before[0],
        "the purged segments' keys went: {before:?} -> {after:?}"
    );
    store.close().await.expect("close");
}

async fn append_record(store: &FrameStore, at: u64, mark: RecordMark, payload: &[u8]) {
    let record = AppendRecord {
        payload: bytes::Bytes::copy_from_slice(payload),
        timestamp_micros: 0,
        mark,
        publisher: None,
        headers: None,
    };
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 2,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(at), vec![record], writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(appended.is_some(), "entry at {at} did not follow the log");
}

/// **A switched stream log purges zero-offset entries sitting at the floor,
/// seals a trim-covered active segment >= 1 MiB, and keeps unswitched logs
/// unsealed.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ending_by_bound_and_trim_covered_active_sealing() {
    // Unswitched log: must NOT seal even with >= 1 MiB covered by a trim floor.
    let unswitched_dir = tempdir().expect("dir");
    let mut unswitched_cfg = frame_config(FsyncMode::OnCommit);
    unswitched_cfg.frames.segment_bytes = 64 << 20;
    let unswitched = FrameStore::open(unswitched_dir.path(), "t/ns/raft/0", unswitched_cfg)
        .expect("open unswitched");
    let chunk = vec![b'a'; 128 << 10];
    for idx in 0..10u64 {
        append_record(&unswitched, idx, RecordMark::None, &chunk).await;
    }
    append_record(&unswitched, 10, RecordMark::Trim { floor: 11 }, b"hdr").await;
    unswitched.sync().await.expect("sync");
    unswitched
        .save_committed(Index::new(11), 1)
        .await
        .expect("commit");
    assert_eq!(unswitched.readable_base(), 11);
    assert!(
        !unswitched.seal_trimmed_active().await.expect("seal"),
        "an unswitched log must not be sealed by seal_trimmed_active"
    );
    unswitched.close().await.expect("close");

    // Switched log: zero-offset marker, data records, trim to the tail, and
    // zero-offset group entries sitting at the floor.
    let dir = tempdir().expect("dir");
    let mut cfg = frame_config(FsyncMode::OnCommit);
    cfg.frames.segment_bytes = 64 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/1", cfg).expect("open");
    append_record(&store, 0, RecordMark::OffsetRule, &[]).await;
    for idx in 1..=9u64 {
        append_record(&store, idx, RecordMark::None, &chunk).await;
    }
    // Data records 1..=9 take offsets 0..9, so next_offset == 9.
    assert_eq!(store.tail_offset_now(), 9);
    // Trim to the tail (floor == 9), then append a zero-offset group entry.
    append_record(&store, 10, RecordMark::Trim { floor: 9 }, b"tail-hdr").await;
    append_record(&store, 11, RecordMark::Group, b"grp").await;
    store.sync().await.expect("sync");
    store
        .save_committed(Index::new(12), 1)
        .await
        .expect("commit");
    assert_eq!(store.tail_offset_now(), 9);
    assert_eq!(store.readable_base(), 9);
    // index_at_offset(9) stops at the zero-offset trim (index 10), while
    // last_index_ending_by(9) includes both trim (10) and group entry (11).
    assert_eq!(store.index_at_offset(9).expect("at"), Index::new(10));
    assert_eq!(
        store.last_index_ending_by(9).expect("ending by"),
        Some(Index::new(11))
    );
    // Entry 0 (marker) ends at offset 0.
    assert_eq!(
        store.last_index_ending_by(0).expect("ending by 0"),
        Some(Index::new(0))
    );
    assert!(store.purge_frees_record_or_segment(Index::new(11)));
    assert!(
        store.seal_trimmed_active().await.expect("seal"),
        "switched trim-covered active segment >= 1 MiB should seal"
    );
    assert!(
        on_disk(dir.path()).len() >= 2,
        "expected a new active segment after sealing"
    );
    // A second call with an empty active segment does nothing.
    assert!(!store.seal_trimmed_active().await.expect("no-op seal"));
    store.close().await.expect("close");
}

/// **A pending seal during `seal_trimmed_active` nudges a flush and lets the
/// next call seal without any new publish.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pending_seal_is_nudged_and_finishes_without_new_publish() {
    let dir = tempdir().expect("dir");
    let mut cfg = frame_config(FsyncMode::OnCommit);
    cfg.frames.segment_bytes = 64 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", cfg).expect("open");
    append_record(&store, 0, RecordMark::OffsetRule, &[]).await;
    let chunk = vec![b'z'; 128 << 10];
    for idx in 1..=9u64 {
        append_record(&store, idx, RecordMark::None, &chunk).await;
    }
    append_record(&store, 10, RecordMark::Trim { floor: 9 }, b"h").await;
    store.sync().await.expect("sync");
    store
        .save_committed(Index::new(11), 1)
        .await
        .expect("commit");
    // Roll explicitly while holding syncs so a seal stays pending.
    let held = store.hold_syncs().await;
    let rolled = {
        let mut log = store.inner.log.write();
        let next = log.next_index();
        log.roll_active_if_at(next).expect("roll")
    };
    assert!(rolled.is_some());
    assert!(
        !store.seal_trimmed_active().await.expect("pending"),
        "must return false while seal is pending"
    );
    drop(held);
    assert!(
        until(|| store.inner.log.read().sealing().is_none()).await,
        "nudged flush should settle the pending seal without any new publish"
    );
    assert!(on_disk(dir.path()).len() >= 2);
    store.close().await.expect("close");
}

/// **A purge persists `raft-floor` before recording `raft-purged` or dropping
/// segments, so a member that purged its own trim entry keeps the floor and
/// headers across reopen and across a crash at any step.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn purge_persists_carried_floor_before_purged_id_and_survives_reopen() {
    let dir = tempdir().expect("dir");
    let mut cfg = frame_config(FsyncMode::OnCommit);
    cfg.frames.segment_bytes = 64 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", cfg.clone()).expect("open");
    let mut raft = RaftLog::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process())
        .expect("raft log");
    append_record(&store, 0, RecordMark::OffsetRule, &[]).await;
    append_record(&store, 1, RecordMark::None, b"rec-1").await;
    append_record(&store, 2, RecordMark::Trim { floor: 1 }, b"keep-me").await;
    store.sync().await.expect("sync");
    store
        .save_committed(Index::new(3), 1)
        .await
        .expect("commit");
    assert_eq!(store.readable_base(), 1);
    assert!(
        crate::disk_log::carried_floor::load(dir.path(), None)
            .expect("load")
            .is_none()
    );

    // Step 1: carry_floor_before_purge writes raft-floor before raft-purged.
    store.carry_floor_before_purge().expect("carry floor");
    let saved = crate::disk_log::carried_floor::load(dir.path(), None)
        .expect("load")
        .expect("raft-floor written");
    assert_eq!(saved.floor, 1);
    assert_eq!(saved.headers, bytes::Bytes::from_static(b"keep-me"));
    assert!(
        crate::raft_log::purged::load(dir.path())
            .expect("purged")
            .is_none(),
        "raft-purged must not exist yet"
    );

    // Step 2: purge through the trim entry itself (index 2).
    raft.purge(log_id(1, 2)).await.expect("purge");
    raft.drain_flushes().await.expect("drain");
    store.close().await.expect("close");

    // Step 3: reopen and verify floor + headers survived without the trim entry.
    let reopened = FrameStore::open(dir.path(), "t/ns/raft/0", cfg).expect("reopen");
    let trim = reopened.head_trim().expect("carried floor restored");
    assert_eq!(trim.floor, 1);
    assert_eq!(trim.headers, bytes::Bytes::from_static(b"keep-me"));
    assert_eq!(reopened.readable_base(), 1);
    reopened.close().await.expect("close");
}

/// **Many small trims on a switched log produce at most one segment per 1 MiB
/// written.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn small_trims_make_at_most_one_segment_per_mib() {
    let dir = tempdir().expect("dir");
    let mut cfg = frame_config(FsyncMode::OnCommit);
    cfg.frames.segment_bytes = 64 << 20;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", cfg).expect("open");
    append_record(&store, 0, RecordMark::OffsetRule, &[]).await;
    let mut idx = 1u64;
    let payload = vec![b'p'; 1024];
    let mut seals = 0u64;
    for off in 1..=40u64 {
        append_record(&store, idx, RecordMark::None, &payload).await;
        idx += 1;
        append_record(&store, idx, RecordMark::Trim { floor: off }, b"t").await;
        idx += 1;
        store.sync().await.expect("sync");
        store
            .save_committed(Index::new(idx), 1)
            .await
            .expect("commit");
        if store.seal_trimmed_active().await.expect("seal") {
            seals += 1;
        }
    }
    assert_eq!(seals, 0, "well under 1 MiB written, no segment should seal");
    assert_eq!(on_disk(dir.path()).len(), 1);
    store.close().await.expect("close");
}

fn copy_files(from: &Path, to: &Path) {
    for entry in std::fs::read_dir(from).expect("read dir") {
        let path = entry.expect("entry").path();
        if path.is_file() {
            std::fs::copy(&path, to.join(path.file_name().expect("name"))).expect("copy");
        }
    }
}

/// **A crash on any side of the `raft-floor` write and the purge preserves the
/// floor and leaves no window where a purged trim loses its floor.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn crash_states_around_floor_write_and_purge_keep_the_floor() {
    use std::os::unix::fs::PermissionsExt;

    let dir = tempdir().expect("dir");
    let before_purged = tempdir().expect("before_purged");
    let before_unlink = tempdir().expect("before_unlink");
    let mut cfg = frame_config(FsyncMode::OnCommit);
    cfg.frames.segment_bytes = 256;
    let store = FrameStore::open(dir.path(), "t/ns/raft/0", cfg.clone()).expect("open");
    store.set_ceiling_wait_for_tests(BOUND);
    let mut raft = RaftLog::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process())
        .expect("raft");
    append_record(&store, 0, RecordMark::OffsetRule, &[]).await;
    let pad = vec![b'd'; 200];
    for idx in 1..=6u64 {
        append_record(&store, idx, RecordMark::None, &pad).await;
    }
    append_record(&store, 7, RecordMark::Trim { floor: 4 }, b"hdr-4").await;
    for idx in 8..=10u64 {
        append_record(&store, idx, RecordMark::None, &pad).await;
    }
    store.sync().await.expect("sync");
    store
        .save_committed(Index::new(11), 1)
        .await
        .expect("commit");

    // 1. After raft-floor syncs, before raft-purged exists: both trim & file exist.
    store.carry_floor_before_purge().expect("carry");
    copy_files(dir.path(), before_purged.path());
    assert!(
        crate::raft_log::purged::load(before_purged.path())
            .expect("purged")
            .is_none()
    );
    let reopened =
        FrameStore::open(before_purged.path(), "t/ns/raft/0", cfg.clone()).expect("open");
    assert_eq!(reopened.head_trim().expect("floor").floor, 4);
    assert_eq!(
        reopened.head_trim().expect("headers").headers,
        bytes::Bytes::from_static(b"hdr-4")
    );
    reopened.close().await.expect("close");

    // 2. After raft-purged, before segment unlink: raft-floor keeps floor and
    // purged entries remain hidden.
    store.hold_unlinks();
    raft.purge(log_id(1, 7)).await.expect("purge");
    assert!(until(|| store.unlinks_started() > 0).await);
    copy_files(dir.path(), before_unlink.path());
    store.release_unlinks();
    raft.drain_flushes().await.expect("drain");
    store.close().await.expect("close");

    let reopened =
        FrameStore::open(before_unlink.path(), "t/ns/raft/0", cfg.clone()).expect("open");
    assert_eq!(reopened.head_trim().expect("floor").floor, 4);
    assert_eq!(reopened.readable_base(), 4);
    assert_eq!(
        reopened.inner.log.read().first_index(),
        Index::new(8),
        "purged entries stay hidden before unlink"
    );
    reopened.close().await.expect("close");

    // 3. After segment removal: raft-floor still keeps floor and headers.
    let reopened = FrameStore::open(dir.path(), "t/ns/raft/0", cfg.clone()).expect("open");
    assert_eq!(reopened.head_trim().expect("floor").floor, 4);
    assert_eq!(
        reopened.head_trim().expect("headers").headers,
        bytes::Bytes::from_static(b"hdr-4")
    );
    reopened.close().await.expect("close");

    // 4. Failed raft-floor write aborts purge before raft-purged is written.
    let ro_dir = tempdir().expect("ro");
    let store = FrameStore::open(ro_dir.path(), "t/ns/raft/1", cfg.clone()).expect("open");
    let mut raft = RaftLog::on_frames(store.clone(), Codec, crate::raft_log::TailBudget::process())
        .expect("raft");
    append_record(&store, 0, RecordMark::OffsetRule, &[]).await;
    append_record(&store, 1, RecordMark::None, b"rec").await;
    append_record(&store, 2, RecordMark::Trim { floor: 1 }, b"hdr-1").await;
    store.sync().await.expect("sync");
    store
        .save_committed(Index::new(3), 1)
        .await
        .expect("commit");
    let orig_mode = std::fs::metadata(ro_dir.path())
        .expect("meta")
        .permissions()
        .mode();
    // Skip read-only check when running as root (UID 0 ignores 0o555).
    if unsafe { libc::geteuid() } != 0 {
        std::fs::set_permissions(ro_dir.path(), std::fs::Permissions::from_mode(0o555))
            .expect("chmod 555");
        let err = raft.purge(log_id(1, 2)).await;
        std::fs::set_permissions(ro_dir.path(), std::fs::Permissions::from_mode(orig_mode))
            .expect("restore mode");
        assert!(err.is_err(), "purge must fail when raft-floor cannot sync");
        assert!(
            crate::raft_log::purged::load(ro_dir.path())
                .expect("purged")
                .is_none(),
            "raft-purged must not be written after failed raft-floor sync"
        );
    }
    store.close().await.expect("close");
}

/// **The reported storage size matches the segment and snapshot files on disk
/// after writes, a roll, a purge, and a snapshot install, with the 1 MiB floor.**
#[tokio::test]
async fn storage_bytes_matches_files_across_writes_roll_purge_and_snapshot() {
    use crate::raft_log::{MIN_SHARD_STORAGE_BYTES, SnapshotId, SnapshotStore, StoredSnapshot};

    fn disk_bytes(dir: &std::path::Path) -> u64 {
        std::fs::read_dir(dir)
            .expect("dir")
            .filter_map(std::result::Result::ok)
            .filter(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                name.ends_with(".frames") || name == "raft-snapshot"
            })
            .filter_map(|entry| entry.metadata().ok())
            .map(|meta| meta.len())
            .sum()
    }

    let dir = tempfile::tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::None);
    let snapshots = SnapshotStore::open(dir.path()).expect("snapshots");

    // Empty/small shard is floored at 1 MiB.
    assert_eq!(store.storage_bytes(), disk_bytes(dir.path()));
    assert_eq!(store.counted_storage_bytes(), MIN_SHARD_STORAGE_BYTES);

    // Writes + segment rolls match disk files.
    put(&store, 0, 24).await;
    store.sync().await.expect("sync");
    assert_eq!(store.storage_bytes(), disk_bytes(dir.path()));

    // Installing a snapshot (e.g. cache snapshot) adds its file bytes.
    let snap = StoredSnapshot {
        last: Some(SnapshotId {
            term: 1,
            index: Index::new(15),
        }),
        meta: bytes::Bytes::from_static(b"meta"),
        data: bytes::Bytes::from(vec![b'c'; 2048]),
    };
    assert!(snapshots.install(snap).await.expect("install snapshot"));
    assert!(snapshots.file_bytes().await >= 2048);
    assert_eq!(store.storage_bytes(), disk_bytes(dir.path()));

    // Purging below the snapshot drops sealed segments and reduces storage_bytes to match disk.
    let before_purge = store.storage_bytes();
    store.trim_before(Index::new(15)).await.expect("purge");
    let after_purge = store.storage_bytes();
    assert!(after_purge < before_purge, "purge freed sealed segments");
    assert_eq!(after_purge, disk_bytes(dir.path()));
    assert_eq!(
        store.counted_storage_bytes(),
        after_purge.max(MIN_SHARD_STORAGE_BYTES)
    );

    store.close().await.expect("close");
}
