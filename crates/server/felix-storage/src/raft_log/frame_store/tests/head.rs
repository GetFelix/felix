//! The head trims of a frame log: when a trim's floor applies, and what an
//! open, a truncation and a carried floor leave of it.

use super::*;
use crate::log::Index;

/// A trim at `at` asking that reads below `floor` be refused.
async fn trim(store: &FrameStore, at: u64, floor: u64) {
    let record = AppendRecord {
        payload: bytes::Bytes::from_static(b"why"),
        timestamp_micros: 0,
        mark: RecordMark::Trim { floor },
        publisher: None,
        headers: None,
    };
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(at), vec![record], writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(
        appended.is_some(),
        "the trim at {at} did not follow the log"
    );
}

/// **A trim applies once its entry is durable and committed.** Before
/// that a crash or a later leader can still take the entry, and its floor
/// would hide records nobody asked to hide.
#[tokio::test]
async fn a_trim_applies_once_durable_and_committed() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    trim(&store, 10, 5).await;
    assert_eq!(store.readable_base(), 0);
    assert_eq!(store.pending_trim_floor(), Some(5));

    store
        .save_committed(Index::new(10), 1)
        .await
        .expect("commit");
    assert_eq!(store.readable_base(), 0, "committed but not durable");

    RaftStore::sync(&store).await.expect("sync");
    assert_eq!(store.readable_base(), 5);
    let applied = store.head_trim().expect("a trim applies");
    assert_eq!((applied.offset, applied.floor), (10, 5));
    assert_eq!(store.pending_trim_floor(), None);
    assert_eq!(store.floor_as_of(Index::new(9)), 0);
    assert_eq!(store.floor_as_of(Index::new(10)), 5);
}

/// **A durable trim above the commit waits for it.**
#[tokio::test]
async fn a_durable_trim_waits_for_the_commit() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    trim(&store, 10, 5).await;
    RaftStore::sync(&store).await.expect("sync");
    store
        .save_committed(Index::new(9), 1)
        .await
        .expect("commit");
    assert_eq!(store.readable_base(), 0, "the trim is above the commit");
    assert!(store.head_trim().is_none());

    store
        .save_committed(Index::new(10), 1)
        .await
        .expect("commit");
    assert_eq!(store.readable_base(), 5);
}

/// **An open reads the trims back, and a truncation drops the ones it
/// cuts.**
#[tokio::test]
async fn trims_survive_a_reopen_and_go_with_a_truncation() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    trim(&store, 10, 5).await;
    put(&store, 11, 2).await;
    trim(&store, 13, 8).await;
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.pending_trim_floor(), Some(8));
    store.truncate(Index::new(13)).await.expect("truncate");
    assert_eq!(store.pending_trim_floor(), Some(5));
    store
        .save_committed(Index::new(12), 1)
        .await
        .expect("commit");
    assert_eq!(store.readable_base(), 5);
    assert_eq!(store.head_trim().map(|trim| trim.offset), Some(10));
}

/// **A carried floor applies at once, survives a reopen, and never goes
/// down.**
#[tokio::test]
async fn a_carried_floor_applies_at_once_and_only_rises() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    let carried = |offset, floor| CarriedFloor {
        offset,
        floor,
        headers: bytes::Bytes::from_static(b"carried"),
    };
    let applied = store.carry_floor(carried(6, 4)).expect("carry");
    assert_eq!(applied.floor, 4);
    assert_eq!(store.readable_base(), 4);
    store.carry_floor(carried(5, 2)).expect("carry");
    assert_eq!(store.carried_floor(), Some(carried(6, 4)));
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.readable_base(), 4);
    assert_eq!(store.carried_floor(), Some(carried(6, 4)));
}

/// `count` entries from `first` stamped now.
async fn put_now(store: &FrameStore, first: u64, count: u64) {
    let records = (0..count)
        .map(|_| AppendRecord {
            payload: bytes::Bytes::from_static(b"x"),
            timestamp_micros: now_micros(),
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        })
        .collect();
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(first), records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(appended.is_some());
}

fn bounds(bytes: Option<u64>, age: Option<Duration>) -> Retention {
    Retention { bytes, age }
}

/// **Retention names a sealed segment boundary and deletes nothing.** The
/// age bound reads each segment's newest entry; the size bound keeps the
/// newest segments that fit.
#[tokio::test]
async fn retention_cuts_at_a_sealed_boundary() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 30).await;
    put_now(&store, 30, 30).await;
    let (sealed, _) = store.inner.log.read().sealed_sizes();
    let boundaries: Vec<u64> = sealed.iter().map(|(next, _)| next.get()).collect();
    assert!(boundaries.len() > 2, "{boundaries:?}");

    assert_eq!(
        store.retention_cut(bounds(None, None)).await.expect("cut"),
        None
    );
    let old = store
        .retention_cut(bounds(None, Some(Duration::from_secs(3600))))
        .await
        .expect("cut")
        .expect("the old segments go");
    assert!(
        boundaries.contains(&old) && old <= 30,
        "{old} in {boundaries:?}"
    );
    let all = store
        .retention_cut(bounds(Some(1), None))
        .await
        .expect("cut");
    assert_eq!(all, boundaries.last().copied());
    assert_eq!(
        store
            .retention_cut(bounds(Some(u64::MAX), None))
            .await
            .expect("cut"),
        None
    );
    assert_eq!(store.base_offset(), 0, "nothing was deleted");
}

/// **Past the offset-rule marker retention cuts at a segment's end
/// offset, not its end index.** Entries that take no offset leave the
/// indexes ahead, and a cut read as an index would hide records newer than
/// the age bound.
#[tokio::test]
async fn retention_past_the_marker_cuts_at_an_offset() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    append_marks(&store, 10, std::iter::once(RecordMark::OffsetRule)).await;
    append_marks(&store, 11, (0..20).map(|_| RecordMark::Trim { floor: 0 })).await;
    put(&store, 31, 30).await;
    let first_new = store
        .end_offset_of(Index::new(60))
        .expect("read")
        .expect("held");
    put_now(&store, 61, 30).await;
    assert!(first_new < 61, "offsets run behind indexes: {first_new}");
    let cut = store
        .retention_cut(bounds(None, Some(Duration::from_secs(3600))))
        .await
        .expect("cut")
        .expect("the old segments go");
    let (sealed, _) = store.inner.log.read().sealed_sizes();
    let ends: Vec<u64> = sealed
        .iter()
        .map(|(next, _)| {
            store
                .inner
                .log
                .read()
                .offset_at(*next)
                .expect("read")
                .expect("held")
        })
        .collect();
    assert!(ends.contains(&cut), "{cut} in {ends:?}");
    assert!(cut <= first_new, "{cut} hides records newer than the bound");
}

/// `marks` as one-record entries from index `first`, written by generation 1.
async fn append_marks(store: &FrameStore, first: u64, marks: impl Iterator<Item = RecordMark>) {
    let records = marks
        .map(|mark| AppendRecord {
            payload: bytes::Bytes::new(),
            timestamp_micros: 0,
            mark,
            publisher: None,
            headers: None,
        })
        .collect();
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(first), records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(
        appended.is_some(),
        "the entries at {first} did not follow the log"
    );
}

/// **Segments a head trim hides count as gone.** They are taken whatever
/// their age, so the cut can pass them.
#[tokio::test]
async fn retention_passes_what_a_trim_hides() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put_now(&store, 0, 40).await;
    trim(&store, 40, 40).await;
    store
        .save_committed(Index::new(40), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");
    assert_eq!(store.readable_base(), 40);
    let (sealed, _) = store.inner.log.read().sealed_sizes();
    let below = sealed
        .iter()
        .map(|(next, _)| *next)
        .filter(|next| *next <= Index::new(40))
        .max()
        .expect("a sealed segment below the floor");
    let cut = store
        .retention_cut(bounds(None, Some(Duration::from_secs(3600))))
        .await
        .expect("cut");
    assert_eq!(cut, Some(below.get()));
}

/// Records 0..10, the marker at 10, then five trims to 0, then records at
/// indexes 16..21. Past the marker the trims take no offset, so offsets
/// run behind indexes.
async fn past_the_marker(store: &FrameStore) {
    put(store, 0, 10).await;
    append_marks(store, 10, std::iter::once(RecordMark::OffsetRule)).await;
    append_marks(store, 11, (0..5).map(|_| RecordMark::Trim { floor: 0 })).await;
    put(store, 16, 5).await;
    let end = store
        .next_offset_after(Index::new(20))
        .expect("read")
        .expect("held");
    assert!(end < 21, "offsets run behind indexes: {end}");
}

/// **Past the marker a trim applies once its index is committed.** Its
/// offset runs behind its index, so an offset below the commit says
/// nothing about whether a later leader can still cut it.
#[tokio::test]
async fn a_trim_past_the_marker_waits_for_its_index_to_commit() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    past_the_marker(&store).await;
    trim(&store, 21, 13).await;
    RaftStore::sync(&store).await.expect("sync");
    store
        .save_committed(Index::new(18), 1)
        .await
        .expect("commit");
    assert_eq!(store.readable_base(), 0, "the trim at 21 is not committed");
    assert_eq!(store.pending_trim_floor(), Some(13));

    store
        .save_committed(Index::new(21), 1)
        .await
        .expect("commit");
    assert_eq!(store.readable_base(), 13);
    let applied = store.head_trim().expect("a trim applies");
    assert_eq!((applied.offset, applied.floor), (21, 13));
}

/// **Past the marker a cut drops the trims at and above its index and
/// keeps those below**, before and after a reopen.
#[tokio::test]
async fn a_cut_past_the_marker_drops_trims_by_index() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    past_the_marker(&store).await;
    trim(&store, 21, 6).await;
    put(&store, 22, 1).await;
    trim(&store, 23, 13).await;
    assert_eq!(store.pending_trim_floor(), Some(13));
    RaftStore::truncate(&store, Index::new(23))
        .await
        .expect("truncate");
    assert_eq!(
        store.pending_trim_floor(),
        Some(6),
        "the trim at 23 was cut"
    );
    put(&store, 23, 3).await;
    store
        .save_committed(Index::new(25), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");
    assert_eq!(store.readable_base(), 6);
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    store
        .save_committed(Index::new(25), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");
    assert_eq!(store.readable_base(), 6, "after a reopen");
}

/// **A `retention_bytes` below the configured segment size rolls smaller
/// segments, and a cut always leaves at least `retention_bytes` of the newest
/// records.**
#[tokio::test]
async fn small_retention_bytes_rolls_smaller_segments_and_keeps_at_least_bound() {
    let dir = tempdir().expect("dir");
    let configured = 1 << 20;
    let bound = 4096;
    let mut cfg = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        preallocate_segments: false,
        segment_size_bytes: configured,
        ..LogConfig::default()
    };
    cfg.segment_size_bytes = LogConfig::effective_segment_size_bytes(configured, Some(bound));
    assert!(cfg.segment_size_bytes < bound, "{}", cfg.segment_size_bytes);

    let store = FrameStore::open(dir.path(), "t/ns/s/0", FrameStoreConfig::from(&cfg))
        .expect("open frame store");

    // Write enough data (~14 KiB) to roll multiple smaller segments even though
    // `configured` is 1 MiB. Sync periodically so pending seals settle between
    // rolls, as they do under normal operation.
    let mut idx = 0_u64;
    for _ in 0..24 {
        put_now(&store, idx, 10).await;
        idx += 10;
        RaftStore::sync(&store).await.expect("sync");
    }
    let (sealed, active) = store.inner.log.read().sealed_sizes();
    assert!(
        sealed.len() >= 3,
        "expected smaller segments to roll well below 1 MiB, got {} sealed",
        sealed.len()
    );

    let cut = store
        .retention_cut(bounds(Some(bound), None))
        .await
        .expect("cut")
        .expect("old segments dropped");
    let kept_bytes: u64 = sealed
        .iter()
        .filter(|(next, _)| next.get() > cut)
        .map(|(_, bytes)| *bytes)
        .sum::<u64>()
        + active;
    assert!(
        kept_bytes >= bound,
        "cut {cut} left only {kept_bytes} bytes, below retention_bytes={bound}"
    );
    assert!(
        kept_bytes < configured,
        "kept {kept_bytes} bytes should stay well below 1 MiB"
    );

    // A cut never drops below `retention_bytes` even when total > retention_bytes.
    let larger_bound = kept_bytes + 1;
    let tight_cut = store
        .retention_cut(bounds(Some(larger_bound), None))
        .await
        .expect("tight cut");
    if let Some(tight_cut) = tight_cut {
        let tight_kept: u64 = sealed
            .iter()
            .filter(|(next, _)| next.get() > tight_cut)
            .map(|(_, bytes)| *bytes)
            .sum::<u64>()
            + active;
        assert!(
            tight_kept >= larger_bound,
            "tight cut {tight_cut} left {tight_kept} < {larger_bound}"
        );
    }
}

/// **Repeated committed trims stay bounded to one retained entry in memory**,
/// both live and after reopen, while `floor_as_of` and `restore_to` into
/// compacted history still return exact earlier floors.
#[tokio::test]
async fn committed_trims_stay_bounded_while_floor_as_of_and_restore_stay_exact() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    let mut next = 0u64;
    let mut trims = Vec::new();
    for step in 1..=30u64 {
        put(&store, next, 2).await;
        next += 2;
        trim(&store, next, step).await;
        trims.push((next, step));
        store
            .save_committed(Index::new(next), 1)
            .await
            .expect("commit");
        RaftStore::sync(&store).await.expect("sync");
        assert_eq!(store.readable_base(), step);
        next += 1;
    }
    assert_eq!(
        store.inner.head.lock().retained_entries(),
        1,
        "applied trims collapse to the winning setter"
    );

    // Every historical floor_as_of query remains exact via FrameLog fallback.
    for &(idx, floor) in &trims {
        assert_eq!(store.floor_as_of(Index::new(idx)), floor, "at index {idx}");
        assert_eq!(
            store.floor_as_of(Index::new(idx - 1)),
            floor - 1,
            "before index {idx}"
        );
    }

    // Reopen streams trims and compacts applied entries to 1 as well.
    store.close().await.expect("close");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.readable_base(), 30);
    assert_eq!(store.inner.head.lock().retained_entries(), 1);
    assert_eq!(store.floor_as_of(Index::new(trims[9].0)), 10);

    // Restoring back across compacted trims rebuilds the surviving setter.
    let (tenth_idx, tenth_floor) = trims[9];
    store
        .restore_to(Index::new(tenth_idx + 1), None)
        .await
        .expect("restore");
    assert_eq!(store.readable_base(), tenth_floor);
    assert_eq!(store.head_trim().map(|t| t.offset), Some(tenth_idx));
}

/// **An idle active segment whose newest record is past `retention_age` is
/// sealed and returned as the retention cut**, with nothing new written.
/// A size-only bound or a fresh active segment does not seal, and an active
/// segment holding only a trim entry is not sealed again.
#[tokio::test]
async fn retention_seals_an_idle_active_segment_past_age() {
    let dir = tempdir().expect("dir");
    let store = open_store_unrolled(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 10).await;
    assert!(store.inner.log.read().sealed_sizes().0.is_empty());

    // Size-only retention never seals the active segment.
    assert_eq!(
        store
            .retention_cut(bounds(Some(1), None))
            .await
            .expect("cut"),
        None
    );
    assert!(store.inner.log.read().sealed_sizes().0.is_empty());

    // Age retention seals and settles the expired active segment.
    let cut = store
        .retention_cut(bounds(None, Some(Duration::from_secs(3600))))
        .await
        .expect("cut");
    assert_eq!(cut, Some(10));
    assert!(store.sealing().is_none(), "the seal settled");
    assert_eq!(store.active_first(), Index::new(10));
    assert_eq!(store.inner.log.read().sealed_sizes().0.len(), 1);

    // A trim at the new boundary puts a non-data entry in the active segment;
    // another age pass must not seal that trim-only segment in a loop.
    trim(&store, 10, 10).await;
    store
        .save_committed(Index::new(10), 1)
        .await
        .expect("commit");
    RaftStore::sync(&store).await.expect("sync");
    assert_eq!(store.readable_base(), 10);
    let again = store
        .retention_cut(bounds(None, Some(Duration::from_secs(3600))))
        .await
        .expect("cut");
    assert_eq!(again, Some(10));
    assert_eq!(
        store.inner.log.read().sealed_sizes().0.len(),
        1,
        "a trim-only active segment must not seal again"
    );

    // A fresh active segment is not sealed.
    let fresh_dir = tempdir().expect("fresh dir");
    let fresh = open_store_unrolled(fresh_dir.path(), FsyncMode::OnCommit);
    put_now(&fresh, 0, 10).await;
    assert_eq!(
        fresh
            .retention_cut(bounds(None, Some(Duration::from_secs(3600))))
            .await
            .expect("fresh cut"),
        None
    );
    assert!(fresh.inner.log.read().sealed_sizes().0.is_empty());
}
