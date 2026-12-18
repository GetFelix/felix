//! The producer table of a frame log: what an open, a truncation, a purge
//! and a reset leave of it.

use super::*;
use crate::log::Index;

async fn write(store: &FrameStore, first: u64, records: Vec<AppendRecord>) {
    let writers = WrittenBy::Writers(vec![crate::log::Epoch {
        generation: 1,
        start_offset: 0,
    }]);
    let appended = store
        .append_pending_at_timed(Index::new(first), records, writers, None)
        .await
        .map_err(|_| "refused")
        .expect("append");
    assert!(appended.is_some(), "an append at {first} did not follow");
}

/// Producer 9's batch `sequence` as one batch entry of `payloads`.
fn batch_entry(sequence: u64, payloads: &[&'static str]) -> AppendRecord {
    let mut packed = crate::segment::frame::PackedRecords::with_capacity(payloads.len(), 16);
    for payload in payloads {
        packed.push(0, payload.as_bytes(), None, None);
    }
    let (count, payload) = packed.finish();
    AppendRecord {
        payload,
        timestamp_micros: 0,
        mark: RecordMark::Batch(crate::log::EntryBatch {
            count,
            sequenced: true,
            producer_id: 9,
            sequence,
        }),
        publisher: None,
        headers: None,
    }
}

/// Batch 0 at offsets 0..=1 (index 0), batch 1 at 2..=3 (index 1), then an
/// unmarked record at index 2.
async fn two_batches(store: &FrameStore) {
    write(store, 0, vec![batch_entry(0, &["a", "b"])]).await;
    write(store, 1, vec![batch_entry(1, &["c", "d"])]).await;
    put(store, 2, 1).await;
}

fn answers(store: &FrameStore) -> Vec<ProducerSequence> {
    (0..3)
        .map(|sequence| store.producer_sequence(9, sequence))
        .collect()
}

/// **An open rebuilds the table from the frames.** Both batches are held,
/// and what a copy starting past them must refuse is the same before and
/// after.
#[tokio::test]
async fn the_producer_table_survives_a_reopen() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    two_batches(&store).await;
    let before = answers(&store);
    assert!(matches!(
        before[..],
        [
            ProducerSequence::Held {
                first: 0,
                last: 1,
                ..
            },
            ProducerSequence::Held {
                first: 2,
                last: 3,
                ..
            },
            ProducerSequence::Next,
        ]
    ));
    let forgotten = store.forgotten_producers_from(5).await.expect("forgotten");
    assert_eq!(forgotten.sequence(9), Some(1));
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(answers(&store), before);
    assert_eq!(
        store.forgotten_producers_from(5).await.expect("forgotten"),
        forgotten
    );
}

/// **A truncation reads the table again.** Cutting off batch 1's entry
/// makes it the producer's next.
#[tokio::test]
async fn a_truncation_forgets_the_batch_it_removes() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    two_batches(&store).await;
    store.truncate(Index::new(1)).await.expect("truncate");
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Next);
}

/// **A purge saves the producers it forgets before their segments go.**
/// Once the segment that held both batches is removed, only the forgotten
/// file refuses their re-send, after a reopen too.
#[tokio::test]
async fn a_purge_keeps_refusing_the_producers_it_removes() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    two_batches(&store).await;
    put(&store, 3, 40).await;
    store.trim_before(Index::new(40)).await.expect("purge");
    assert!(store.base_offset() > 4, "the batches' segment is gone");
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Retired);
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Retired);
}

/// **A reset past the log keeps refusing the producers below it.**
#[tokio::test]
async fn a_reset_keeps_refusing_the_producers_below_it() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    two_batches(&store).await;
    store
        .reset_to(Index::new(100), 100, false)
        .await
        .expect("reset");
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Retired);
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Retired);
    assert_eq!(store.tail_index_now(), Index::new(100));
}

/// **A snapshot's carried producers are refused by a copy that installs
/// it.**
#[tokio::test]
async fn an_installed_snapshot_carries_its_forgotten_producers() {
    let leader_dir = tempdir().expect("dir");
    let leader = open_store(leader_dir.path(), FsyncMode::OnCommit);
    two_batches(&leader).await;
    let forgotten = leader.forgotten_producers_from(5).await.expect("forgotten");

    let dir = tempdir().expect("dir");
    let copy = open_store(dir.path(), FsyncMode::OnCommit);
    copy.remember_forgotten_producers(5, forgotten.clone())
        .await
        .expect("remember");
    copy.reset_to(Index::new(5), 5, false).await.expect("reset");
    assert_eq!(copy.producer_sequence(9, 1), ProducerSequence::Retired);
    assert_eq!(
        copy.forgotten_producers_from(5).await.expect("forgotten"),
        forgotten
    );
}

/// **A purge and a reopen prune the producer table at the oldest offset.**
/// Indexes run ten ahead of offsets here, and batch 1 sits at offsets 40
/// and 41 in the segment the purge keeps. Pruned at that segment's first
/// index, which is past 40, the table would forget a batch whose records it
/// still holds.
#[tokio::test]
async fn the_producer_table_is_pruned_at_the_oldest_offset() {
    let blank = |count| {
        (0..count)
            .map(|_| AppendRecord {
                payload: bytes::Bytes::from_static(b"x"),
                timestamp_micros: 0,
                mark: RecordMark::None,
                publisher: None,
                headers: None,
            })
            .collect::<Vec<_>>()
    };
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    store
        .reset_to_at_for_tests(Index::new(10), 0)
        .await
        .expect("reset");
    store
        .append_for_tests(Index::new(10), blank(40), 1)
        .await
        .expect("below");
    store
        .append_for_tests(Index::new(50), vec![batch_entry(1, &["c", "d"])], 1)
        .await
        .expect("batch");
    store
        .append_for_tests(Index::new(51), blank(20), 1)
        .await
        .expect("above");
    let before = answers(&store);
    assert!(matches!(
        before[1],
        ProducerSequence::Held {
            first: 40,
            last: 41,
            ..
        }
    ));
    store.trim_before(Index::new(50)).await.expect("purge");
    let (index, offset) = (RaftStore::base_index(&store), store.base_offset());
    assert!(
        offset <= 40 && index > Index::new(40),
        "the kept segment starts at index {index}, offset {offset}"
    );
    assert_eq!(answers(&store), before, "after the purge");
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(answers(&store), before, "after a reopen");
    store.close().await.expect("close");
}

/// **Past the marker an append numbers each record at its entry's base
/// offset.** The marker and a trim there take no offset, so a batch
/// written in the same append right after the trim starts at offset 2, as
/// an open reads it.
#[tokio::test]
async fn a_batch_after_a_trim_past_the_marker_is_held_at_its_offsets() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    put(&store, 0, 2).await;
    let rule = AppendRecord {
        payload: bytes::Bytes::new(),
        timestamp_micros: 0,
        mark: RecordMark::OffsetRule,
        publisher: None,
        headers: None,
    };
    let trim = AppendRecord {
        mark: RecordMark::Trim { floor: 0 },
        ..rule.clone()
    };
    write(&store, 2, vec![rule]).await;
    write(&store, 3, vec![trim, batch_entry(0, &["a", "b"])]).await;
    let held = |store: &FrameStore| match store.producer_sequence(9, 0) {
        ProducerSequence::Held { first, last, .. } => (first, last),
        other => panic!("batch 0 not held: {other:?}"),
    };
    assert_eq!(held(&store), (2, 3));
    store.close().await.expect("close");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(held(&store), (2, 3));
}

/// **The producers a copy must refuse are read up to its base offset, not
/// its base index.** Indexes run ten ahead of offsets here, so batch 1, at
/// offsets 2 and 3, sits at an index past the copy's base of 5.
#[tokio::test]
async fn forgotten_producers_are_read_up_to_an_offset() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    store
        .reset_to_at_for_tests(Index::new(10), 0)
        .await
        .expect("reset");
    write(&store, 10, vec![batch_entry(0, &["a", "b"])]).await;
    write(&store, 11, vec![batch_entry(1, &["c", "d"])]).await;
    put(&store, 12, 1).await;
    let forgotten = store.forgotten_producers_from(5).await.expect("forgotten");
    assert_eq!(forgotten.sequence(9), Some(1));
}

/// **A producer's batch entry is held whole from its append**, at the
/// offsets its records take, with the digest a re-send is checked against,
/// and an open reads the same back from its frame. Its records go in as
/// the batch's opening record and the records that continue it, so the
/// table needs no rule of its own for them.
#[tokio::test]
async fn a_batch_entry_is_held_whole_and_survives_a_reopen() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    write(&store, 0, vec![batch_entry(0, &["a", "b", "c"])]).await;
    write(&store, 1, vec![batch_entry(1, &["d", "e"])]).await;
    let digest = |payloads: &[&str]| {
        crate::log::PayloadDigest::of(
            payloads
                .iter()
                .map(|p| bytes::Bytes::copy_from_slice(p.as_bytes()))
                .collect::<Vec<_>>(),
        )
    };
    let check = |store: &FrameStore| {
        assert_eq!(
            store.producer_sequence(9, 0),
            ProducerSequence::Held {
                first: 0,
                last: 2,
                digest: Some(digest(&["a", "b", "c"])),
            }
        );
        assert_eq!(
            store.producer_sequence(9, 1),
            ProducerSequence::Held {
                first: 3,
                last: 4,
                digest: Some(digest(&["d", "e"])),
            }
        );
        assert_eq!(store.producer_sequence(9, 2), ProducerSequence::Next);
    };
    check(&store);
    store.close().await.expect("close");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    check(&store);
    store.close().await.expect("close");
}

/// **A sealed frame log seals its forgotten-producers file.** The purge
/// writes it under the keyring and a reopen under the same keyring reads it.
#[tokio::test]
async fn a_sealed_log_seals_the_producers_a_purge_forgets() {
    let tenant = felix_keys::HybridPrivateKey::generate().expect("tenant key");
    let keys = crate::raft_log::frame_log::SegmentKeys::new(
        crate::encryption::Keyring::create(b"t", tenant.public_key(), 0)
            .expect("keyring")
            .1,
    );
    let open = |dir: &Path| {
        let mut config = frame_config(FsyncMode::OnCommit);
        config.frames.keys = Some(keys.clone());
        let store = FrameStore::open(dir, "t/ns/raft/0", config).expect("open");
        store.set_ceiling_wait_for_tests(BOUND);
        store
    };
    let dir = tempdir().expect("dir");
    let store = open(dir.path());
    two_batches(&store).await;
    put(&store, 3, 40).await;
    store.trim_before(Index::new(40)).await.expect("purge");
    assert!(store.base_offset() > 4, "the batches' segment is gone");
    store.close().await.expect("close");

    let name = crate::disk_log::forgotten_file_name();
    let bytes = std::fs::read(dir.path().join(name)).expect("the forgotten file");
    assert!(crate::encryption::FileSeal::is_sealed(&bytes));

    let store = open(dir.path());
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Retired);
}
