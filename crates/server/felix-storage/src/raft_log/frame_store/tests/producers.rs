//! The producer table of a frame log: what an open, a truncation, a purge
//! and a reset leave of it.

use super::*;
use crate::log::Index;
use crate::log::{BatchPiece, ProducerBatch};

/// The record at `position` of producer 9's batch `sequence` of `len`,
/// marked as a Raft log marks it.
fn piece(sequence: u64, position: u32, len: u32, payload: &'static str) -> AppendRecord {
    let mark = match position {
        0 => RecordMark::Opens(ProducerBatch {
            producer_id: 9,
            sequence,
            len,
        }),
        _ => RecordMark::Piece(BatchPiece {
            producer_id: 9,
            sequence,
            position,
            len,
        }),
    };
    AppendRecord {
        payload: bytes::Bytes::from_static(payload.as_bytes()),
        timestamp_micros: 0,
        mark,
        publisher: None,
        headers: None,
    }
}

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

/// Batch 0 whole at 0..=1, batch 1 cut after two of its three records by an
/// unmarked one at 4.
async fn held_and_cut(store: &FrameStore) {
    write(store, 0, vec![piece(0, 0, 2, "a"), piece(0, 1, 2, "b")]).await;
    write(store, 2, vec![piece(1, 0, 3, "c"), piece(1, 1, 3, "d")]).await;
    put(store, 4, 1).await;
}

fn answers(store: &FrameStore) -> Vec<(ProducerSequence, Option<UnfinishedBatch>)> {
    (0..3)
        .map(|sequence| {
            (
                store.producer_sequence(9, sequence),
                store.producer_unfinished(9, sequence),
            )
        })
        .collect()
}

/// **An open rebuilds the table from the frames.** A whole batch is held,
/// a cut one stays unfinished, and what a copy starting past them must
/// refuse is the same before and after.
#[tokio::test]
async fn the_producer_table_survives_a_reopen() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    held_and_cut(&store).await;
    let before = answers(&store);
    assert!(matches!(
        before[0].0,
        ProducerSequence::Held {
            first: 0,
            last: 1,
            ..
        }
    ));
    assert!(matches!(
        before[1].1,
        Some(UnfinishedBatch {
            held: 2,
            len: 3,
            ..
        })
    ));
    let cuts = store.forgotten_cuts_from(5).await.expect("cuts");
    assert_eq!(cuts.sequence(9), Some(1));
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(answers(&store), before);
    assert_eq!(store.forgotten_cuts_from(5).await.expect("cuts"), cuts);
}

/// **The scan for forgotten cuts runs by offset.** With entries 10..=12
/// at offsets 4..=6, a copy starting at offset 7 still has to refuse the
/// batch cut at 6; read as an index, the oldest entry is already past 7.
#[tokio::test]
async fn forgotten_cuts_are_read_up_to_an_offset_behind_the_indexes() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    store
        .reset_to(Index::new(10), 4, false)
        .await
        .expect("reset");
    write(&store, 10, vec![piece(1, 0, 3, "c"), piece(1, 1, 3, "d")]).await;
    put(&store, 12, 1).await;
    let cuts = store.forgotten_cuts_from(7).await.expect("cuts");
    assert_eq!(cuts.sequence(9), Some(1));
}

/// **A truncation reads the table again.** Cutting off the record that cut
/// batch 1 leaves it open, with its next record due at the tail.
#[tokio::test]
async fn a_truncation_reopens_the_batch_it_uncut() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    held_and_cut(&store).await;
    store.truncate(Index::new(4)).await.expect("truncate");
    assert!(
        matches!(
            store.producer_sequence(9, 1),
            ProducerSequence::Partial {
                first: 2,
                held: 2,
                ..
            }
        ),
        "{:?}",
        store.producer_sequence(9, 1)
    );
}

/// **A purge saves the cut batches it forgets before their segments go.**
/// Once the segment that held batch 1 is removed, only the forgotten file
/// refuses its re-send, after a reopen too.
#[tokio::test]
async fn a_purge_keeps_refusing_the_cut_batches_it_removes() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    held_and_cut(&store).await;
    put(&store, 5, 40).await;
    assert!(store.producer_unfinished(9, 1).is_some());
    store.trim_before(Index::new(40)).await.expect("purge");
    assert!(store.base_offset() > 4, "the batch's segment is gone");
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Expired);
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Expired);
}

/// **A reset past the log keeps refusing the cut batches below it.**
#[tokio::test]
async fn a_reset_keeps_refusing_the_cut_batches_below_it() {
    let dir = tempdir().expect("dir");
    let store = open_store(dir.path(), FsyncMode::OnCommit);
    held_and_cut(&store).await;
    store
        .reset_to(Index::new(100), 100, false)
        .await
        .expect("reset");
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Expired);
    store.close().await.expect("close");

    let store = open_store(dir.path(), FsyncMode::OnCommit);
    assert_eq!(store.producer_sequence(9, 1), ProducerSequence::Expired);
    assert_eq!(store.tail_index_now(), Index::new(100));
}

/// **A snapshot's carried cuts are refused by a copy that installs it.**
#[tokio::test]
async fn an_installed_snapshot_carries_its_cuts() {
    let leader_dir = tempdir().expect("dir");
    let leader = open_store(leader_dir.path(), FsyncMode::OnCommit);
    held_and_cut(&leader).await;
    let cuts = leader.forgotten_cuts_from(5).await.expect("cuts");

    let dir = tempdir().expect("dir");
    let copy = open_store(dir.path(), FsyncMode::OnCommit);
    copy.remember_forgotten_cuts(5, cuts.clone())
        .await
        .expect("remember");
    copy.reset_to(Index::new(5), 5, false).await.expect("reset");
    assert_eq!(copy.producer_sequence(9, 1), ProducerSequence::Expired);
    assert_eq!(copy.forgotten_cuts_from(5).await.expect("cuts"), cuts);
}

/// **A purge and a reopen prune the producer table at the oldest offset.**
/// Indexes run ten ahead of offsets here, and batch 1, cut, sits at
/// offsets 40 and 41 in the segment the purge keeps. Pruned at that
/// segment's first index, which is past 40, the table would set aside as
/// forgotten a batch whose records it still holds.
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
    let batch = vec![piece(1, 0, 3, "c"), piece(1, 1, 3, "d")];
    store
        .append_for_tests(Index::new(50), batch, 1)
        .await
        .expect("batch");
    store
        .append_for_tests(Index::new(52), blank(20), 1)
        .await
        .expect("above");
    let before = answers(&store);
    assert!(before[1].1.is_some());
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
