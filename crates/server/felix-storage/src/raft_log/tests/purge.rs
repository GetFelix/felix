//! Purge and the purged id.

use openraft::storage::RaftLogStorage;

use super::machine::Machine;
use super::writes::{append, append_flushed};
use super::*;
use crate::raft_log::{SnapshotId, StoredSnapshot};

/// Thirty entries: a blank at 0, commands of term 1 up to 19, then term 2.
fn thirty() -> Vec<TestEntry> {
    let mut entries = vec![blank(1, 0)];
    entries.extend((1..20).map(|index| normal(1, index, &format!("command-{index}"))));
    entries.push(blank(2, 20));
    entries.extend((21..30).map(|index| normal(2, index, &format!("command-{index}"))));
    entries
}

async fn state<S: crate::raft_log::RaftStore>(
    raft: &RaftLog<Types, Codec, S>,
) -> (Option<LogIdOf<Types>>, Option<LogIdOf<Types>>) {
    let state = raft.log_state().await.expect("state");
    (state.last_purged_log_id, state.last_log_id)
}

/// A purge drops entries up to the id it is given and no further, whole
/// segments at a time, and the id outlives a reopen. Records left below it
/// in a segment that also holds later entries are not entries any more.
#[tokio::test]
async fn a_purge_drops_entries_through_its_id() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries = thirty();
    append_flushed(&mut raft, &entries).await;
    let segments = raft.disk_log().segments().len();

    raft.purge(log_id(1, 10)).await.expect("purge");
    raft.drain_flushes().await.expect("the removal");
    assert!(raft.disk_log().segments().len() < segments, "nothing went");
    assert!(
        raft.disk_log().base_offset() < 11,
        "the purge should end inside a segment for this to prove much"
    );
    assert_eq!(all(&raft).await.expect("read"), entries[11..]);
    assert_eq!(
        raft.reader()
            .try_get_log_entries(5..15)
            .await
            .expect("read"),
        entries[11..15]
    );
    assert_eq!(
        state(&raft).await,
        (Some(log_id(1, 10)), Some(log_id(2, 29)))
    );

    // At or below the purged id: nothing to do, whatever term is named.
    raft.purge(log_id(1, 4)).await.expect("purge");
    raft.purge(log_id(1, 10)).await.expect("purge");
    assert_eq!(state(&raft).await.0, Some(log_id(1, 10)));

    raft.disk_log().close().await.expect("close");
    drop(raft);
    let mut raft = open(&dir);
    assert_eq!(all(&raft).await.expect("read"), entries[11..]);
    assert_eq!(
        state(&raft).await,
        (Some(log_id(1, 10)), Some(log_id(2, 29)))
    );
    let next = normal(2, 30, "next");
    append_flushed(&mut raft, std::slice::from_ref(&next)).await;
    assert_eq!(all(&raft).await.expect("read").last(), Some(&next));
}

/// A purge names an entry. Another term's entry at that index is refused,
/// with nothing purged.
#[tokio::test]
async fn a_purge_of_another_terms_entry_is_refused() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries = thirty();
    append_flushed(&mut raft, &entries).await;
    let err = raft
        .purge(log_id(2, 10))
        .await
        .expect_err("term 1 is there");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    assert_eq!(state(&raft).await, (None, Some(log_id(2, 29))));
    assert_eq!(all(&raft).await.expect("read"), entries);
}

/// openraft purges past the log's end at startup, when the state machine
/// is ahead of the log. The log is then empty and starts right after the
/// id: its last id is the purged id, the next append must follow it, and a
/// reopen before that append changes nothing.
#[tokio::test]
async fn a_purge_past_the_end_restarts_the_log_after_its_id() {
    for reopen in [false, true] {
        let dir = tempdir().expect("dir");
        let mut raft = open(&dir);
        append_flushed(&mut raft, &thirty()[..12]).await;
        raft.purge(log_id(3, 40)).await.expect("purge");
        if reopen {
            raft.disk_log().close().await.expect("close");
            drop(raft);
            raft = open(&dir);
        }
        assert_eq!(
            state(&raft).await,
            (Some(log_id(3, 40)), Some(log_id(3, 40))),
            "reopen {reopen}"
        );
        assert_eq!(all(&raft).await.expect("read"), []);
        assert_eq!(
            raft.read_committed().await.expect("committed"),
            Some(log_id(3, 40))
        );

        append(&mut raft, &[normal(3, 45, "a hole")])
            .await
            .map(drop)
            .expect_err("not right after the purged id");
        let next = [normal(3, 41, "next"), normal(4, 42, "after")];
        append_flushed(&mut raft, &next).await;
        assert_eq!(all(&raft).await.expect("read"), next);
        assert_eq!(
            state(&raft).await,
            (Some(log_id(3, 40)), Some(log_id(4, 42)))
        );
    }
}

/// The purge of exactly the last entry also empties the log.
#[tokio::test]
async fn a_purge_of_the_last_entry_empties_the_log() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    append_flushed(&mut raft, &thirty()).await;
    raft.purge(log_id(2, 29)).await.expect("purge");
    assert_eq!(
        state(&raft).await,
        (Some(log_id(2, 29)), Some(log_id(2, 29)))
    );
    assert_eq!(all(&raft).await.expect("read"), []);
    let next = normal(2, 30, "next");
    append_flushed(&mut raft, std::slice::from_ref(&next)).await;
    assert_eq!(all(&raft).await.expect("read"), [next]);
}

/// Only committed entries are purged, so the committed id never reads back
/// below the purged id, whether none was saved or an older one.
#[tokio::test]
async fn the_committed_id_is_never_below_the_purged_id() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    append_flushed(&mut raft, &thirty()).await;
    raft.purge(log_id(1, 6)).await.expect("purge");
    assert_eq!(
        raft.read_committed().await.expect("committed"),
        Some(log_id(1, 6))
    );
    raft.save_committed(Some(log_id(1, 8))).await.expect("save");
    raft.purge(log_id(1, 12)).await.expect("purge");
    assert_eq!(
        raft.read_committed().await.expect("committed"),
        Some(log_id(1, 12))
    );
    raft.save_committed(Some(log_id(2, 25)))
        .await
        .expect("save");
    assert_eq!(
        raft.read_committed().await.expect("committed"),
        Some(log_id(2, 25))
    );
}

/// A truncation never reaches below the purged id. Naming the purged id
/// itself cuts every entry; an id below it, or below the base of a log
/// that purged nothing, is refused instead of moving the log's start down.
#[tokio::test]
async fn a_truncation_stops_at_the_purged_id() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries = thirty();
    append_flushed(&mut raft, &entries).await;
    raft.purge(log_id(1, 10)).await.expect("purge");

    raft.truncate_after(Some(log_id(1, 4)))
        .await
        .expect_err("below the purged id");
    raft.truncate_after(Some(log_id(2, 10)))
        .await
        .expect_err("the purged id is of term 1");
    assert_eq!(all(&raft).await.expect("read"), entries[11..]);

    raft.truncate_after(Some(log_id(1, 10))).await.expect("cut");
    assert_eq!(
        state(&raft).await,
        (Some(log_id(1, 10)), Some(log_id(1, 10)))
    );
    raft.truncate_after(None).await.expect("nothing to cut");
    let next = normal(5, 11, "next");
    append_flushed(&mut raft, std::slice::from_ref(&next)).await;
    assert_eq!(all(&raft).await.expect("read"), [next]);

    // A log that starts past zero and purged nothing.
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let late = [normal(1, 7, "a"), normal(1, 8, "b")];
    append_flushed(&mut raft, &late).await;
    raft.truncate_after(Some(log_id(1, 3)))
        .await
        .expect_err("below the log");
    assert_eq!(raft.disk_log().base_offset(), 7);
    assert_eq!(all(&raft).await.expect("read"), late);
}

/// A purge more than one below the base of a log that purged nothing would
/// record a purged id with missing entries between it and the first one.
#[tokio::test]
async fn a_purge_below_the_base_is_refused() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let late = [normal(1, 7, "a"), normal(1, 8, "b")];
    append_flushed(&mut raft, &late).await;
    let err = raft
        .purge(log_id(1, 3))
        .await
        .expect_err("entries 4 to 6 are missing");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
    assert_eq!(state(&raft).await.0, None);
    assert_eq!(all(&raft).await.expect("read"), late);
    // Right below the base nothing is missing.
    raft.purge(log_id(1, 6)).await.expect("purge");
    assert_eq!(state(&raft).await.0, Some(log_id(1, 6)));
}

/// Under `purge_within`, a purge stops at the stored snapshot, and a log
/// already purged past its snapshot is refused.
#[tokio::test]
async fn a_purge_stays_within_the_stored_snapshot() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    append_flushed(&mut raft, &thirty()).await;
    let machine = Machine::open(dir.path());
    raft.purge_within(&machine.snapshots).expect("no purge yet");
    raft.purge(log_id(1, 5))
        .await
        .expect_err("no snapshot covers it");
    assert_eq!(state(&raft).await.0, None);

    let snapshot = |index| StoredSnapshot {
        last: Some(SnapshotId { term: 1, index }),
        meta: Bytes::new(),
        data: Bytes::from_static(b"state"),
    };
    assert!(
        machine
            .snapshots
            .install(snapshot(8))
            .await
            .expect("install")
    );
    raft.purge(log_id(1, 9)).await.expect_err("one past it");
    raft.purge(log_id(1, 8)).await.expect("covered");
    assert_eq!(state(&raft).await.0, Some(log_id(1, 8)));
    raft.disk_log().close().await.expect("close");
    drop(raft);

    // The same log beside a snapshot that covers less than was purged.
    let behind = tempdir().expect("dir");
    let machine = Machine::open(behind.path());
    assert!(
        machine
            .snapshots
            .install(snapshot(3))
            .await
            .expect("install")
    );
    let raft = open(&dir);
    let err = raft
        .purge_within(&machine.snapshots)
        .expect_err("purged past it");
    assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{err}");
}

/// A purge between two pages of a read restarts the read above the purged
/// id instead of failing it or returning a range with a hole.
#[tokio::test]
async fn a_paged_read_restarts_when_entries_are_purged_under_it() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries = thirty();
    append_flushed(&mut raft, &entries).await;

    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
    let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
    *raft.shared.pause_after_page.lock() = Some((reached_tx, resume_rx));
    let mut reader = raft.reader();
    let read = tokio::spawn(async move { reader.try_get_log_entries(3..25).await });
    reached_rx.await.expect("the first page");
    raft.purge(log_id(1, 15)).await.expect("purge");
    resume_tx.send(()).expect("resume");
    assert_eq!(read.await.expect("join").expect("read"), entries[16..25]);
}

/// A purge returns with its removal still to run: the log starts after the
/// id at once, a read of the range below it returns nothing purged while
/// the segments are still on disk, and a read paused across the purge
/// restarts above it. The removal then runs and changes no read (#3263).
#[tokio::test]
async fn a_read_over_a_purge_whose_removal_is_held_returns_nothing_purged() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries = thirty();
    append_flushed(&mut raft, &entries).await;
    let segments = raft.disk_log().segments().len();
    let log = raft.disk_log().clone();
    let removal = log.hold_head_trims().await;

    let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
    let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
    *raft.shared.pause_after_page.lock() = Some((reached_tx, resume_rx));
    let mut paused = raft.reader();
    let read = tokio::spawn(async move { paused.try_get_log_entries(3..25).await });
    reached_rx.await.expect("the first page");
    tokio::time::timeout(std::time::Duration::from_secs(5), raft.purge(log_id(1, 15)))
        .await
        .expect("the purge waits on no removal")
        .expect("purge");
    assert_eq!(
        raft.disk_log().segments().len(),
        segments,
        "removed already"
    );
    resume_tx.send(()).expect("resume");
    assert_eq!(read.await.expect("join").expect("read"), entries[16..25]);
    let below = raft
        .reader()
        .try_get_log_entries(0..25)
        .await
        .expect("read");
    assert_eq!(below, entries[16..25]);

    drop(removal);
    raft.drain_flushes().await.expect("drain");
    assert!(raft.disk_log().segments().len() < segments, "nothing went");
    assert_eq!(all(&raft).await.expect("read"), entries[16..]);
}

/// A committed trim hides the entries below its floor but deletes none of
/// them: only a purge may delete a Raft log's entries, so openraft never
/// reads a log that starts above what it purged.
#[tokio::test]
async fn a_trim_entry_deletes_no_segment() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let mut entries = thirty();
    entries.push(normal(2, 30, "trim:25"));
    let flushed = append(&mut raft, &entries).await.expect("append");
    flushed.await.expect("flush");
    raft.save_committed(Some(log_id(2, 30)))
        .await
        .expect("commit");
    let log = raft.disk_log().clone();
    assert_eq!(log.readable_base(), 25);
    log.enforce_retention_now().await.expect("retention");
    assert_eq!(log.base_offset(), 0, "no segment is deleted");
    assert_eq!(all(&raft).await.expect("read"), entries);
}

/// One append larger than a segment is written a segment's worth at a
/// time, not as one oversized segment, and its callback still covers all
/// of it.
#[tokio::test]
async fn a_large_append_is_spread_over_segments() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let entries = thirty();
    let flushed = append(&mut raft, &entries).await.expect("append");
    flushed.await.expect("flush");
    let segments = raft.disk_log().segments();
    assert!(segments.len() > 4, "{} segments", segments.len());
    assert_eq!(all(&raft).await.expect("read"), entries);
    raft.disk_log().close().await.expect("close");
    drop(raft);
    assert_eq!(all(&open(&dir)).await.expect("read"), entries);
}

/// The purged id is on disk before a purge deletes anything. A purge that
/// got no further reads as done at the next open: the log starts after the
/// id, whether the id is inside the log or past its end.
#[tokio::test]
async fn a_purge_that_only_wrote_its_id_reads_as_done() {
    use crate::raft_log::purged::{self, Purged};

    for (purged, kept) in [(log_id(1, 5), 6..12), (log_id(3, 40), 12..12)] {
        let dir = tempdir().expect("dir");
        let mut raft = open(&dir);
        let entries = &thirty()[..12];
        append_flushed(&mut raft, entries).await;
        raft.disk_log().close().await.expect("close");
        drop(raft);
        let id = Purged {
            switched: false,
            index: purged.index,
            generation: **purged.committed_leader_id() + 1,
            end: None,
        };
        purged::store(dir.path(), &id).expect("store");

        let mut raft = open(&dir);
        assert_eq!(raft.disk_log().base_offset(), 0, "nothing was deleted");
        assert_eq!(all(&raft).await.expect("read"), entries[kept.clone()]);
        assert_eq!(
            raft.reader()
                .try_get_log_entries(3..100)
                .await
                .expect("read"),
            entries[kept.clone()]
        );
        let last = entries[kept].last().map_or(purged, |entry| entry.log_id);
        assert_eq!(state(&raft).await, (Some(purged), Some(last)));

        let next = normal(4, last.index + 1, "next");
        append_flushed(&mut raft, std::slice::from_ref(&next)).await;
        assert_eq!(all(&raft).await.expect("read").last(), Some(&next));
        assert_eq!(state(&raft).await.0, Some(purged));
    }
}

/// The first-index reader follows the purge as readers see it, live.
#[tokio::test]
async fn the_first_index_reader_follows_a_purge() {
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    let first = raft.first_index_reader();
    append_flushed(&mut raft, &thirty()[..12]).await;
    assert_eq!(first(), 0);
    raft.purge(log_id(3, 40)).await.expect("purge");
    assert_eq!(first(), 41);
}

/// A re-formed voter keeps its base, gets a purged id at the gap's end, and
/// its first append lands past the gap. Every record of the base stays
/// readable below the gap, across a reopen. The epoch's first append over a
/// log whose tail is not the base's end is refused, the log untouched: no
/// snapshot below the first index carries a stream's base. One whose tail is
/// the base's end but whose append is past the epoch's first index starts
/// afresh, as after any purge past its end: a snapshot installed past the
/// gap came first.
#[tokio::test]
async fn a_re_formed_voters_base_stays_below_the_gap() {
    use crate::raft_copy::epoch_file::{self, EpochBase, EpochFile, EpochLogId};
    use crate::raft_log::purged::{self, Purged};

    let first = 12 + (1 << 40);
    for (base_end, first_index, keeps) in [
        (12, first, Some(true)),
        (11, first, None),
        (12, 12 + (1 << 20), Some(false)),
    ] {
        let dir = tempdir().expect("dir");
        let mut raft = open_frames(&dir);
        append_flushed(&mut raft, &thirty()[..12]).await;
        raft.frame_store().close().await.expect("close");
        drop(raft);
        let base = EpochBase {
            base_last: Some(EpochLogId {
                index: base_end - 1,
                epoch: 0,
                term: 1,
            }),
            first_index,
        };
        epoch_file::store(
            dir.path(),
            &EpochFile {
                incarnation: 1,
                bases: vec![base],
            },
        )
        .expect("epoch");
        purged::store(
            dir.path(),
            &Purged {
                switched: false,
                index: first - 1,
                generation: 2,
                end: None,
            },
        )
        .expect("purged");

        let mut raft = open_frames(&dir);
        let next = normal(3, first, "next");
        let Some(keeps) = keeps else {
            let refused = super::writes::append(&mut raft, std::slice::from_ref(&next)).await;
            assert!(refused.is_err(), "base end {base_end}: appended");
            raft.frame_store().close().await.expect("close");
            drop(raft);
            let raft = open_frames(&dir);
            assert_eq!(raft.frame_store().base_offset(), 0);
            assert_eq!(raft.frame_store().tail_offset().await.expect("tail"), 12);
            continue;
        };
        append_flushed(&mut raft, std::slice::from_ref(&next)).await;
        assert_eq!(all(&raft).await.expect("read"), std::slice::from_ref(&next));
        raft.frame_store().close().await.expect("close");
        drop(raft);

        let raft = open_frames(&dir);
        // Paged, as a reader steps over the gap.
        let mut offsets: Vec<Offset> = Vec::new();
        loop {
            let start = offsets
                .last()
                .map_or(raft.frame_store().base_offset(), |last| last + 1);
            let page = raft
                .frame_store()
                .read_range(ReadRange {
                    start,
                    max_bytes: usize::MAX,
                })
                .await
                .expect("read")
                .records;
            if page.is_empty() {
                break;
            }
            offsets.extend(page.iter().map(|record| record.offset));
        }
        let mut expected: Vec<Offset> = if keeps { (0..12).collect() } else { vec![] };
        expected.push(first);
        assert_eq!(
            offsets, expected,
            "base end {base_end}, first index {first_index}"
        );
        assert_eq!(all(&raft).await.expect("read"), [next]);
    }
}

/// A learner that pulled a re-formed group's base and then installs the
/// snapshot at the gap's end is asked by openraft to purge through the gap's
/// end. That keeps the base below the purged id, as a re-formed voter holds
/// it, instead of emptying the log; any other purge past the end still does.
#[tokio::test]
async fn a_purge_at_the_gap_end_keeps_the_base_below_it() {
    use crate::raft_copy::epoch_file::{self, EpochBase, EpochFile, EpochLogId};

    let first = 12 + (1 << 40);
    for (first_index, keeps) in [(first, true), (first + 1, false)] {
        let dir = tempdir().expect("dir");
        let mut raft = open_frames(&dir);
        append_flushed(&mut raft, &thirty()[..12]).await;
        let base = EpochBase {
            base_last: Some(EpochLogId {
                index: 11,
                epoch: 0,
                term: 1,
            }),
            first_index,
        };
        epoch_file::store(
            dir.path(),
            &EpochFile {
                incarnation: 1,
                bases: vec![base],
            },
        )
        .expect("epoch");
        raft.purge(log_id(2, first - 1)).await.expect("purge");
        assert_eq!(
            state(&raft).await,
            (Some(log_id(2, first - 1)), Some(log_id(2, first - 1)))
        );
        assert_eq!(all(&raft).await.expect("read"), []);
        let held =
            raft.frame_store().base_offset()..raft.frame_store().tail_offset().await.expect("tail");
        assert_eq!(held, if keeps { 0..12 } else { first..first });
        if !keeps {
            continue;
        }
        let next = normal(3, first, "next");
        append_flushed(&mut raft, std::slice::from_ref(&next)).await;
        raft.frame_store().close().await.expect("close");
        drop(raft);
        let raft = open_frames(&dir);
        let mut offsets: Vec<Offset> = Vec::new();
        loop {
            let start = offsets.last().map_or(0, |last| last + 1);
            let page = raft
                .frame_store()
                .read_range(ReadRange {
                    start,
                    max_bytes: usize::MAX,
                })
                .await
                .expect("read")
                .records;
            if page.is_empty() {
                break;
            }
            offsets.extend(page.iter().map(|record| record.offset));
        }
        let mut expected: Vec<Offset> = (0..12).collect();
        expected.push(first);
        assert_eq!(offsets, expected, "the base survives a reopen");
        assert_eq!(all(&raft).await.expect("read"), [next]);
    }
}

/// An adopted base is hidden from openraft, across restarts, until the
/// install's purge at the gap's end: the log shows no entry and no purged
/// id, a truncation keeps the base, and an append or a purge into it is
/// refused. The base reads stay open, and once the purge lands the log
/// looks as a re-formed voter's does.
#[tokio::test]
async fn an_adopted_base_is_hidden_until_the_gap_purge() {
    use crate::raft_copy::epoch_file::{self, EpochBase, EpochFile, EpochLogId};

    let first = 12 + (1 << 40);
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(&mut raft, &thirty()[..12]).await;
    epoch_file::store(
        dir.path(),
        &EpochFile {
            incarnation: 1,
            bases: vec![EpochBase {
                base_last: Some(EpochLogId {
                    index: 11,
                    epoch: 0,
                    term: 1,
                }),
                first_index: first,
            }],
        },
    )
    .expect("epoch");
    raft.frame_store().close().await.expect("close");
    drop(raft);
    crate::raft_log::adopted::store(dir.path()).expect("mark");

    // Each open is a restart between the adoption and the install.
    for _ in 0..2 {
        let mut raft = open_frames(&dir);
        assert_eq!(state(&raft).await, (None, None));
        assert_eq!(all(&raft).await.expect("read"), []);
        assert_eq!(raft.read_committed().await.expect("committed"), None);
        assert_eq!(base_page(&raft).await, thirty()[11..12]);
        raft.truncate_after(None).await.expect("truncate");
        assert_eq!(raft.frame_store().tail_offset().await.expect("tail"), 12);
        assert!(append(&mut raft, &[normal(1, 12, "over")]).await.is_err());
        assert!(raft.purge(log_id(1, 5)).await.is_err());
        raft.frame_store().close().await.expect("close");
    }

    let mut raft = open_frames(&dir);
    raft.purge(log_id(2, first - 1)).await.expect("purge");
    assert!(!crate::raft_log::adopted::held(dir.path()).expect("mark"));
    assert_eq!(
        state(&raft).await,
        (Some(log_id(2, first - 1)), Some(log_id(2, first - 1)))
    );
    let next = normal(3, first, "next");
    append_flushed(&mut raft, std::slice::from_ref(&next)).await;
    raft.frame_store().close().await.expect("close");
    drop(raft);
    let raft = open_frames(&dir);
    assert_eq!(all(&raft).await.expect("read"), [next]);
    assert_eq!(base_page(&raft).await, thirty()[11..12]);
}

/// The base's last entry, as the gap snapshot's install looks for it.
async fn base_page(raft: &RaftLog<Types, Codec, FrameStore>) -> Vec<TestEntry> {
    raft.reader().base_page(11, 13).await.expect("base")
}

/// A call that outlasts the threshold is warned about; one under it, and
/// any call before a threshold is set, is not.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_longer_than_the_threshold_is_warned_about() {
    let warned = |raft: &RaftLog<Types, Codec>| raft.shared.slow.warned.lock().is_some();
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    append_flushed(&mut raft, &thirty()).await;
    assert!(!warned(&raft), "warned with no threshold");
    raft.warn_slow_calls(std::time::Duration::from_secs(60));
    raft.purge(log_id(1, 10)).await.expect("purge");
    assert!(!warned(&raft), "warned under the threshold");

    // A purge to the end drains the flushes, and its sync waits behind a
    // held one.
    let dir = tempdir().expect("dir");
    let mut raft = open(&dir);
    raft.warn_slow_calls(std::time::Duration::from_millis(20));
    append_flushed(&mut raft, &thirty()).await;
    let log = raft.disk_log().clone();
    let flushes = log.hold_flushes().await;
    let mut purging = raft.clone();
    let purge = tokio::spawn(async move { purging.purge(log_id(2, 29)).await });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    drop(flushes);
    purge.await.expect("join").expect("purge");
    assert!(warned(&raft), "a 100 ms purge was not warned about");
}

/// Reads a test snapshot's end: its data is the end as 8 bytes.
fn test_end(data: &[u8]) -> Option<crate::raft_log::CarriedEnd> {
    Some(crate::raft_log::CarriedEnd {
        end: u64::from_be_bytes(data.get(..8)?.try_into().ok()?),
        switched: data.get(8) == Some(&1),
    })
}

/// A snapshot of `index` in term 3 whose last entry ends at `end`.
fn ending_snapshot(index: u64, end: u64) -> StoredSnapshot {
    StoredSnapshot {
        last: Some(SnapshotId { term: 3, index }),
        meta: Bytes::new(),
        data: Bytes::copy_from_slice(&end.to_be_bytes()),
    }
}

/// A snapshot whose data says where its last entry ends: a purge through
/// that entry past the log's end restarts the log at that offset, not at
/// the index after it, and the purged id keeps it, so an open that finds
/// the restart undone restarts there too.
#[tokio::test]
async fn a_purge_past_the_end_restarts_where_the_snapshot_ends() {
    use crate::raft_log::purged::{self, Purged};
    use crate::raft_log::{FrameStore, RaftStore, SnapshotStore};

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(&mut raft, &thirty()[..12]).await;
    let snapshots = SnapshotStore::open_reading_ends(dir.path(), test_end).expect("snapshots");
    raft.purge_within(&snapshots).expect("nothing purged");
    assert!(
        snapshots
            .install(ending_snapshot(40, 57))
            .await
            .expect("install")
    );
    raft.purge(log_id(3, 40)).await.expect("purge");
    assert_eq!(raft.frame_store().tail_offset_now(), 57);
    append_flushed(&mut raft, &[normal(3, 41, "next")]).await;
    assert_eq!(
        raft.frame_store().next_offset_after(41).expect("read"),
        Some(58)
    );
    raft.frame_store().close().await.expect("close");
    drop(raft);

    // The purged id was written and the restart never ran: the next
    // append restarts the log.
    let id = Purged::ending_at(40, 4, 57, false);
    assert_eq!(id.end, Some(57));
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(&mut raft, &thirty()[..12]).await;
    raft.frame_store().close().await.expect("close");
    drop(raft);
    purged::store(dir.path(), &id).expect("store");
    let mut raft = open_frames(&dir);
    append_flushed(&mut raft, &[normal(3, 41, "next")]).await;
    assert_eq!(
        raft.frame_store().next_offset_after(40).expect("read"),
        Some(57)
    );
    raft.frame_store().close().await.expect("close");
    drop(raft);

    // A log with no segment opens at the purged entry's end.
    let dir = tempdir().expect("dir");
    purged::store(dir.path(), &id).expect("store");
    let store = FrameStore::open(
        dir.path(),
        "t/ns/raft/0",
        super::frame_config(crate::log::FsyncMode::OnCommit),
    )
    .expect("open");
    assert_eq!(
        (RaftStore::tail_index_now(&store), store.tail_offset_now()),
        (41, 57)
    );
    store.close().await.expect("close");
}

/// Under `purge_hides_past`, an append right after the stored snapshot
/// empties the log through it, and the log restarts where the snapshot's
/// last entry ends.
#[tokio::test]
async fn an_append_after_the_snapshot_starts_where_the_snapshot_ends() {
    use crate::raft_log::SnapshotStore;

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(&mut raft, &thirty()[..12]).await;
    let snapshots = SnapshotStore::open_reading_ends(dir.path(), test_end).expect("snapshots");
    raft.purge_hides_past(&snapshots).expect("nothing purged");
    assert!(
        snapshots
            .install(ending_snapshot(11, 12))
            .await
            .expect("install")
    );
    raft.purge(log_id(1, 11)).await.expect("purge");
    assert!(
        snapshots
            .install(ending_snapshot(40, 57))
            .await
            .expect("install")
    );
    append_flushed(&mut raft, &[normal(3, 41, "next")]).await;
    assert_eq!(
        raft.frame_store().next_offset_after(40).expect("read"),
        Some(57)
    );
    assert_eq!(raft.frame_store().tail_offset_now(), 58);
}

/// **A purge through the whole log past the offset-rule marker keeps the
/// rule.** The purged id says the next entry is switched, so after a
/// reopen a blank takes no offset, as it would have in the log.
#[tokio::test]
async fn a_purge_past_the_marker_keeps_the_rule_across_a_reopen() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(
        &mut raft,
        &[
            normal(1, 1, "a"),
            normal(1, 2, "b"),
            normal(1, 3, "c"),
            normal(1, 4, "rule"),
            blank(2, 5),
            normal(2, 6, "d"),
        ],
    )
    .await;
    assert_eq!(raft.frame_store().tail_offset_now(), 5);
    raft.purge(log_id(1, 4)).await.expect("purge below the end");
    raft.purge(log_id(2, 6))
        .await
        .expect("purge through the end");
    raft.frame_store().close().await.expect("close");
    drop(raft);

    let mut raft = open_frames(&dir);
    assert_eq!(raft.frame_store().tail_offset_now(), 5);
    append_flushed(&mut raft, &[blank(3, 7), normal(3, 8, "e")]).await;
    assert_eq!(
        raft.frame_store().next_offset_after(7).expect("read"),
        Some(5)
    );
    assert_eq!(
        raft.frame_store().next_offset_after(8).expect("read"),
        Some(6)
    );
    raft.frame_store().close().await.expect("close");
}

/// **A log that ends below the marker and installs a snapshot past it takes
/// the snapshot's rule.** The purge past its end restarts it switched, so
/// the next blank takes no offset, as on the members that hold the marker.
#[tokio::test]
async fn a_snapshot_past_the_marker_restarts_a_log_below_it_switched() {
    use crate::raft_log::SnapshotStore;

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(&mut raft, &thirty()[..4]).await;
    let snapshots = SnapshotStore::open_reading_ends(dir.path(), test_end).expect("snapshots");
    raft.purge_within(&snapshots).expect("nothing purged");
    let mut snapshot = ending_snapshot(40, 30);
    snapshot.data = Bytes::copy_from_slice(&[&30u64.to_be_bytes()[..], &[1]].concat());
    assert!(snapshots.install(snapshot).await.expect("install"));
    raft.purge(log_id(3, 40)).await.expect("purge");
    append_flushed(&mut raft, &[blank(4, 41), normal(4, 42, "next")]).await;
    assert_eq!(
        raft.frame_store().next_offset_after(41).expect("read"),
        Some(30)
    );
    assert_eq!(raft.frame_store().tail_offset_now(), 31);
    raft.frame_store().close().await.expect("close");
    drop(raft);
    let raft = open_frames(&dir);
    assert_eq!(raft.frame_store().tail_offset_now(), 31);
    raft.frame_store().close().await.expect("close");
}

/// **Entries past the offset-rule marker read back from the segments at
/// their indexes.** Blanks past the marker take no offset, so offsets fall
/// behind indexes; a reopen empties the tail cache, so every read here
/// goes to the segments and must step by index.
#[tokio::test]
async fn entries_past_the_marker_read_back_by_index_after_a_reopen() {
    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries = vec![
        normal(1, 1, "a"),
        normal(1, 2, "b"),
        normal(1, 3, "rule"),
        blank(2, 4),
        normal(2, 5, "c"),
        blank(3, 6),
        normal(3, 7, "d"),
        blank(4, 8),
        blank(5, 9),
    ];
    append_flushed(&mut raft, &entries).await;
    // The marker and the four blanks after it took no offset.
    assert_eq!(raft.frame_store().tail_offset_now(), 5);
    raft.frame_store().close().await.expect("close");
    drop(raft);

    let raft = open_frames(&dir);
    assert_eq!(all(&raft).await.expect("read"), entries);
    assert_eq!(
        raft.reader()
            .try_get_log_entries(3..=8)
            .await
            .expect("read across the marker"),
        entries[2..=7]
    );
    assert_eq!(
        raft.reader()
            .try_get_log_entries(7..)
            .await
            .expect("read the trailing blanks"),
        entries[6..]
    );
    assert_eq!(
        raft.log_state().await.expect("state").last_log_id,
        Some(log_id(5, 9))
    );
    raft.frame_store().close().await.expect("close");
}

/// **Past the marker, an entry that takes no offset is not in a read by
/// offset.** A blank there shares its base offset with the record after
/// it, so a reader handed both would count the blank's offset as holding no
/// event and then see a record at it.
#[tokio::test]
async fn a_read_by_offset_past_the_marker_holds_only_entries_that_take_one() {
    use crate::log::{AppendOnlyLog, ReadRange};

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries = vec![
        normal(1, 1, "a"),
        normal(1, 2, "rule"),
        blank(2, 3),
        normal(2, 4, "c"),
        blank(3, 5),
        normal(3, 6, "d"),
        blank(4, 7),
    ];
    append_flushed(&mut raft, &entries).await;
    let store = raft.frame_store();
    let offsets = |records: Vec<crate::log::LogRecord>| {
        records
            .into_iter()
            .map(|record| (record.offset, record.payload))
            .collect::<Vec<_>>()
    };
    let with_trims = store
        .read_range_with_trims(ReadRange {
            start: 1,
            max_bytes: 1 << 20,
        })
        .await
        .expect("read");
    assert_eq!(
        with_trims
            .iter()
            .map(|record| record.offset)
            .collect::<Vec<_>>(),
        [1, 2, 3],
        "one record per offset"
    );
    let at = |offset| {
        store.read_range(ReadRange {
            start: offset,
            max_bytes: 1,
        })
    };
    assert_eq!(
        offsets(at(2).await.expect("read").records)[0],
        (2, bytes::Bytes::from_static(b"c"))
    );
    assert_eq!(
        offsets(at(3).await.expect("read").records)[0],
        (3, bytes::Bytes::from_static(b"d"))
    );
    assert!(at(4).await.expect("read at the tail").records.is_empty());
    store.close().await.expect("close");
}

/// **A purge through the whole log past the offset-rule marker keeps the
/// rule.** The purged id says the next entry is switched, so after a
/// reopen a blank takes no offset, as it would have in the log.
#[tokio::test]
async fn a_purge_past_the_marker_keeps_the_rule_across_a_reopen() {
    use crate::raft_log::RaftStore;

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(
        &mut raft,
        &[
            normal(1, 1, "a"),
            normal(1, 2, "b"),
            normal(1, 3, "c"),
            normal(1, 4, "rule"),
            blank(2, 5),
            normal(2, 6, "d"),
        ],
    )
    .await;
    assert_eq!(RaftStore::tail_offset_now(raft.frame_store()), 5);
    raft.purge(log_id(1, 4)).await.expect("purge below the end");
    raft.purge(log_id(2, 6))
        .await
        .expect("purge through the end");
    raft.frame_store().close().await.expect("close");
    drop(raft);

    let mut raft = open_frames(&dir);
    assert_eq!(RaftStore::tail_offset_now(raft.frame_store()), 5);
    append_flushed(&mut raft, &[blank(3, 7), normal(3, 8, "e")]).await;
    assert_eq!(
        raft.frame_store().next_offset_after(7).expect("read"),
        Some(5)
    );
    assert_eq!(
        raft.frame_store().next_offset_after(8).expect("read"),
        Some(6)
    );
    raft.frame_store().close().await.expect("close");
}

/// **A log that ends below the marker and installs a snapshot past it takes
/// the snapshot's rule.** The purge past its end restarts it switched, so
/// the next blank takes no offset, as on the members that hold the marker.
#[tokio::test]
async fn a_snapshot_past_the_marker_restarts_a_log_below_it_switched() {
    use crate::raft_log::{RaftStore, SnapshotStore};

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    append_flushed(&mut raft, &thirty()[..4]).await;
    let snapshots = SnapshotStore::open_reading_ends(dir.path(), test_end).expect("snapshots");
    raft.purge_within(&snapshots).expect("nothing purged");
    let mut snapshot = ending_snapshot(40, 30);
    snapshot.data = Bytes::copy_from_slice(&[&30u64.to_be_bytes()[..], &[1]].concat());
    assert!(snapshots.install(snapshot).await.expect("install"));
    raft.purge(log_id(3, 40)).await.expect("purge");
    append_flushed(&mut raft, &[blank(4, 41), normal(4, 42, "next")]).await;
    assert_eq!(
        raft.frame_store().next_offset_after(41).expect("read"),
        Some(30)
    );
    assert_eq!(RaftStore::tail_offset_now(raft.frame_store()), 31);
    raft.frame_store().close().await.expect("close");
    drop(raft);
    let raft = open_frames(&dir);
    assert_eq!(RaftStore::tail_offset_now(raft.frame_store()), 31);
    raft.frame_store().close().await.expect("close");
}

/// **Entries past the offset-rule marker read back from the segments at
/// their indexes.** Blanks past the marker take no offset, so offsets fall
/// behind indexes; a reopen empties the tail cache, so every read here
/// goes to the segments and must step by index.
#[tokio::test]
async fn entries_past_the_marker_read_back_by_index_after_a_reopen() {
    use crate::raft_log::RaftStore;

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries = vec![
        normal(1, 1, "a"),
        normal(1, 2, "b"),
        normal(1, 3, "rule"),
        blank(2, 4),
        normal(2, 5, "c"),
        blank(3, 6),
        normal(3, 7, "d"),
        blank(4, 8),
        blank(5, 9),
    ];
    append_flushed(&mut raft, &entries).await;
    // The marker and the four blanks after it took no offset.
    assert_eq!(RaftStore::tail_offset_now(raft.frame_store()), 5);
    raft.frame_store().close().await.expect("close");
    drop(raft);

    let raft = open_frames(&dir);
    assert_eq!(all(&raft).await.expect("read"), entries);
    assert_eq!(
        raft.reader()
            .try_get_log_entries(3..=8)
            .await
            .expect("read across the marker"),
        entries[2..=7]
    );
    assert_eq!(
        raft.reader()
            .try_get_log_entries(7..)
            .await
            .expect("read the trailing blanks"),
        entries[6..]
    );
    assert_eq!(
        raft.log_state().await.expect("state").last_log_id,
        Some(log_id(5, 9))
    );
    raft.frame_store().close().await.expect("close");
}

/// **Past the marker, an entry that takes no offset is not in a read by
/// offset.** A blank there shares its base offset with the record after
/// it, so a reader handed both would count the blank's offset as holding no
/// event and then see a record at it.
#[tokio::test]
async fn a_read_by_offset_past_the_marker_holds_only_entries_that_take_one() {
    use crate::log::{AppendOnlyLog, ReadRange};

    let dir = tempdir().expect("dir");
    let mut raft = open_frames(&dir);
    let entries = vec![
        normal(1, 1, "a"),
        normal(1, 2, "rule"),
        blank(2, 3),
        normal(2, 4, "c"),
        blank(3, 5),
        normal(3, 6, "d"),
        blank(4, 7),
    ];
    append_flushed(&mut raft, &entries).await;
    let store = raft.frame_store();
    let offsets = |records: Vec<crate::log::LogRecord>| {
        records
            .into_iter()
            .map(|record| (record.offset, record.payload))
            .collect::<Vec<_>>()
    };
    let with_trims = store
        .read_range_with_trims(ReadRange {
            start: 1,
            max_bytes: 1 << 20,
        })
        .await
        .expect("read");
    assert_eq!(
        with_trims
            .iter()
            .map(|record| record.offset)
            .collect::<Vec<_>>(),
        [1, 2, 3],
        "one record per offset"
    );
    let at = |offset| {
        store.read_range(ReadRange {
            start: offset,
            max_bytes: 1,
        })
    };
    assert_eq!(
        offsets(at(2).await.expect("read").records)[0],
        (2, bytes::Bytes::from_static(b"c"))
    );
    assert_eq!(
        offsets(at(3).await.expect("read").records)[0],
        (3, bytes::Bytes::from_static(b"d"))
    );
    assert!(at(4).await.expect("read at the tail").records.is_empty());
    store.close().await.expect("close");
}
