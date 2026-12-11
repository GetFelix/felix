//! Installing a purged stream shard's snapshot (#2602).

use bytes::Bytes;
use felix_storage::disk_log::CarriedFloor;
use felix_storage::log::Index;
use felix_storage::raft_log::FrameStore;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf};

use super::{log_config, open_log};
use crate::ShardKind;
use crate::raft::group::{
    HeldBase, PurgeStep, base_floor, below_floor, end_after, held_base_in, held_refusal,
    purge_step, stream_installable,
};
use crate::raft::machine::{Machine, SnapshotData};
use crate::raft::stream_snapshot::StreamSnapshot;
use crate::raft::types::ShardTypes;

fn meta(last: u64) -> SnapshotMetaOf<ShardTypes> {
    SnapshotMetaOf::<ShardTypes> {
        last_log_id: Some(LogIdOf::<ShardTypes>::new(1.into(), last)),
        last_membership: Default::default(),
    }
}

/// A purge snapshot carrying `floor`.
fn snapshot(floor: u64) -> Bytes {
    StreamSnapshot {
        purge: Some(CarriedFloor {
            offset: floor,
            floor,
            headers: Bytes::from_static(b"why"),
        }),
        ..StreamSnapshot::default()
    }
    .encode()
}

/// The install rule: every entry the snapshot skips must be below the floor
/// it carries. At or above it the member would drop records still served.
#[test]
fn a_snapshot_at_or_above_its_own_floor_is_refused() {
    assert!(stream_installable(&meta(3), &snapshot(4), None).is_ok());
    assert!(stream_installable(&meta(2), &snapshot(4), None).is_ok());
    assert!(stream_installable(&meta(4), &snapshot(4), None).is_err());
    assert!(stream_installable(&meta(5), &snapshot(4), None).is_err());
}

/// A re-form's gap snapshot ends at the gap's end with a floor at or below
/// the base. It installs only on a member whose log holds that floor
/// through the base, and nothing above it.
#[test]
fn a_gap_snapshot_installs_only_over_the_held_base() {
    // Base 0..=7, the epoch starting at 20: the gap ends at 19.
    let held = |first| {
        Some(HeldBase {
            first,
            end: 8,
            first_index: 20,
        })
    };
    assert!(stream_installable(&meta(19), &snapshot(4), None).is_err());
    assert!(stream_installable(&meta(19), &snapshot(4), held(4)).is_ok());
    assert!(stream_installable(&meta(19), &snapshot(4), held(0)).is_ok());
    // A hole between the floor and the log's first entry.
    assert!(stream_installable(&meta(19), &snapshot(4), held(5)).is_err());
    // Not the gap's end: it would skip entries of the epoch.
    assert!(stream_installable(&meta(20), &snapshot(4), held(4)).is_err());
    assert!(stream_installable(&meta(18), &snapshot(4), held(4)).is_err());
}

/// A refusal over a held base names why, so an operator can tell a base
/// that starts above the floor from a snapshot that is not the gap's end.
#[test]
fn a_refusal_over_a_held_base_says_why() {
    let held = |first| HeldBase {
        first,
        end: 8,
        first_index: 20,
    };
    assert_eq!(
        held_refusal(held(5), &meta(19), &snapshot(4)),
        "held_above_floor"
    );
    assert_eq!(
        held_refusal(held(4), &meta(19), &snapshot(9)),
        "floor_past_base"
    );
    assert_eq!(
        held_refusal(held(4), &meta(25), &snapshot(4)),
        "not_gap_end"
    );
    assert_eq!(held_refusal(held(4), &meta(19), b"junk"), "unreadable");
}

/// A snapshot no purge wrote carries no floor, and is refused as every
/// stream snapshot was before purges.
#[test]
fn a_snapshot_without_a_floor_is_refused() {
    let plain = StreamSnapshot::default().encode();
    assert!(stream_installable(&meta(0), &plain, None).is_err());
    assert!(stream_installable(&meta(3), b"not a snapshot", None).is_err());
}

/// A stream shard's state machine and log over `dir`, reopened as a restart
/// would.
async fn stream_machine(dir: &std::path::Path) -> (Machine, FrameStore) {
    let log = open_log(dir, "m", 0, log_config());
    let snapshots = felix_storage::raft_log::SnapshotStore::open(dir).expect("store");
    let opened = Machine::open(snapshots, ShardKind::Stream, Some(&log), None).await;
    (opened.expect("open").machine, log)
}

fn data(bytes: Bytes) -> SnapshotData {
    SnapshotData {
        bytes,
        restored: None,
    }
}

/// A member installs a snapshot carrying floor 4, then a later one from a
/// leader that only reached floor 3. It keeps floor 4 across a restart,
/// refuses reads below it, and passes floor 4 on in its own snapshot: a
/// member that took 3 from it could be read below 4, and a re-form reading
/// it could give offset 3 out again.
#[tokio::test]
async fn an_older_floor_never_lowers_an_installed_one() {
    let dir = tempfile::tempdir().expect("dir");
    let (mut machine, first) = stream_machine(dir.path()).await;
    machine
        .install_snapshot(&meta(1), data(snapshot(4)))
        .await
        .expect("install floor 4");
    machine
        .install_snapshot(&meta(2), data(snapshot(3)))
        .await
        .expect("install floor 3");
    drop(machine);
    drop(first);

    let (mut machine, log) = stream_machine(dir.path()).await;
    assert_eq!(log.head_trim().map(|trim| trim.floor), Some(4));
    assert_eq!(log.carried_floor().map(|carried| carried.floor), Some(4));
    // Streams never build a snapshot on their own, so what a leader sends
    // is the stored one.
    let current = machine
        .get_current_snapshot()
        .await
        .expect("current")
        .expect("a snapshot");
    let sent = StreamSnapshot::decode(&current.snapshot.bytes).expect("decode");
    assert_eq!(sent.purge.map(|purge| purge.floor), Some(4));
    let built = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .expect("build");
    let built = StreamSnapshot::decode(&built.snapshot.bytes).expect("decode");
    assert_eq!(built.purge.map(|purge| purge.floor), Some(4));
}

/// Cut batches as `producers.forgotten` lays them out: producer 7 refused
/// up to sequence 3.
fn cuts() -> felix_storage::disk_log::ForgottenCuts {
    let mut body = Vec::new();
    body.extend_from_slice(&1u32.to_be_bytes());
    body.extend_from_slice(&7u64.to_be_bytes());
    body.extend_from_slice(&3u64.to_be_bytes());
    let mut bytes = 0x464C_5046u32.to_be_bytes().to_vec();
    bytes.extend_from_slice(&crc32fast::hash(&body).to_be_bytes());
    bytes.extend_from_slice(&body);
    felix_storage::disk_log::ForgottenCuts::decode(&bytes).expect("cut batches")
}

/// A member that installs a purge snapshot refuses a re-send of a batch the
/// snapshot cut, though it never held the batch.
#[tokio::test]
async fn an_installed_purge_snapshot_refuses_its_cut_batches() {
    use felix_storage::disk_log::ProducerSequence;

    let dir = tempfile::tempdir().expect("dir");
    let (mut machine, log) = stream_machine(dir.path()).await;
    assert_eq!(log.producer_sequence(7, 0), ProducerSequence::Unknown);
    let bytes = StreamSnapshot {
        cuts: cuts(),
        purge: Some(CarriedFloor {
            offset: 4,
            floor: 4,
            headers: Bytes::new(),
        }),
        ..StreamSnapshot::default()
    }
    .encode();
    machine
        .install_snapshot(&meta(1), data(bytes))
        .await
        .expect("install");
    assert_eq!(log.producer_sequence(7, 0), ProducerSequence::Expired);
}

/// A purge build that reads the stored snapshot, then loses the entries it
/// folds to an install that lands meanwhile, answers the installed snapshot
/// instead of failing. A failed build stops the member.
#[tokio::test]
async fn a_purge_build_racing_an_install_answers_the_installed_snapshot() {
    use crate::raft::codec::ShardCodec;
    use felix_storage::raft_log::RaftLog;

    let dir = tempfile::tempdir().expect("dir");
    let (mut machine, log) = stream_machine(dir.path()).await;
    let raft = RaftLog::<ShardTypes, ShardCodec, FrameStore>::on_frames(
        log.clone(),
        ShardCodec,
        felix_storage::raft_log::TailBudget::process(),
    )
    .expect("raft log");
    let purge_at = machine.purging(raft.reader());
    machine
        .install_snapshot(&meta(0), data(snapshot(10)))
        .await
        .expect("install at 0");

    let (reached, reached_rx) = tokio::sync::oneshot::channel();
    let (go, go_rx) = tokio::sync::oneshot::channel();
    *machine.fold_gate.lock() = Some((reached, go_rx));
    *purge_at.lock() = Some(3);
    let mut builder = machine.get_snapshot_builder().await;
    let build = tokio::spawn(async move { builder.build_snapshot().await });
    reached_rx.await.expect("the build reached the fold");
    machine
        .install_snapshot(&meta(5), data(snapshot(10)))
        .await
        .expect("install at 5");
    go.send(()).expect("build waiting");

    let built = build.await.expect("join").expect("build");
    assert_eq!(built.meta.last_log_id.map(|id| id.index), Some(5));
}

/// A pass that stored its snapshot at 5 but stopped before purging the log
/// purges it on the next pass, though the floor has not moved.
#[test]
fn a_pass_stopped_after_its_snapshot_is_finished_by_the_next() {
    assert_eq!(purge_step(Some(5), None, 5), Some(PurgeStep::Purge));
    assert_eq!(purge_step(Some(5), Some(2), 5), Some(PurgeStep::Purge));
    assert_eq!(purge_step(Some(5), Some(5), 5), None);
    assert_eq!(
        purge_step(Some(2), Some(2), 5),
        Some(PurgeStep::SnapshotThenPurge)
    );
    assert_eq!(
        purge_step(None, None, 5),
        Some(PurgeStep::SnapshotThenPurge)
    );
}

/// A log reset to index 10 at offset 4, holding records at entries 10 to 13
/// and offsets 4 to 7: one whose offsets run behind its indexes.
async fn behind_its_indexes(dir: &std::path::Path) -> FrameStore {
    use felix_storage::log::{AppendRecord, RecordMark};
    let log = open_log(dir, "m", 0, log_config());
    log.reset_to_at_for_tests(Index::new(10), 4)
        .await
        .expect("reset");
    let record = |mark| AppendRecord {
        payload: Bytes::from_static(b"r"),
        timestamp_micros: 1,
        mark,
        publisher: None,
        headers: None,
    };
    let records = vec![record(RecordMark::None); 4];
    log.append_for_tests(Index::new(10), records, 1)
        .await
        .expect("append");
    assert_eq!(
        log.next_offset_after(Index::new(11)).expect("offset"),
        Some(6)
    );
    log
}

/// **Where a committed entry ends, a member's read bound, comes from its
/// log.** Taken as one past the index, a read on a log whose offsets run
/// behind would wait for offsets no entry took yet; ahead, it would pass a
/// committed record. An entry purged below what was applied ends at or
/// below the applied end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_bound_is_where_the_committed_entry_ends_in_the_log() {
    use crate::raft::commit::Commits;
    use felix_storage::raft_log::LogPoint;
    let dir = tempfile::tempdir().expect("dir");
    let log = behind_its_indexes(dir.path()).await;
    let none = Commits::default();
    assert_eq!(end_after(&log, &none, 11), Some(6));
    assert_eq!(end_after(&log, &none, 13), Some(8));
    // Past the log, or below it with nothing applied there: no bound.
    assert_eq!(end_after(&log, &none, 20), None);
    assert_eq!(end_after(&log, &none, 3), None);
    let applied = Commits::resumed(
        Some(LogPoint {
            term: 1,
            index: Index::new(13),
        }),
        8,
        false,
    );
    assert_eq!(end_after(&log, &applied, 3), Some(8));
    log.close().await.expect("close");
}

/// **A held re-form base ends where the log says its last entry ends, and
/// a purge and a base chunk's floor find the entry that holds the trim
/// floor.** On a log whose offsets run behind its indexes, the offset after
/// entry 11 is 6, the entry holding offset 6 is 12, and a purge below the
/// floor 6 reaches entry 11. Read as indexes these would accept a gap
/// snapshot whose floor is past the base, purge entries above the floor and
/// send a learner past entries it must pull.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_floor_and_a_held_base_are_found_in_the_log() {
    let dir = tempfile::tempdir().expect("dir");
    let log = behind_its_indexes(dir.path()).await;
    assert_eq!(
        held_base_in(&log, 11, 20),
        Some(HeldBase {
            first: 4,
            end: 6,
            first_index: 20,
        })
    );
    assert_eq!(held_base_in(&log, 30, 40), None);
    assert_eq!(below_floor(&log, 6), Some(11));
    assert_eq!(below_floor(&log, 4), Some(9));
    // No trim: the floor is the log's base, offset 4 at entry 10.
    assert_eq!(base_floor(&log, 12), 10);
    log.close().await.expect("close");
}

/// A re-formed voter whose offsets part from its indexes inside its base:
/// entry 4 at offset 3, a batch of two at 5 (offsets 4 and 5), a trim to 5
/// at 6 and a record at 7, so the base ends at offset 8 after entry 7. The
/// epoch starts at 20 past the gap and the purged id is 19.
async fn re_formed_with_a_batch(root: &std::path::Path) -> FrameStore {
    use felix_storage::log::{AppendRecord, RecordMark};
    let record = |mark| AppendRecord {
        payload: Bytes::from_static(b"r"),
        timestamp_micros: 1,
        mark,
        publisher: None,
        headers: None,
    };
    let log = open_log(root, "m", 0, log_config());
    log.reset_to_at_for_tests(Index::new(4), 3)
        .await
        .expect("reset");
    log.append_for_tests(Index::new(4), vec![record(RecordMark::None)], 1)
        .await
        .expect("entry 4");
    let batch = vec![record(RecordMark::None), record(RecordMark::None)];
    log.append_batch_for_tests(Index::new(5), batch, 1)
        .await
        .expect("batch");
    let rest = vec![
        record(RecordMark::Trim { floor: 5 }),
        record(RecordMark::None),
    ];
    log.append_for_tests(Index::new(6), rest, 1)
        .await
        .expect("entries 6, 7");
    // A batch entry does not read back yet, so the epoch starts on the
    // open log.
    FrameStore::re_form_for_tests(log.dir(), Index::new(7), 8, Index::new(20)).expect("re-form");
    log.open_epoch_for_tests(Index::new(20))
        .await
        .expect("epoch start");
    let epoch = vec![record(RecordMark::None), record(RecordMark::None)];
    log.append_for_tests(Index::new(20), epoch, 2)
        .await
        .expect("epoch");
    log
}

/// **On a re-formed voter, a base's end, its chunk floor and a purge cap
/// are found in the base, below the purged id.** The index after the
/// base's last entry is in the gap, so only that entry's own frame says
/// where the base ends; and an offset read that skips what is below the
/// purged id lands on the epoch's first entry, which would give a base
/// chunk a floor past the base and the learner would give up on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_re_formed_voters_base_is_found_below_its_purged_id() {
    let dir = tempfile::tempdir().expect("dir");
    let log = re_formed_with_a_batch(dir.path()).await;
    assert_eq!(log.index_at_offset(3).expect("at 3"), Index::new(4));
    assert_eq!(log.index_at_offset(5).expect("at 5"), Index::new(5));
    assert_eq!(log.index_at_offset(6).expect("at 6"), Index::new(6));
    assert_eq!(log.index_at_offset(8).expect("at 8"), Index::new(20));
    assert_eq!(
        held_base_in(&log, 7, 20),
        Some(HeldBase {
            first: 3,
            end: 8,
            first_index: 20,
        })
    );
    // The trim to 5 is in force at the base's end; entry 5 holds offset 5.
    assert_eq!(base_floor(&log, 7), 5);
    assert_eq!(below_floor(&log, 5), Some(4));
    assert_eq!(below_floor(&log, 6), Some(5));
    log.close().await.expect("close");
}

/// **A restarted re-formed voter still finds where its base ends and the
/// trim floor in force there.** Entries 0 to 7 with a trim to 3 at 4, the
/// epoch from 20 committed, reopened. The index after the base's last entry
/// is in the gap: asked for its offset, the log errs, and a floor read from
/// it would drop the trim and let a learner pull hidden records.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restarted_re_formed_voter_finds_its_base_end_and_floor() {
    use felix_storage::log::{AppendRecord, RecordMark};
    let record = |mark| AppendRecord {
        payload: Bytes::from_static(b"r"),
        timestamp_micros: 1,
        mark,
        publisher: None,
        headers: None,
    };
    let dir = tempfile::tempdir().expect("dir");
    let log = open_log(dir.path(), "m", 0, log_config());
    let mut base = vec![record(RecordMark::None); 8];
    base[4] = record(RecordMark::Trim { floor: 3 });
    log.append_for_tests(Index::new(0), base, 1)
        .await
        .expect("base");
    FrameStore::re_form_for_tests(log.dir(), Index::new(7), 8, Index::new(20)).expect("re-form");
    log.open_epoch_for_tests(Index::new(20))
        .await
        .expect("epoch start");
    log.append_for_tests(Index::new(20), vec![record(RecordMark::None)], 2)
        .await
        .expect("epoch");
    // The offsets a reopen keeps in memory start at the commit, past the gap.
    log.save_committed_for_tests(Index::new(20), 2)
        .await
        .expect("commit");
    log.close().await.expect("close");

    let log = open_log(dir.path(), "m", 0, log_config());
    assert!(
        log.next_offset_after(Index::new(7)).is_err(),
        "the gap holds no offset"
    );
    assert_eq!(
        held_base_in(&log, 7, 20),
        Some(HeldBase {
            first: 0,
            end: 8,
            first_index: 20,
        })
    );
    assert_eq!(base_floor(&log, 7), 3);
    assert_eq!(below_floor(&log, 3), Some(2));
    log.close().await.expect("close");
}

/// A stream snapshot at `last` carrying `next_offset`, and `floor` when
/// given.
fn snapshot_ending(floor: Option<u64>, next_offset: u64) -> Bytes {
    StreamSnapshot {
        purge: floor.map(|floor| CarriedFloor {
            offset: floor,
            floor,
            headers: Bytes::from_static(b"why"),
        }),
        next_offset: Some(next_offset),
        ..StreamSnapshot::default()
    }
    .encode()
}

/// **A snapshot that ends below its floor installs, whatever its index.**
/// The floor is an offset, so it is compared with where the snapshot ends.
/// Entry 5 ending at offset 3 skips nothing at floor 4; entry 2 ending at 5
/// would.
#[test]
fn a_snapshot_is_installable_by_where_it_ends() {
    assert!(stream_installable(&meta(5), &snapshot_ending(Some(4), 3), None).is_ok());
    assert!(stream_installable(&meta(5), &snapshot_ending(Some(4), 4), None).is_ok());
    assert!(stream_installable(&meta(2), &snapshot_ending(Some(4), 5), None).is_err());
}

/// A log reset to index 10 at offset 4 with one record per entry 10 to 13
/// (offsets 4 to 7), producer 7's batch of one at the entry `batch`.
async fn behind_with_a_batch(dir: &std::path::Path, batch: u64) -> FrameStore {
    use felix_storage::log::{AppendRecord, ProducerBatch, RecordMark};
    let log = open_log(dir, "m", 0, log_config());
    log.reset_to_at_for_tests(Index::new(10), 4)
        .await
        .expect("reset");
    let records = (10..14)
        .map(|index| AppendRecord {
            payload: Bytes::from_static(b"r"),
            timestamp_micros: 1,
            mark: if index == batch {
                RecordMark::Opens(ProducerBatch {
                    producer_id: 7,
                    sequence: 0,
                    len: 1,
                })
            } else {
                RecordMark::None
            },
            publisher: None,
            headers: None,
        })
        .collect();
    log.append_for_tests(Index::new(10), records, 1)
        .await
        .expect("append");
    log
}

/// A stream machine over `log` in `dir`, with what it has applied.
async fn watched_machine(
    dir: &std::path::Path,
    log: &FrameStore,
    carry: bool,
) -> (
    Machine,
    tokio::sync::watch::Receiver<crate::raft::commit::Commits>,
) {
    let snapshots = felix_storage::raft_log::SnapshotStore::open(dir).expect("store");
    let opened = Machine::open(snapshots, ShardKind::Stream, Some(log), None)
        .await
        .expect("open");
    let mut machine = opened.machine;
    machine.carry_offsets_when(std::sync::Arc::new(move || carry));
    (machine, opened.commits)
}

/// **An installed snapshot's end is the offset it carries, and so is the
/// base of what a snapshot built over it refuses.** Entry 11 ends at offset
/// 6 here. Taken from the index, the member would resume at 12, past
/// records it has not applied, and would forget producer 7, whose only
/// batch is at offset 6, above the snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_installed_snapshot_resumes_at_the_offset_it_carries() {
    let dir = tempfile::tempdir().expect("dir");
    let log = behind_with_a_batch(dir.path(), 12).await;
    let (mut machine, commits) = watched_machine(dir.path(), &log, true).await;
    machine
        .install_snapshot(&meta(11), data(snapshot_ending(None, 6)))
        .await
        .expect("install");
    assert_eq!(commits.borrow().applied_end(), 6);

    let built = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .expect("build");
    let built = StreamSnapshot::decode(&built.snapshot.bytes).expect("decode");
    assert_eq!(built.next_offset, Some(6));
    assert_eq!(built.cuts.sequence(7), None, "producer 7 writes above 6");
    log.close().await.expect("close");
}

/// **A fleet that has not finalized snapshot offsets writes the older
/// layout, and refuses a snapshot it would read wrong.** With offsets equal
/// to indexes the bytes are the older layout's. Where they part, the build
/// fails rather than send an older member an end one past the index.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unfinalized_fleet_keeps_the_older_layout() {
    let dir = tempfile::tempdir().expect("dir");
    let empty = open_log(dir.path(), "m", 0, log_config());
    let (mut machine, commits) = watched_machine(dir.path(), &empty, false).await;
    machine
        .install_snapshot(&meta(3), data(snapshot(4)))
        .await
        .expect("install an older snapshot");
    assert_eq!(commits.borrow().applied_end(), 4);
    let built = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .expect("build");
    let decoded = StreamSnapshot::decode(&built.snapshot.bytes).expect("decode");
    assert_eq!(decoded.next_offset, None);
    assert_eq!(built.snapshot.bytes, snapshot(4));
    empty.close().await.expect("close");

    let other = tempfile::tempdir().expect("dir");
    let log = behind_with_a_batch(other.path(), 11).await;
    let (mut machine, _commits) = watched_machine(other.path(), &log, false).await;
    machine
        .install_snapshot(&meta(11), data(snapshot_ending(None, 6)))
        .await
        .expect("a newer member reads it");
    let refused = machine.get_snapshot_builder().await.build_snapshot().await;
    assert!(refused.is_err());
    log.close().await.expect("close");
}

/// **A member that restarts over an installed snapshot its log no longer
/// holds resumes at the snapshot's offset.** Its log is empty, so only the
/// snapshot can say entry 13 ends at 8; one past the index would be 14.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restart_over_an_installed_snapshot_resumes_at_its_offset() {
    let dir = tempfile::tempdir().expect("dir");
    let log = open_log(dir.path(), "m", 0, log_config());
    let (mut machine, _) = watched_machine(dir.path(), &log, true).await;
    machine
        .install_snapshot(&meta(13), data(snapshot_ending(Some(9), 8)))
        .await
        .expect("install");
    drop(machine);
    log.close().await.expect("close");

    let log = open_log(dir.path(), "m", 0, log_config());
    let (_machine, commits) = watched_machine(dir.path(), &log, true).await;
    assert_eq!(commits.borrow().applied_end(), 8);
    log.close().await.expect("close");
}

/// **A refused conditional write names the offset after the entry it met,
/// read from the log once that entry commits.** On a log whose offsets run
/// behind its indexes, the leader ending at entry 11 has its next offset at
/// 6; one past the index, 12, would send the publisher past records.
/// openraft refuses against entries still queued for the log, so entry 15
/// is not in it when the refusal arrives and reaches it before the commit
/// does: read before the commit, its end is unknown and the refusal would
/// be answered as unsettled.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_mismatch_names_the_offset_after_the_entry_it_met() {
    use crate::engine::CommitError;
    use crate::raft::commit::Commits;
    use crate::raft::deliver::{mismatch_wait, settle_mismatch};
    use felix_storage::log::{AppendRecord, RecordMark};
    let dir = tempfile::tempdir().expect("dir");
    let log = behind_its_indexes(dir.path()).await;
    let none = Commits::default();
    let wait = mismatch_wait(true, 3, 12).expect("met");
    assert_eq!((wait.end, wait.index, wait.generation), (0, Some(11), 3));
    let end_of = |index| end_after(&log, &none, index);
    let settled = settle_mismatch(async { Ok(()) }, Some(end_of), 12).await;
    assert_eq!(settled.expect("settled"), 6);

    assert_eq!(
        end_after(&log, &none, 15),
        None,
        "queued, not yet in the log"
    );
    let commit = async {
        let record = AppendRecord {
            payload: Bytes::from_static(b"r"),
            timestamp_micros: 1,
            mark: RecordMark::None,
            publisher: None,
            headers: None,
        };
        log.append_for_tests(Index::new(14), vec![record.clone(), record], 1)
            .await
            .expect("append");
        Ok(())
    };
    let settled = settle_mismatch(commit, Some(end_of), 16).await;
    assert_eq!(settled.expect("read after the commit"), 10);

    // A log that cannot say leaves the refusal unsettled.
    let unread = settle_mismatch(async { Ok(()) }, Some(end_of), 31).await;
    assert!(matches!(unread, Err(CommitError::NotAppended { .. })));
    // A memory group counts in indexes.
    let memory = mismatch_wait(false, 3, 12).expect("met");
    assert_eq!((memory.end, memory.index), (12, None));
    let memory = settle_mismatch(async { Ok(()) }, None::<fn(u64) -> Option<u64>>, 12).await;
    assert_eq!(memory.expect("settled"), 12);
    log.close().await.expect("close");
}

/// **A conditional batch expects the entry its offset follows, found
/// through the log.** Entries 10 to 13 hold offsets 4 to 7, so a batch
/// expected at 8 follows entry 13; one below the offset, entry 7, would
/// refuse every conditional on this log. Past the log's end each entry not
/// yet in it counts one offset; below it nothing can match.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conditional_batch_expects_the_entry_its_offset_follows() {
    use crate::raft::propose::expected_last;
    let dir = tempfile::tempdir().expect("dir");
    let log = behind_its_indexes(dir.path()).await;
    let at = |term: u64, index: u64| LogIdOf::<ShardTypes>::new(term.into(), index);
    assert_eq!(log.next_position(), (Index::new(14), 8));
    assert_eq!(expected_last(3, 8, log.next_position()), at(3, 13));
    assert_eq!(expected_last(3, 10, log.next_position()), at(3, 15));
    assert_eq!(expected_last(3, 6, log.next_position()), at(0, 0));
    log.close().await.expect("close");
}

/// **A re-form's gap snapshot ends where the epoch's first entry starts.**
/// The base's entries 10 to 13 hold offsets 4 to 7, and the gap runs from
/// index 14 to 19, one offset each, which ends at 14. The epoch starts no
/// lower than its first index, so at offset 20, as the frame log derives
/// it, and a member that installs the snapshot agrees with the base's
/// holders. That is also where the older layout reads it, so a fleet that
/// has not finalized snapshot offsets folds it too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gap_snapshot_ends_where_the_epoch_starts() {
    use felix_storage::raft_log::{LogPoint, SnapshotId, SnapshotStore, StoredSnapshot};
    let dir = tempfile::tempdir().expect("dir");
    let log = behind_its_indexes(dir.path()).await;
    let stored = StoredSnapshot {
        last: Some(SnapshotId {
            term: 1,
            index: Index::new(13),
        }),
        meta: Bytes::new(),
        data: StreamSnapshot::default().encode(),
    };
    SnapshotStore::open(dir.path())
        .expect("snapshots")
        .install(stored)
        .await
        .expect("store");
    let base = Some(LogPoint {
        term: 1,
        index: Index::new(13),
    });
    let gap_end = LogPoint {
        term: 2,
        index: Index::new(19),
    };
    let voters = std::collections::BTreeSet::new();
    let fold = |carry| {
        crate::raft::machine::gap_snapshot(
            dir.path(),
            &log,
            ShardKind::Stream,
            &voters,
            base,
            gap_end,
            carry,
        )
    };
    let folded = fold(true).await.expect("fold");
    let snapshot = StreamSnapshot::decode(&folded.data).expect("decode");
    assert_eq!(snapshot.end_after(19), 20);
    let older = fold(false).await.expect("the older layout reads 20 too");
    let older = StreamSnapshot::decode(&older.data).expect("decode");
    assert_eq!(older.end_after(19), 20);
    log.close().await.expect("close");
}

/// A switched (FLSW) snapshot ending at `next_offset`.
fn switched_snapshot(next_offset: u64) -> Bytes {
    StreamSnapshot {
        next_offset: Some(next_offset),
        switched: true,
        ..StreamSnapshot::default()
    }
    .encode()
}

/// **An install past the marker resets the commit table by index, and a
/// snapshot built over it says it is switched.** Entries 4 and 5 are blanks
/// that took no offset, so the snapshot at 5 ends at the same offset as the
/// one at 3. Compared by end, the table would stay at entry 3 and openraft
/// would apply 4 and 5 again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_install_past_the_marker_at_the_same_end_moves_the_table_on() {
    let dir = tempfile::tempdir().expect("dir");
    let log = open_log(dir.path(), "m", 0, log_config());
    // Read as a stream group reads its store, so the stored snapshot's
    // rule is known to the builder.
    let snapshots = felix_storage::raft_log::SnapshotStore::open_reading_ends(
        dir.path(),
        crate::raft::stream_snapshot_end,
    )
    .expect("store");
    let opened = Machine::open(snapshots, ShardKind::Stream, Some(&log), None)
        .await
        .expect("open");
    let (mut machine, commits) = (opened.machine, opened.commits);
    machine.carry_offsets_when(std::sync::Arc::new(|| true));
    machine
        .install_snapshot(&meta(3), data(switched_snapshot(2)))
        .await
        .expect("install at 3");
    assert_eq!(
        commits.borrow().applied().map(|at| at.index),
        Some(Index::new(3))
    );
    machine
        .install_snapshot(&meta(5), data(switched_snapshot(2)))
        .await
        .expect("install at 5");
    let table = commits.borrow().clone();
    assert_eq!(table.applied().map(|at| at.index), Some(Index::new(5)));
    assert_eq!(table.applied_end(), 2);
    assert!(table.switched());

    let built = machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .expect("build");
    let built = StreamSnapshot::decode(&built.snapshot.bytes).expect("decode");
    assert_eq!((built.next_offset, built.switched), (Some(2), true));
    log.close().await.expect("close");
}
