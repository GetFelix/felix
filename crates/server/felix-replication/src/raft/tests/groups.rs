//! A stream shard's consumer groups: every member folds the shard's group
//! entries into the same table, keeps it across a restart, and takes it
//! from a snapshot it installs.

use felix_broker::{ClaimsSetting, CreatedBy, CreationToken, GroupEntry, GroupOp, GroupTable};
use felix_storage::log::Index;
use openraft::entry::RaftEntry;
use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
use openraft::type_config::alias::{EntryOf, LogIdOf};

use super::super::GroupWriteError;
use super::super::machine::{Machine, Opened};
use super::commit::led;
use super::*;

/// The token of a tracker hydrated at the start of term 0's log.
const CRE: CreationToken = CreationToken {
    term: 0,
    index: 0,
    by: CreatedBy::Hydrate,
};

fn entry(group: &str, op: GroupOp) -> GroupEntry {
    GroupEntry {
        group: group.to_owned(),
        op,
    }
}

/// Writes of four groups: `z` is configured `durable` and never created,
/// `a` advances with a dead letter behind it and one redriven, an attempt
/// count above its cursor and a `leader` setting, `b` is created and
/// deleted, `c` is created by a seek.
fn writes() -> Vec<GroupEntry> {
    vec![
        entry(
            "z",
            GroupOp::Configure {
                claims: ClaimsSetting::Durable,
            },
        ),
        entry("a", GroupOp::Advance { cre: CRE, to: 2 }),
        entry(
            "a",
            GroupOp::DeadLetter {
                cre: CRE,
                offset: 2,
            },
        ),
        entry(
            "a",
            GroupOp::DeadLetter {
                cre: CRE,
                offset: 3,
            },
        ),
        entry("a", GroupOp::Advance { cre: CRE, to: 5 }),
        entry(
            "a",
            GroupOp::Attempts {
                cre: CRE,
                records: vec![(6, 2)],
            },
        ),
        entry(
            "a",
            GroupOp::Redrive {
                cre: CRE,
                offset: 2,
            },
        ),
        entry(
            "a",
            GroupOp::Configure {
                claims: ClaimsSetting::Leader,
            },
        ),
        entry("b", GroupOp::Advance { cre: CRE, to: 1 }),
        entry("b", GroupOp::Delete),
        entry(
            "c",
            GroupOp::Seek {
                to: 4,
                if_new: false,
            },
        ),
    ]
}

/// What `broker`'s member of shard 0 has folded.
fn table_on(cluster: &Cluster, broker: &str) -> GroupTable {
    let engine = RaftEngine::new(cluster.runtime(broker));
    let groups = engine
        .shard(&shard(0))
        .expect("a member here")
        .groups()
        .expect("a stream shard's groups");
    groups.read().table().clone()
}

/// **Every member folds the shard's group writes into the same table, and
/// a restart, from the log alone or from a snapshot and the log above it,
/// leaves each member's table as it was.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_member_folds_the_same_group_table_and_keeps_it_across_a_restart() {
    let led = led().await;
    let writes = writes();
    let mut last = 0;
    for write in &writes {
        let written = led
            .engine
            .shard(&shard(0))
            .expect("a member here")
            .propose_group(led.term, 1_700_000_000, write)
            .await
            .expect("written");
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .await_commit(written, PATIENCE)
            .await
            .expect("committed");
        last = written.end - 1;
    }
    let mut cluster = led.cluster;
    let folded = eventually(|| {
        let tables: Vec<_> = BROKERS
            .iter()
            .map(|broker| table_on(&cluster, broker))
            .collect();
        let all_applied = tables.iter().all(|table| table.applied() == last);
        (all_applied && tables.windows(2).all(|pair| pair[0] == pair[1])).then(|| tables[0].clone())
    })
    .await;
    let a = folded.group("a").expect("a");
    assert_eq!(a.cursor, 5);
    assert_eq!(a.dead.iter().copied().collect::<Vec<_>>(), [3]);
    assert_eq!(a.redriven.iter().copied().collect::<Vec<_>>(), [2]);
    assert!(folded.group("b").is_none());
    assert_eq!(folded.group("c").expect("c").cursor, 4);
    assert_eq!(folded.last_delete(), last - 1);

    // One member snapshots above some of the writes, so its restart loads
    // those from the snapshot and folds only the entries above it.
    cluster.snapshot("b", 0, last - 3).await;
    cluster.stop().await;
    cluster.start(true);
    cluster.open(0).await;
    cluster.elected(0).await;
    let next = cluster.write(0, b"after").await;
    cluster.committed_everywhere(0, next).await;
    for broker in BROKERS {
        let table = eventually(|| {
            let table = table_on(&cluster, broker);
            (table.applied() == last).then_some(table)
        })
        .await;
        assert_eq!(table, folded, "{broker}");
    }
    cluster.stop().await;
}

/// A stream shard's state machine over a fresh log and snapshot store in
/// `dir`.
async fn stream_machine(dir: &std::path::Path) -> (Machine, super::super::machine::Groups) {
    let log = open_log(dir, "m", 0, log_config());
    let snapshots = felix_storage::raft_log::SnapshotStore::open(dir).expect("store");
    let opened = Machine::open(snapshots, ShardKind::Stream, Some(&log), None).await;
    let Opened {
        machine, groups, ..
    } = opened.expect("open");
    (machine, groups.expect("a stream shard's groups"))
}

/// `writes` as entries of term 1 from `first`, with a record between each
/// pair so the group entries are not the only ones.
fn group_entries(
    first: u64,
    writes: &[GroupEntry],
) -> impl futures::Stream<Item = std::io::Result<openraft::storage::EntryResponder<ShardTypes>>> + Unpin
{
    let entries: Vec<_> = (first..)
        .step_by(2)
        .zip(writes)
        .flat_map(|(index, write)| {
            let command = |payload, group| Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: index,
                payload,
                producer: None,
                expected: None,
                trim: None,
                commit: false,
                group,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            };
            [
                (index, command(write.encode(), true)),
                (
                    index + 1,
                    command(bytes::Bytes::from_static(b"record"), false),
                ),
            ]
        })
        .map(|(index, command)| {
            let id = LogIdOf::<ShardTypes>::new(1.into(), index);
            Ok((EntryOf::<ShardTypes>::new_normal(id, command), None))
        })
        .collect();
    futures::stream::iter(entries)
}

/// The table every write folds to, applied in order at the indexes
/// [`group_entries`] gives them from 1.
fn full_fold(writes: &[GroupEntry]) -> GroupTable {
    let mut table = GroupTable::default();
    for (index, write) in (1..).step_by(2).zip(writes) {
        table.apply(1, index, write);
    }
    table
}

/// **A member that installs a snapshot taken above group entries holds the
/// table a member that applied every entry holds.** It has no entry below
/// the snapshot to fold, so the table comes from the snapshot, and the
/// entries above it fold on top. The snapshot is built over a configure and
/// an attempts entry, so it carries settings and counts (`AttemptsKept`
/// and `DurableExclusive` hold across an install).
#[tokio::test]
async fn an_installed_snapshot_carries_the_group_table() {
    let writes = writes();
    let (below, above) = writes.split_at(6);
    let sender_dir = tempdir().expect("dir");
    let (mut sender, sender_groups) = stream_machine(sender_dir.path()).await;
    sender.apply(group_entries(1, below)).await.expect("apply");
    let built = sender
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .expect("build");
    assert_eq!(
        built.meta.last_log_id.map(|id| id.index),
        Some(below.len() as u64 * 2)
    );

    let receiver_dir = tempdir().expect("dir");
    let (mut receiver, receiver_groups) = stream_machine(receiver_dir.path()).await;
    receiver
        .install_snapshot(&built.meta, built.snapshot)
        .await
        .expect("install");
    let first_above = below.len() as u64 * 2 + 1;
    for machine in [&mut sender, &mut receiver] {
        machine
            .apply(group_entries(first_above, above))
            .await
            .expect("apply");
    }
    let full = full_fold(&writes);
    assert_eq!(full.setting("z"), Some(ClaimsSetting::Durable));
    assert_eq!(full.setting("a"), Some(ClaimsSetting::Leader));
    assert_eq!(
        full.group("a")
            .expect("a")
            .attempts
            .iter()
            .collect::<Vec<_>>(),
        [(&6, &2)]
    );
    assert_eq!(receiver_groups.read().table(), &full);
    assert_eq!(sender_groups.read().table(), &full);

    // And a restart of the receiver loads it from the stored snapshot.
    drop(receiver);
    let (_, reopened) = stream_machine(receiver_dir.path()).await;
    assert_eq!(reopened.read().table(), &full_fold(below));
}

/// **A deposed leader that still names trackers installs a stream
/// snapshot.** A partitioned leader can come back below the purge floor
/// before its deposition is handled, so its registry still names the old
/// term's trackers. The install replaces the table and forgets them; it
/// must not stop the member.
#[tokio::test]
async fn a_deposed_member_with_tracked_groups_installs_a_stream_snapshot() {
    let writes = writes();
    let sender_dir = tempdir().expect("dir");
    let (mut sender, _) = stream_machine(sender_dir.path()).await;
    sender
        .apply(group_entries(1, &writes))
        .await
        .expect("apply");
    let built = sender
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .expect("build");

    let receiver_dir = tempdir().expect("dir");
    let (mut receiver, receiver_groups) = stream_machine(receiver_dir.path()).await;
    receiver_groups.write().track("a", CRE, 1);
    receiver
        .install_snapshot(&built.meta, built.snapshot)
        .await
        .expect("install");
    assert_eq!(receiver_groups.read().tracker("a"), None);
    assert_eq!(receiver_groups.read().table(), &full_fold(&writes));
}

/// **A group entry this build cannot read stops the member** rather than
/// leave its table unlike the others'.
#[tokio::test]
async fn a_group_entry_that_does_not_decode_stops_the_apply() {
    let dir = tempdir().expect("dir");
    let (mut machine, groups) = stream_machine(dir.path()).await;
    let mut damaged = entry("a", GroupOp::Advance { cre: CRE, to: 1 })
        .encode()
        .to_vec();
    damaged[0] = 9;
    let command = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 1,
        payload: damaged.into(),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: true,
        publisher: None,
        headers: None,
        written: None,
        cond: None,
    };
    let id = LogIdOf::<ShardTypes>::new(1.into(), 1);
    let entries = [Ok((EntryOf::<ShardTypes>::new_normal(id, command), None))];
    let applied = machine.apply(futures::stream::iter(entries)).await;
    assert!(applied.is_err());
    assert_eq!(groups.read().table(), &GroupTable::default());
}

/// **A group write is refused unless this member leads the term it was
/// decided in, and nothing is appended for it: the next write lands right
/// after the last one, and the term stays open.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_write_outside_its_term_is_refused_and_appends_nothing() {
    let led = led().await;
    let write = entry("a", GroupOp::Advance { cre: CRE, to: 1 });
    let propose = |term| {
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .propose_group(term, 1_700_000_000, &write)
    };
    let first = propose(led.term).await.expect("written");
    for other in [led.term + 1, led.term - 1] {
        let refused = propose(other).await;
        assert!(
            matches!(
                refused,
                Err(GroupWriteError {
                    error: crate::engine::CommitError::LeadershipLost { .. },
                    ..
                })
            ),
            "term {other}: {refused:?}"
        );
    }
    let next = propose(led.term).await.expect("the term is still open");
    assert_eq!(next.generation, led.term);
    assert_eq!(next.end, first.end + 1, "a refused write took an index");
    led.engine
        .shard(&shard(0))
        .expect("a member here")
        .await_commit(next, PATIENCE)
        .await
        .expect("committed");
    let mut cluster = led.cluster;
    cluster.stop().await;
}

/// **A group write this member cannot say it appended ends its term: it
/// stops leading, another member leads a later term, and the shard takes
/// group writes again there.** Only closing the term would leave the
/// shard closed on a member that still leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_ambiguous_group_write_steps_the_leader_down() {
    use std::sync::atomic::Ordering::Relaxed;
    let led = led().await;
    let write = entry("a", GroupOp::Advance { cre: CRE, to: 1 });
    let runtime = led.cluster.runtime(&led.leader.broker);
    let group = runtime.group(&shard(0)).expect("group");
    group.gate.unknown_groups.store(true, Relaxed);
    let unknown = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .propose_group(led.term, 1_700_000_000, &write)
        .await;
    assert!(unknown.is_err(), "{unknown:?}");
    group.gate.unknown_groups.store(false, Relaxed);
    let next = eventually(|| {
        let leader = led.cluster.leader(0)?;
        (leader != led.leader).then_some(leader)
    })
    .await;
    let runtime = led.cluster.runtime(&next.broker);
    let term = eventually(|| runtime.group(&shard(0))?.open_term()).await;
    assert!(term > led.term, "term {term} after {}", led.term);
    let engine = RaftEngine::new(runtime);
    let written = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose_group(term, 1_700_000_000, &write)
        .await
        .expect("the next leader takes group writes");
    engine
        .shard(&shard(0))
        .expect("a member here")
        .await_commit(written, PATIENCE)
        .await
        .expect("committed");
    let mut cluster = led.cluster;
    cluster.stop().await;
}

/// **A group write refused before anything was appended says it cannot
/// commit**: one through a member closed since it was looked up, and one
/// openraft refused on a lapsed lease. The broker answers both retryable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_write_refused_before_its_append_cannot_commit() {
    let mut led = led().await;
    let write = entry("a", GroupOp::Advance { cre: CRE, to: 1 });

    led.cluster.net.cut.lock().extend(BROKERS.map(String::from));
    tokio::time::sleep(timers().election_max + Duration::from_millis(100)).await;
    let lapsed = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .propose_group(led.term, 1_700_000_000, &write)
        .await
        .expect_err("refused");
    assert!(!lapsed.may_commit, "{lapsed:?}");
    assert!(
        matches!(
            lapsed.error,
            crate::engine::CommitError::LeadershipLost {
                detail: "no majority has answered this leader lately, so nothing was written",
                ..
            }
        ),
        "{lapsed:?}"
    );
    led.heal();

    let held = led.engine.shard(&shard(0)).expect("a member here");
    // As a close does first: the registry no longer holds it open.
    held.group.release();
    let no_group = held.propose_group(led.term, 1_700_000_000, &write).await;
    let refused = GroupWriteError {
        error: crate::raft::propose::lost(crate::raft::engine::NO_GROUP),
        may_commit: false,
    };
    assert_eq!(no_group, Err(refused));
    led.cluster.stop().await;
}

/// **A group write the proposer took says it may commit when its wait
/// ends without an answer**, here because the group stopped under it. The
/// broker answers it outcome unknown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_write_stopped_after_it_was_queued_may_commit() {
    let mut led = led().await;
    let write = entry("a", GroupOp::Advance { cre: CRE, to: 1 });
    let group = led
        .cluster
        .runtime(&led.leader.broker)
        .group(&shard(0))
        .expect("group");
    // Cut off past half its lease, the proposer spends a whole lease asking
    // for a majority before it hands openraft the write, so the write sits
    // queued while the group stops.
    led.cluster.net.cut.lock().extend(BROKERS.map(String::from));
    tokio::time::sleep(timers().election_max + Duration::from_millis(100)).await;
    let held = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .propose_group(led.term, 1_700_000_000, &write);
    group.stopped().cancel();
    let stopped = held.await;
    assert!(
        matches!(
            stopped,
            Err(GroupWriteError {
                may_commit: true,
                ..
            })
        ),
        "{stopped:?}"
    );
    led.heal();
    led.cluster.stop().await;
}

/// **A voter's snapshot at a re-form's gap end holds the stream shard's
/// group table as of the base.** One member folds from a snapshot part
/// way, the others from their whole log, and all store the same bytes:
/// the table the group folded, at the gap's end, with the new voters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_re_forms_gap_snapshot_folds_the_group_table_through_the_base() {
    let led = led().await;
    let mut last = 0;
    for write in &writes() {
        let written = led
            .engine
            .shard(&shard(0))
            .expect("a member here")
            .propose_group(led.term, 1_700_000_000, write)
            .await
            .expect("written");
        led.engine
            .shard(&shard(0))
            .expect("a member here")
            .await_commit(written, PATIENCE)
            .await
            .expect("committed");
        last = written.end - 1;
    }
    let mut cluster = led.cluster;
    let folded = eventually(|| {
        let tables: Vec<_> = BROKERS
            .iter()
            .map(|broker| table_on(&cluster, broker))
            .collect();
        tables
            .iter()
            .all(|table| table.applied() == last)
            .then(|| tables[0].clone())
    })
    .await;
    cluster.snapshot("b", 0, last - 3).await;
    let base = eventually(|| {
        BROKERS
            .iter()
            .map(|broker| cluster.last_applied(broker, 0))
            .collect::<Option<Vec<_>>>()
            .filter(|applied| applied.windows(2).all(|pair| pair[0] == pair[1]))
            .map(|applied| applied[0])
    })
    .await;
    cluster.stop().await;

    let gap_end = LogPoint {
        term: base.term,
        index: Index::new(base.index.get() + 100),
    };
    let voters: BTreeSet<_> = [MemberId::new("a", 9), MemberId::new("d", 4)].into();
    let mut stored = Vec::new();
    for broker in BROKERS {
        let snapshot = super::super::machine::gap_snapshot_in(
            &cluster.dir(broker, 0),
            &log_config(),
            ShardKind::Stream,
            &voters,
            Some(base),
            gap_end,
            false,
        )
        .await
        .unwrap_or_else(|err| panic!("{broker}: {err}"));
        let data =
            super::super::stream_snapshot::StreamSnapshot::decode(&snapshot.data).expect("decode");
        assert_eq!(data.groups, folded, "{broker}");
        let membership = super::super::machine::snapshot_membership(&snapshot.meta)
            .expect("meta")
            .expect("a membership");
        assert_eq!(
            membership,
            (gap_end.index.get(), vec![voters.clone()]),
            "{broker}"
        );
        stored.push(snapshot);
    }
    assert!(stored.windows(2).all(|pair| pair[0] == pair[1]));
}

/// **Group writes proposed as one are appended at consecutive indexes and
/// fold in the order given.** A consumer group's settle relies on it: its
/// finish, ack and advance go out as one write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_writes_proposed_together_fold_in_order() {
    let led = led().await;
    let groups = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .groups()
        .expect("groups");
    let writes = writes();
    let written = led
        .engine
        .shard(&shard(0))
        .expect("a member here")
        .propose_groups(led.term, 1_700_000_000, &writes)
        .await
        .expect("written");
    led.engine
        .shard(&shard(0))
        .expect("a member here")
        .await_commit(written, PATIENCE)
        .await
        .expect("committed");
    let last = written.end - 1;
    let folded = groups.read().table().clone();
    assert_eq!(folded.applied(), last);
    let a = folded.group("a").expect("a");
    assert_eq!(a.cursor, 5);
    assert_eq!(a.dead.iter().copied().collect::<Vec<_>>(), [3]);
    assert_eq!(a.redriven.iter().copied().collect::<Vec<_>>(), [2]);
    // Deleted after it was created: in the order given.
    assert!(folded.group("b").is_none());
    assert_eq!(folded.group("c").expect("c").cursor, 4);
    // The delete was second to last, one index below the seek.
    assert_eq!(folded.last_delete(), last - 1);
    let mut cluster = led.cluster;
    cluster.stop().await;
}
