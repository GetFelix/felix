//! The offset-rule marker on a running group: who proposes it, where it
//! lands, and what the entries after it take. See `docs/per-shard-raft.md`,
//! "The offset rule".

use super::*;
use felix_storage::log::Index;

/// Let every broker's members carry snapshot offsets, and so propose the
/// marker, when `finalized`. Set before the groups open.
fn finalized(cluster: &Cluster, finalized: bool) {
    for runtime in cluster.runtimes() {
        runtime.carry_snapshot_offsets_when(move || finalized);
    }
}

fn switched(cluster: &Cluster, broker: &str, n: u32) -> bool {
    let group = cluster.runtime(broker).group(&shard(n)).expect("group");
    group.commits().borrow().switched()
}

/// The index of the marker in `broker`'s log of group `n`, which holds
/// every entry: the first one the next entry is switched after.
fn marker_index(cluster: &Cluster, broker: &str, n: u32) -> Option<u64> {
    let log = &cluster.logs[&(broker.to_string(), n)];
    let (next, _) = log.next_position();
    (0..next.get())
        .find(|&index| log.switched_after(Index::new(index)).expect("read") == Some(true))
}

/// The offsets the entry at `index` takes in `broker`'s log of group `n`.
fn taken(cluster: &Cluster, broker: &str, n: u32, index: u64) -> u64 {
    let log = &cluster.logs[&(broker.to_string(), n)];
    let at = |index| log.start_of(index).expect("read").expect("held").end;
    at(Index::new(index + 1)) - at(Index::new(index))
}

/// **A finalized fleet switches once, at one index on every member.** The
/// leader proposes the marker once its term is open. A later leader's blank
/// takes no offset on any member, a second marker changes nothing, and the
/// commit table counts the same end as the log everywhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalized_fleet_switches_at_one_index_and_blanks_after_take_no_offset() {
    let mut cluster = Cluster::new(true);
    finalized(&cluster, true);
    cluster.form(0).await;
    eventually(|| {
        BROKERS
            .iter()
            .all(|broker| switched(&cluster, broker, 0))
            .then_some(())
    })
    .await;
    let at = marker_index(&cluster, "a", 0).expect("a marker");
    for broker in BROKERS {
        assert_eq!(marker_index(&cluster, broker, 0), Some(at), "{broker}");
        assert_eq!(taken(&cluster, broker, 0, at), 0, "the marker takes none");
    }

    // A new leader's blank, after the marker.
    let old = cluster.elected(0).await;
    down(&cluster, &old.broker, true);
    let new = cluster.elected(0).await;
    assert_ne!(new, old);
    let record_at = cluster.write(0, b"after the change").await;
    down(&cluster, &old.broker, false);
    // A second marker, then a record.
    let group = cluster
        .runtime(&new.broker)
        .group(&shard(0))
        .expect("group");
    let again = group
        .raft()
        .client_write(Command::offset_rule_marker())
        .await
        .expect("a second marker")
        .log_id
        .index;
    let last = cluster.write(0, b"after the second marker").await;
    cluster.committed_everywhere(0, last).await;
    for broker in BROKERS {
        eventually(|| (cluster.last_applied(broker, 0)?.index >= Index::new(last)).then_some(()))
            .await;
        assert_eq!(
            taken(&cluster, broker, 0, record_at - 1),
            0,
            "{broker}: the blank"
        );
        assert_eq!(
            taken(&cluster, broker, 0, record_at),
            1,
            "{broker}: the record"
        );
        assert_eq!(
            taken(&cluster, broker, 0, again),
            0,
            "{broker}: the second marker"
        );
        let log = &cluster.logs[&(broker.to_string(), 0)];
        let group = cluster.runtime(broker).group(&shard(0)).expect("group");
        assert_eq!(
            group.commits().borrow().applied_end(),
            log.next_position().1,
            "{broker}: the commit table and the log agree"
        );
    }
    cluster.stop().await;
}

/// **A fleet that has not finalized never proposes the marker.** Old
/// builds would refuse it, so every entry keeps taking one offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unfinalized_fleet_never_proposes_the_marker() {
    let mut cluster = Cluster::new(true);
    finalized(&cluster, false);
    cluster.form(0).await;
    let last = cluster.write(0, b"a record").await;
    cluster.committed_everywhere(0, last).await;
    // Several of the leader's ticks.
    tokio::time::sleep(Duration::from_millis(1500)).await;
    for broker in BROKERS {
        assert!(!switched(&cluster, broker, 0), "{broker}");
        assert_eq!(marker_index(&cluster, broker, 0), None, "{broker}");
        let log = &cluster.logs[&(broker.to_string(), 0)];
        let (next, offset) = log.next_position();
        assert_eq!(offset, next.get(), "{broker}: every entry took one offset");
    }
    cluster.stop().await;
}

/// A conditional piece of a batch of `len` expected at `expected`.
fn piece(
    index: u64,
    expected: u64,
    position: u32,
    len: u32,
) -> openraft::type_config::alias::EntryOf<ShardTypes> {
    use openraft::entry::RaftEntry;
    let mut command = Command::offset_rule_marker();
    command.offset_rule = false;
    command.payload = Bytes::from_static(b"piece");
    command.expected = Some(expected);
    command.cond = Some(super::super::types::CondPlace { position, len });
    openraft::type_config::alias::EntryOf::<ShardTypes>::new_normal(log_id(index), command)
}

fn log_id(index: u64) -> openraft::type_config::alias::LogIdOf<ShardTypes> {
    openraft::type_config::alias::LogIdOf::<ShardTypes>::new(2u64.into(), index)
}

async fn append(
    raft: &mut felix_storage::raft_log::RaftLog<ShardTypes, ShardCodec, FrameStore>,
    entries: Vec<openraft::type_config::alias::EntryOf<ShardTypes>>,
) {
    use openraft::storage::{IOFlushed, RaftLogStorage};
    use openraft::type_config::TypeConfigExt;
    let (tx, rx) = ShardTypes::oneshot();
    raft.append(entries, IOFlushed::signal(tx))
        .await
        .expect("append");
    rx.await.expect("callback").expect("flush");
}

/// Which of the entries `from..to` hold a record, as stored.
async fn kept(
    raft: &mut felix_storage::raft_log::RaftLog<ShardTypes, ShardCodec, FrameStore>,
    from: u64,
    to: u64,
) -> Vec<bool> {
    use openraft::storage::{RaftLogReader, RaftLogStorage};
    raft.get_log_reader()
        .await
        .try_get_log_entries(from..to)
        .await
        .expect("read")
        .iter()
        .map(|entry| matches!(entry.payload, openraft::EntryPayload::Normal(_)))
        .collect()
}

/// **A conditional batch is kept as one run from its first piece.** Past
/// the marker a missed piece takes no offset, so the piece after it can
/// sit at its own expected offset. A batch whose first piece misses by
/// one keeps none of it, and a batch whose first piece is kept keeps
/// nothing after an entry that cuts it, though the next piece then lands
/// at its expected offset. Offsets here are not indexes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_conditional_batch_past_the_marker_is_kept_as_one_run() {
    use openraft::entry::RaftEntry;
    use openraft::type_config::alias::EntryOf;
    let dir = tempfile::tempdir().expect("dir");
    let disk = open_log(dir.path(), "a", 0, log_config());
    let mut raft = felix_storage::raft_log::RaftLog::on_frames(
        disk.clone(),
        ShardCodec,
        felix_storage::raft_log::TailBudget::process(),
    )
    .expect("raft log");
    // A blank at 0, offset 0, and the marker at 1, which takes none.
    append(
        &mut raft,
        vec![
            EntryOf::<ShardTypes>::new_blank(log_id(0)),
            EntryOf::<ShardTypes>::new_normal(log_id(1), Command::offset_rule_marker()),
        ],
    )
    .await;
    assert_eq!(disk.next_position(), (Index::new(2), 1));

    // Expected at 0, its first piece lands at 1 and misses; the second
    // would sit at 1 = 0 + 1, the third at 2.
    append(
        &mut raft,
        (0..3)
            .map(|at| piece(2 + u64::from(at), 0, at, 3))
            .collect(),
    )
    .await;
    assert_eq!(kept(&mut raft, 2, 5).await, [false, false, false]);
    assert_eq!(
        disk.next_position(),
        (Index::new(5), 1),
        "missed pieces take no offset"
    );

    // Expected at 1: the first piece lands; a blank cuts the batch, and the
    // second piece then sits at 2 = 1 + 1. One entry per append, so the
    // piece below is read back from the log.
    append(&mut raft, vec![piece(5, 1, 0, 3)]).await;
    append(&mut raft, vec![EntryOf::<ShardTypes>::new_blank(log_id(6))]).await;
    append(&mut raft, vec![piece(7, 1, 1, 3)]).await;
    append(&mut raft, vec![piece(8, 1, 2, 3)]).await;
    assert_eq!(kept(&mut raft, 5, 9).await, [true, false, false, false]);
    assert_eq!(disk.next_position(), (Index::new(9), 2));

    // A whole batch, one piece per append, is kept.
    append(&mut raft, vec![piece(9, 2, 0, 2)]).await;
    append(&mut raft, vec![piece(10, 2, 1, 2)]).await;
    assert_eq!(kept(&mut raft, 9, 11).await, [true, true]);
    assert_eq!(disk.next_position(), (Index::new(11), 4));
    disk.close().await.expect("close");
}

/// **A backup point past the marker ends at the offset the log gives.**
/// A new leader's blank took none, so one past the acknowledged index is
/// past the end, and a restore at it would find no entry starting there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_point_past_the_marker_ends_where_the_log_does() {
    let mut cluster = Cluster::new(true);
    finalized(&cluster, true);
    cluster.form(0).await;
    eventually(|| {
        BROKERS
            .iter()
            .all(|broker| switched(&cluster, broker, 0))
            .then_some(())
    })
    .await;
    let old = cluster.elected(0).await;
    down(&cluster, &old.broker, true);
    let new = cluster.elected(0).await;
    let last = cluster.write(0, b"after the change").await;
    down(&cluster, &old.broker, false);
    cluster.committed_everywhere(0, last).await;

    let log = &cluster.logs[&(new.broker.to_string(), 0)];
    let (next, end) = log.next_position();
    assert_eq!(next, Index::new(last + 1));
    assert!(
        end < next.get(),
        "blanks took no offset: {end} vs index {next}"
    );
    let runtime = cluster.runtime(&new.broker);
    let (term, acked, at) = eventually(|| {
        runtime
            .led_acked_end(&shard(0))
            .filter(|(_, acked, _)| acked.index == Index::new(last))
    })
    .await;
    assert_eq!(acked.term, term);
    assert_eq!(at, end, "the point is the log's offset after the entry");
    cluster.stop().await;
}

/// Stop `broker`'s member of group 0 and start it again on its log.
async fn restart(cluster: &mut Cluster, broker: &str) {
    let runtime = cluster.runtime(broker);
    assert!(runtime.close(&shard(0)).await);
    let log = cluster.logs.remove(&(broker.to_string(), 0)).expect("log");
    log.close().await.expect("close");
    let log = open_log(cluster.root.path(), broker, 0, log_config());
    cluster.logs.insert((broker.into(), 0), log.clone());
    runtime.open(group(0), 1, log).await.expect("reopen");
}

/// **A purge, an install and a restart across the marker keep the rule.**
/// Two members snapshot and purge past the marker and a second marker,
/// which took no offset; the snapshot says it is switched. The third,
/// cut off before the marker, installs it and resumes at the leader's
/// offset, switched, and keeps both across a restart, so its next blank
/// takes no offset either.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purge_an_install_and_a_restart_across_the_marker_keep_the_rule() {
    use openraft::type_config::alias::{LeaderIdOf, VoteOf};
    use openraft::vote::{RaftLeaderId, RaftVote};

    let mut cluster = Cluster::new(true);
    finalized(&cluster, false);
    cluster.form(0).await;
    let leader = cluster.elected(0).await;
    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");
    let first = cluster.write(0, b"before the marker").await;
    cluster.committed_everywhere(0, first).await;
    cluster.net.cut.lock().insert(behind.into());

    let group = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let write = |command| {
        let group = group.clone();
        async move {
            group
                .raft()
                .client_write(command)
                .await
                .expect("written")
                .log_id
                .index
        }
    };
    write(Command::offset_rule_marker()).await;
    let again = write(Command::offset_rule_marker()).await;
    let last = cluster.write(0, b"after the marker").await;
    let leader_log = &cluster.logs[&(leader.broker.to_string(), 0)];
    let (next, end) = leader_log.next_position();
    assert_eq!(
        (next, end),
        (Index::new(last + 1), last - 1),
        "neither marker took one"
    );
    assert_eq!(taken(&cluster, &leader.broker, 0, again), 0);

    let holders: Vec<_> = BROKERS.iter().filter(|b| **b != behind).collect();
    for broker in &holders {
        eventually(|| (cluster.last_applied(broker, 0)?.index >= Index::new(last)).then_some(()))
            .await;
        cluster.snapshot(broker, 0, last).await;
        let member = cluster.runtime(broker).group(&shard(0)).expect("group");
        member
            .raft()
            .trigger()
            .purge_log(last)
            .await
            .expect("purge");
        let purged = eventually(|| cluster.purged(broker, 0).filter(|at| *at >= last));
        assert_eq!(purged.await, last);
    }
    let snapshot = group.raft().get_snapshot().await.expect("read");
    let snapshot = snapshot.expect("snapshot");
    let carried = crate::raft::stream_snapshot_end(&snapshot.snapshot.bytes).expect("carried");
    assert_eq!((carried.end, carried.switched), (end, true));

    // What a leader whose log is purged past a member sends it.
    let leads = LeaderIdOf::<ShardTypes>::new(group.status().term, leader.clone());
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true);
    let installing = cluster.runtime(behind).group(&shard(0)).expect("group");
    installing
        .raft()
        .install_full_snapshot(vote, snapshot)
        .await
        .expect("install");
    let table = installing.commits().borrow().clone();
    assert_eq!(table.applied().map(|at| at.index), Some(Index::new(last)));
    assert_eq!(table.applied_end(), end);
    assert!(table.switched(), "the installed snapshot is switched");

    restart(&mut cluster, behind).await;
    let member = cluster.runtime(behind).group(&shard(0)).expect("group");
    let table = member.commits().borrow().clone();
    assert_eq!(table.applied_end(), end, "resumed at the snapshot's offset");
    assert!(table.switched(), "resumed switched");

    // Its log holds nothing past the snapshot, and its next entry is
    // switched, so a blank there takes no offset.
    let log = &cluster.logs[&(behind.to_string(), 0)];
    assert_eq!(log.next_position(), (Index::new(last + 1), end));
    assert_eq!(log.empty_rule(), Some(true));
    cluster.stop().await;
}

/// **Members past the marker restart, lead, and catch a follower up from
/// their segments.** Blanks past the marker took no offset, so offsets sit
/// below indexes. A restart empties a member's tail cache, so it opens and
/// then serves the follower it left behind by reading its segments, which
/// must step by index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_past_the_marker_restart_lead_and_serve_a_follower_from_segments() {
    let mut cluster = Cluster::new(true);
    finalized(&cluster, true);
    cluster.form(0).await;
    eventually(|| {
        BROKERS
            .iter()
            .all(|broker| switched(&cluster, broker, 0))
            .then_some(())
    })
    .await;
    // A new leader's blank takes no offset.
    let old = cluster.elected(0).await;
    down(&cluster, &old.broker, true);
    let leader = cluster.elected(0).await;
    let first = cluster.write(0, b"after the change").await;
    down(&cluster, &old.broker, false);
    cluster.committed_everywhere(0, first).await;

    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");
    cluster.net.cut.lock().insert(behind.into());
    let written = cluster.write(0, b"while one is cut off").await;
    let log = &cluster.logs[&(leader.broker.to_string(), 0)];
    let (next, end) = log.next_position();
    assert!(
        end < next.get(),
        "blanks took no offset: {end} vs index {next}"
    );

    let holders: Vec<&str> = BROKERS.iter().copied().filter(|b| *b != behind).collect();
    for broker in &holders {
        eventually(|| {
            (cluster.last_applied(broker, 0)?.index >= Index::new(written)).then_some(())
        })
        .await;
    }
    for broker in &holders {
        restart(&mut cluster, broker).await;
        cluster.elected(0).await;
    }
    let after = cluster.write(0, b"after the restarts").await;
    let leads = cluster.elected(0).await;
    assert_ne!(&*leads.broker, behind, "a restarted member leads");

    cluster.net.cut.lock().remove(behind);
    cluster.committed_everywhere(0, after).await;
    eventually(|| (cluster.last_applied(behind, 0)?.index >= Index::new(after)).then_some(()))
        .await;
    let log = &cluster.logs[&(behind.to_string(), 0)];
    let member = cluster.runtime(behind).group(&shard(0)).expect("group");
    assert_eq!(
        member.commits().borrow().applied_end(),
        log.next_position().1,
        "the caught-up follower's commit table and log agree"
    );
    cluster.stop().await;
}

/// **A stream member with no end for its applied entry fails its open.**
/// Neither the log nor a snapshot says where the entry ends, and one past
/// its index holds only below the marker. A cache shard's offsets are its
/// indexes, so it still opens there.
#[test]
fn a_stream_applied_entry_with_no_end_fails_the_open() {
    let at = Some(felix_storage::raft_log::LogPoint {
        term: 1,
        index: Index::new(9),
    });
    let end = |kind| super::super::machine::applied_end(None, at, None, kind);
    assert!(end(crate::ShardKind::Stream).is_err());
    assert_eq!(end(crate::ShardKind::Cache).expect("end"), 10);
}
