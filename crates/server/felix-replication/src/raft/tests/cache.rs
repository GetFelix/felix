//! A cache shard's group: every member folds the same entries into the
//! same state, and a snapshot carries it across a restart and to a member
//! that is behind.

use super::super::cache::{Answer, CacheCommand, Condition, Request};
use super::*;
use crate::engine::CommitError;
use felix_storage::log::Index;

const N: u32 = CACHE;

fn request(sequence: u64) -> Request {
    Request {
        producer: 7,
        sequence,
        floor: 0,
    }
}

fn put(key: &str, value: &'static [u8], sequence: u64) -> CacheCommand {
    CacheCommand::Put {
        key: key.into(),
        value: Bytes::from_static(value),
        expires_at: 0,
        cond: Condition::None,
        request: request(sequence),
    }
}

fn add(key: &str, delta: i64, sequence: u64) -> CacheCommand {
    CacheCommand::Add {
        key: key.into(),
        delta,
        request: request(sequence),
    }
}

/// Commit `command` stamped `stamp` through the group and return its index.
/// A leader whose lease ran out under load forwards the write, so it retries
/// against whoever leads next until `PATIENCE` is spent.
async fn write(cluster: &Cluster, stamp: u64, command: CacheCommand) -> u64 {
    let command = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: stamp,
        payload: command.encode(),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };
    let deadline = tokio::time::Instant::now() + PATIENCE;
    loop {
        let leader = cluster.elected(N).await;
        let member = cluster
            .runtime(&leader.broker)
            .group(&shard(N))
            .expect("group");
        match member.raft().client_write(command.clone()).await {
            Ok(written) => return written.log_id.index,
            Err(openraft::error::RaftError::APIError(
                openraft::error::ClientWriteError::ForwardToLeader(_),
            )) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("write: {error:?}"),
        }
    }
}

fn state(cluster: &Cluster, broker: &str) -> Bytes {
    let member = cluster.runtime(broker).group(&shard(N)).expect("group");
    member.cache().read().snapshot()
}

/// Wait until every member holds the state the leader holds.
async fn agreed(cluster: &Cluster) -> Bytes {
    agreed_among(cluster, &BROKERS).await
}

/// Wait until `brokers` all hold the same state.
async fn agreed_among(cluster: &Cluster, brokers: &[&str]) -> Bytes {
    eventually(|| {
        let first = state(cluster, brokers[0]);
        brokers
            .iter()
            .all(|broker| state(cluster, broker) == first)
            .then_some(first)
    })
    .await
}

/// A member that restarts holds what its snapshot held plus the entries
/// above it, which is what it held before. A snapshot with no data, or one
/// whose entries were applied again from the start, would not add up.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_resumes_from_its_snapshot() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    write(&cluster, 10, put("k", b"one", 1)).await;
    write(&cluster, 20, add("n", 5, 2)).await;
    let mid = write(&cluster, 30, put("gone", b"x", 3)).await;
    cluster.committed_everywhere(N, mid).await;
    for broker in BROKERS {
        cluster.snapshot(broker, N, mid).await;
    }
    write(&cluster, 40, add("n", 2, 4)).await;
    let last = write(&cluster, 50, put("k", b"two", 5)).await;
    cluster.committed_everywhere(N, last).await;
    let before = agreed(&cluster).await;
    let leader = cluster.elected(N).await;
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(N))
        .expect("group");
    assert_eq!(member.cache().read().sum("n"), Some(7));
    assert_eq!(
        member.cache().read().answer(7, 5),
        Some(Answer::Written { version: last })
    );

    cluster.stop().await;
    cluster.start(true);
    cluster.open(N).await;
    cluster.elected(N).await;
    for broker in BROKERS {
        eventually(|| (state(&cluster, broker) == before).then_some(())).await;
    }
    cluster.stop().await;
}

/// A member that installs its leader's snapshot holds the leader's state as
/// of it, the answers included, so a retry that reaches it later is not
/// applied twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_installs_a_snapshot_holds_its_state_and_answers() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let first = write(&cluster, 10, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, first).await;
    let leader = cluster.elected(N).await;
    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");
    cluster.net.cut.lock().insert(behind.into());
    write(&cluster, 20, add("n", 5, 2)).await;
    let last = write(&cluster, 30, put("k", b"two", 3)).await;
    let leader = cluster.elected(N).await;
    cluster.snapshot(&leader.broker, N, last).await;
    let leading = cluster
        .runtime(&leader.broker)
        .group(&shard(N))
        .expect("group");
    let snapshot = leading.raft().get_snapshot().await.expect("read");
    let snapshot = snapshot.expect("snapshot");
    let data = snapshot.snapshot.bytes.clone();
    assert_ne!(state(&cluster, behind), data);

    let leads = LeaderIdOf::<ShardTypes>::new(leading.status().term, leader.clone());
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true);
    let member = cluster.runtime(behind).group(&shard(N)).expect("group");
    member
        .raft()
        .install_full_snapshot(vote, snapshot)
        .await
        .expect("install");
    eventually(|| (state(&cluster, behind) == data).then_some(())).await;
    assert_eq!(
        member.cache().read().answer(7, 3),
        Some(Answer::Written { version: last })
    );
    cluster.stop().await;
}

/// One settable clock for every broker, so whoever leads stamps by it.
fn clocked(cluster: &Cluster, at: u64) -> Arc<std::sync::atomic::AtomicU64> {
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(at));
    for runtime in cluster.runtimes() {
        let clock = Arc::clone(&clock);
        runtime.set_clock(Arc::new(move || {
            clock.load(std::sync::atomic::Ordering::Relaxed)
        }));
    }
    clock
}

async fn leading(cluster: &Cluster) -> (RaftEngine, Arc<super::super::group::Group>) {
    let leader = cluster.elected(N).await;
    let runtime = cluster.runtime(&leader.broker);
    let group = runtime.group(&shard(N)).expect("group");
    eventually(|| group.open_term()).await;
    (RaftEngine::new(runtime), group)
}

/// A leader whose clock is behind the entries it inherited stamps above
/// them. The first entry here is written with its stamp given, as another
/// leader's would arrive.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_stamps_above_an_inherited_tail() {
    let mut cluster = Cluster::new(true);
    clocked(&cluster, 5);
    cluster.form(N).await;
    let (engine, group) = leading(&cluster).await;
    let inherited = write(&cluster, 1_000, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, inherited).await;
    let answer = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(put("k", b"two", 2), 0, PATIENCE)
        .await
        .expect("write");
    assert!(matches!(answer, Answer::Written { .. }));
    assert_eq!(group.cache().read().time(), 1_000);
    cluster.stop().await;
}

/// A write stamped while this member led one term is not appended once it
/// leads another: the leader in between may have written later stamps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stamp_taken_in_one_term_is_not_written_in_another() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (_, group) = leading(&cluster).await;
    let term = group.open_term().expect("open");
    let command = |sequence| Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 10,
        payload: put("k", b"one", sequence).encode(),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };
    assert!(!group.write_in_term(command(1), term - 1).await);
    assert!(group.write_in_term(command(2), term).await);
    assert_eq!(group.cache().read().answer(7, 1), None);
    assert!(group.cache().read().answer(7, 2).is_some());
    cluster.stop().await;
}

/// A value the leader's clock says has expired is not read, and its delete
/// is committed: a leader with a slower clock does not find it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_key_is_deleted_for_every_member_before_it_reads_absent() {
    let mut cluster = Cluster::new(true);
    let clock = clocked(&cluster, 100);
    cluster.form(N).await;
    let (engine, _) = leading(&cluster).await;
    engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(put("k", b"one", 1), 50, PATIENCE)
        .await
        .expect("write");
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_read("k", PATIENCE)
        .await;
    assert!(read.expect("read").is_some());
    clock.store(200, std::sync::atomic::Ordering::Relaxed);
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_read("k", PATIENCE)
        .await;
    assert_eq!(read.expect("read"), None);
    clock.store(100, std::sync::atomic::Ordering::Relaxed);
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_read("k", PATIENCE)
        .await;
    assert_eq!(read.expect("read"), None);
    let empty = agreed(&cluster).await;
    assert_eq!(state(&cluster, BROKERS[0]), empty);
    cluster.stop().await;
}

/// The leader deletes an expired value with nobody reading it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_key_is_deleted_with_no_reader() {
    let mut cluster = Cluster::new(true);
    let clock = clocked(&cluster, 100);
    cluster.form(N).await;
    let (engine, group) = leading(&cluster).await;
    engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(put("k", b"one", 1), 50, PATIENCE)
        .await
        .expect("write");
    clock.store(200, std::sync::atomic::Ordering::Relaxed);
    // An applied entry wakes the expiry task, as any write would.
    engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(add("n", 1, 2), 0, PATIENCE)
        .await
        .expect("write");
    let sum = engine
        .shard(&shard(N))
        .expect("a member here")
        .counter_read("n", PATIENCE)
        .await;
    assert_eq!(sum.expect("read"), Some(1));
    eventually(|| group.cache().read().next_expiry().is_none().then_some(())).await;
    cluster.stop().await;
}

/// A clock of its own for each broker.
fn clocks(cluster: &Cluster, at: u64) -> HashMap<&'static str, Arc<std::sync::atomic::AtomicU64>> {
    let clock = |broker: &&'static str| {
        let clock = Arc::new(std::sync::atomic::AtomicU64::new(at));
        let read = Arc::clone(&clock);
        cluster.runtime(broker).set_clock(Arc::new(move || {
            read.load(std::sync::atomic::Ordering::Relaxed)
        }));
        (*broker, clock)
    };
    BROKERS.iter().map(clock).collect()
}

/// Nothing reaches `broker` and nothing is heard from it.
fn cut_off(cluster: &Cluster, broker: &str) {
    cluster.net.cut.lock().insert(broker.into());
    cluster.net.muted.lock().insert(broker.into());
}

fn joined(cluster: &Cluster, broker: &str) {
    cluster.net.cut.lock().remove(broker);
    cluster.net.muted.lock().remove(broker);
}

/// A leader that wins an election stamps above what the leader before it
/// wrote, though its own clock is far behind that leader's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_elected_leader_with_a_slow_clock_stamps_above_the_last_leaders_entries() {
    use std::sync::atomic::Ordering::Relaxed;
    let mut cluster = Cluster::new(true);
    let clocks = clocks(&cluster, 100);
    cluster.form(N).await;
    let (engine, first) = leading(&cluster).await;
    clocks[&*first.member.broker].store(10_000, Relaxed);
    engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(put("k", b"one", 1), 0, PATIENCE)
        .await
        .expect("write");
    assert_eq!(first.cache().read().time(), 10_000);

    cut_off(&cluster, &first.member.broker);
    let (engine, second) = leading(&cluster).await;
    assert_ne!(second.member, first.member);
    let answer = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(put("k", b"two", 2), 0, PATIENCE)
        .await
        .expect("write");
    assert!(matches!(answer, Answer::Written { .. }));
    assert!(second.cache().read().time() >= 10_000);
    cluster.stop().await;
}

/// A write is stamped while its member leads, the member is deposed before
/// openraft is handed the write, and it is elected again. The leader in
/// between wrote a later stamp, so the write must not be appended now: it
/// would land below that entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_stamped_before_a_deposal_is_not_written_after_a_re_election() {
    use std::sync::atomic::Ordering::Relaxed;
    let mut cluster = Cluster::new(true);
    let clocks = clocks(&cluster, 100);
    cluster.form(N).await;
    let (engine, first) = leading(&cluster).await;
    let term = first.open_term().expect("open");

    let gate = Arc::clone(&first.gate);
    let shut = gate.shut.lock().await;
    let stamped = gate.stamped.load(Relaxed);
    let held = RaftEngine::new(cluster.runtime(&first.member.broker));
    let held = tokio::spawn(async move {
        held.shard(&shard(N))
            .expect("a member here")
            .cache_write(put("k", b"held", 1), 0, PATIENCE)
            .await
    });
    eventually(|| (gate.stamped.load(Relaxed) > stamped).then_some(())).await;

    cut_off(&cluster, &first.member.broker);
    let (between, second) = leading(&cluster).await;
    assert_ne!(second.member, first.member);
    clocks[&*second.member.broker].store(10_000, Relaxed);
    between
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(put("k", b"between", 2), 0, PATIENCE)
        .await
        .expect("write");
    joined(&cluster, &first.member.broker);
    agreed(&cluster).await;
    let to = first.member.clone();
    let transfer = second.raft().trigger().transfer_leader(to).await;
    transfer.expect("transfer");
    eventually(|| first.open_term().filter(|open| *open > term)).await;

    drop(shut);
    // Queued behind the held write, so it is answered after it.
    engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(add("n", 1, 3), 0, PATIENCE)
        .await
        .expect("write");
    assert!(held.await.expect("task").is_err());
    {
        let cache = first.cache().read();
        assert_eq!(cache.answer(7, 1), None);
        assert!(cache.time() >= 10_000);
    }
    cluster.stop().await;
}

/// **A cache write a leader with a lapsed lease refuses is told as not
/// appended**, so the client may send it again. Nothing reaches anybody, so
/// no member is elected meanwhile and only the lease refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_write_refused_on_a_lapsed_lease_is_not_appended() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (engine, leader) = leading(&cluster).await;
    let last_index = || {
        let runtime = cluster.runtime(&leader.member.broker);
        runtime.status(&shard(N)).expect("status").last_index
    };
    let last = last_index();
    cluster.net.cut.lock().extend(BROKERS.map(String::from));
    tokio::time::sleep(timers().election_max + Duration::from_millis(100)).await;

    let refused = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(add("n", 1, 1), 0, PATIENCE)
        .await;
    assert!(
        matches!(refused, Err(CommitError::NotAppended { .. })),
        "{refused:?}"
    );
    assert_eq!(last_index(), last);
    cluster.net.cut.lock().clear();
    cluster.stop().await;
}

/// **A cache write its leader appended and then lost the shard over is not
/// told as not appended**: the entry was in a log, and a re-send could apply
/// it twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_write_appended_then_lost_is_not_told_as_not_appended() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (_, first) = leading(&cluster).await;
    let last_index = |cluster: &Cluster| {
        let runtime = cluster.runtime(&first.member.broker);
        runtime.status(&shard(N)).expect("status").last_index
    };
    let last = last_index(&cluster);

    // Cut off while its lease still holds, so openraft appends the write.
    cut_off(&cluster, &first.member.broker);
    let held = RaftEngine::new(cluster.runtime(&first.member.broker));
    let held = tokio::spawn(async move {
        held.shard(&shard(N))
            .expect("a member here")
            .cache_write(add("n", 1, 1), 0, PATIENCE)
            .await
    });
    eventually(|| (last_index(&cluster) > last).then_some(())).await;

    let (_, second) = leading(&cluster).await;
    assert_ne!(second.member, first.member);
    joined(&cluster, &first.member.broker);
    let lost = held.await.expect("task");
    assert!(
        matches!(lost, Err(CommitError::LeadershipLost { .. })),
        "{lost:?}"
    );
    cluster.stop().await;
}

/// A read does not look at the leader's state until the leader has applied
/// what was committed when a majority confirmed it leads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_waits_until_the_leader_has_applied_what_is_committed() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (engine, group) = leading(&cluster).await;
    let first = write(&cluster, 10, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, first).await;

    let held = Arc::clone(&group.apply_hold).lock_owned().await;
    let second = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 20,
        payload: put("k", b"two", 2).encode(),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };
    let raft = group.raft().clone();
    let writing = tokio::spawn(async move { raft.client_write(second).await.is_ok() });
    // Committed by the followers; the leader cannot apply it yet.
    eventually(|| (group.status().committed > Some(first)).then_some(())).await;
    let raft = engine.shard(&shard(N)).expect("a member here");
    let read = raft.cache_read("k", PATIENCE);
    let read = tokio::time::timeout(Duration::from_millis(500), read).await;
    assert!(read.is_err(), "the read did not wait: {read:?}");

    drop(held);
    assert!(writing.await.expect("task"));
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_read("k", PATIENCE)
        .await;
    let (value, _) = read.expect("read").expect("a value");
    assert_eq!(&value[..], b"two");
    cluster.stop().await;
}

/// A read waits for the leader's apply as long as its caller allows, not
/// for the read-index round's own patience.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_read_whose_apply_lags_past_the_election_timeout_waits_out_its_own_deadline() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (engine, group) = leading(&cluster).await;
    let first = write(&cluster, 10, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, first).await;

    let held = Arc::clone(&group.apply_hold).lock_owned().await;
    let second = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 20,
        payload: put("k", b"two", 2).encode(),
        producer: None,
        expected: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
        written: None,
    };
    let raft = group.raft().clone();
    let writing = tokio::spawn(async move { raft.client_write(second).await.is_ok() });
    eventually(|| (group.status().committed > Some(first)).then_some(())).await;
    let reading = tokio::spawn({
        let engine = engine.clone();
        async move {
            engine
                .shard(&shard(N))
                .expect("a member here")
                .cache_read("k", PATIENCE)
                .await
        }
    });
    tokio::time::sleep(timers().election_max + Duration::from_millis(500)).await;
    assert!(
        !reading.is_finished(),
        "the read gave up while its deadline held"
    );

    drop(held);
    assert!(writing.await.expect("task"));
    let read = reading.await.expect("task");
    let (value, _) = read.expect("read").expect("a value");
    assert_eq!(&value[..], b"two");
    cluster.stop().await;
}

/// The data of a snapshot is the state as of the entry the snapshot names,
/// whatever is applied before it is built. With later entries in it, a
/// member that restored it would apply them twice.
#[tokio::test]
async fn a_snapshot_holds_the_state_as_of_the_entry_it_names() {
    use openraft::entry::RaftEntry;
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    use openraft::type_config::alias::{EntryOf, LogIdOf};
    let dir = tempdir().expect("dir");
    let snapshots = felix_storage::raft_log::SnapshotStore::open(dir.path()).expect("store");
    let opened =
        super::super::machine::Machine::open(snapshots, ShardKind::Cache, None, None).await;
    let super::super::machine::Opened {
        mut machine, cache, ..
    } = opened.expect("open");
    let cache = cache.expect("a cache group");
    let entry = |index: u64, command: CacheCommand| {
        let command = Command {
            offset_rule: false,
            packed: 0,
            timestamp_micros: index * 10,
            payload: command.encode(),
            producer: None,
            expected: None,
            trim: None,
            commit: false,
            group: false,
            publisher: None,
            headers: None,
            written: None,
        };
        let id = LogIdOf::<ShardTypes>::new(1.into(), index);
        let entry = EntryOf::<ShardTypes>::new_normal(id, command);
        futures::stream::iter([Ok((entry, None))])
    };
    machine
        .apply(entry(1, put("k", b"one", 1)))
        .await
        .expect("apply");
    let named = cache.read().snapshot();
    let mut builder = machine.get_snapshot_builder().await;
    machine
        .apply(entry(2, put("k", b"two", 2)))
        .await
        .expect("apply");
    let built = builder.build_snapshot().await.expect("build");
    assert_eq!(built.meta.last_log_id.map(|id| id.index), Some(1));
    assert_eq!(built.snapshot.bytes, named);
}

/// A cache group's state machine over an empty snapshot store in `dir`.
async fn cache_machine(
    dir: &std::path::Path,
) -> (super::super::machine::Machine, super::super::machine::Cache) {
    let snapshots = felix_storage::raft_log::SnapshotStore::open(dir).expect("store");
    let opened =
        super::super::machine::Machine::open(snapshots, ShardKind::Cache, None, None).await;
    let super::super::machine::Opened { machine, cache, .. } = opened.expect("open");
    (machine, cache.expect("a cache group"))
}

/// The entries `first..=last`, each the command `command` makes for its
/// index, stamped ten times the index.
fn entries(
    first: u64,
    last: u64,
    command: impl Fn(u64) -> CacheCommand,
) -> impl futures::Stream<Item = std::io::Result<openraft::storage::EntryResponder<ShardTypes>>> + Unpin
{
    use openraft::entry::RaftEntry;
    use openraft::type_config::alias::{EntryOf, LogIdOf};
    let entries: Vec<_> = (first..=last)
        .map(|index| {
            let command = Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: index * 10,
                payload: command(index).encode(),
                producer: None,
                expected: None,
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
            };
            let id = LogIdOf::<ShardTypes>::new(1.into(), index);
            Ok((EntryOf::<ShardTypes>::new_normal(id, command), None))
        })
        .collect();
    futures::stream::iter(entries)
}

fn keyed(index: u64, spread: u64) -> CacheCommand {
    CacheCommand::Put {
        key: format!("k{}", index % spread),
        value: Bytes::from(index.to_le_bytes().to_vec()),
        expires_at: 0,
        cond: Condition::None,
        request: request(index),
    }
}

/// The state is copied where no entry is being applied and encoded later,
/// off the state machine's task. Writes that land while the build runs
/// change the live state and leave the snapshot exactly as of its entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_during_a_snapshot_build_leave_it_exact_at_its_entry() {
    use super::super::cache::{CacheState, ENCODED};
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempdir().expect("dir");
    let (mut machine, cache) = cache_machine(dir.path()).await;
    let named_at = 5_000;
    machine
        .apply(entries(1, named_at, |index| keyed(index, 2_000)))
        .await
        .expect("apply");
    let named = cache.read().snapshot();

    let encoded = ENCODED.with(std::cell::Cell::get);
    let mut builder = machine.get_snapshot_builder().await;
    assert_eq!(
        ENCODED.with(std::cell::Cell::get),
        encoded,
        "the snapshot was encoded on the state machine's task"
    );
    // Overwrites every key the snapshot holds, a run at a time: the first
    // before the build has encoded anything, the rest while it may be.
    let overwrite = |run: u64| {
        let first = named_at + 1 + run * 250;
        entries(first, first + 249, |index| keyed(index, 2_000))
    };
    machine.apply(overwrite(0)).await.expect("apply");
    // The build is polled on this thread, so an encode on the task that
    // awaits it would count here.
    let writes = async {
        for run in 1..20 {
            machine.apply(overwrite(run)).await.expect("apply");
        }
    };
    let (built, ()) = tokio::join!(builder.build_snapshot(), writes);
    let built = built.expect("build");
    assert_eq!(
        ENCODED.with(std::cell::Cell::get),
        encoded,
        "the snapshot was encoded on the task that awaits the build"
    );

    assert_eq!(built.meta.last_log_id.map(|id| id.index), Some(named_at));
    // Not assert_eq: the bytes are too many to print.
    assert!(
        built.snapshot.bytes == named,
        "the snapshot holds writes after its entry"
    );
    let restored = CacheState::restore(&built.snapshot.bytes, true).expect("restore");
    assert_ne!(restored, *cache.read(), "the later writes were applied");
    let stored = machine.get_current_snapshot().await.expect("read");
    assert!(stored.expect("stored").snapshot.bytes == named);
}

/// Snapshot encodes and parses share a few blocking threads, however
/// many groups ask at once, so disk flushes still find the pool free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_work_runs_at_most_its_share_of_the_blocking_pool_at_once() {
    use super::super::machine::{cpu, cpu_jobs};
    use std::sync::atomic::{AtomicUsize, Ordering};
    let limit = cpu_jobs();
    let running = Arc::new(AtomicUsize::new(0));
    let most = Arc::new(AtomicUsize::new(0));
    let jobs: Vec<_> = (0..limit * 4)
        .map(|_| {
            let (running, most) = (Arc::clone(&running), Arc::clone(&most));
            tokio::spawn(cpu(move || {
                let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                most.fetch_max(now, Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(20));
                running.fetch_sub(1, Ordering::SeqCst);
            }))
        })
        .collect();
    for job in jobs {
        job.await.expect("task").expect("job");
    }
    let most = most.load(Ordering::SeqCst);
    assert!(
        (1..=limit).contains(&most),
        "{most} ran at once, limit {limit}"
    );
}

/// A member that received a snapshot parsed it to check it can read it.
/// Install takes that state rather than reading the bytes again.
#[tokio::test]
async fn an_install_takes_the_state_the_receiver_parsed() {
    use super::super::cache::CacheState;
    use super::super::machine::SnapshotData;
    use openraft::storage::RaftStateMachine;
    use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf};
    let dir = tempdir().expect("dir");
    let (mut machine, cache) = cache_machine(dir.path()).await;
    let mut sent = CacheState::default();
    sent.apply(1, 10, &put("k", b"one", 1));
    let mut parsed = sent.clone();
    parsed.apply(2, 20, &put("k", b"two", 2));
    let meta = SnapshotMetaOf::<ShardTypes> {
        last_log_id: Some(LogIdOf::<ShardTypes>::new(1.into(), 2)),
        last_membership: Default::default(),
    };
    let snapshot = SnapshotData {
        bytes: sent.snapshot(),
        restored: Some(Box::new(parsed.clone())),
    };
    machine
        .install_snapshot(&meta, snapshot)
        .await
        .expect("install");
    // Only distinguishable because the two differ; a real receiver hands
    // in the state its bytes hold.
    assert_eq!(*cache.read(), parsed);
}

/// Puts, deletes, adds and floor raises over 500 keys, so a build's
/// writes touch every table.
fn mixed(index: u64) -> CacheCommand {
    let key = format!("k{}", index % 500);
    let request = Request {
        producer: index % 3,
        sequence: index,
        floor: index.saturating_sub(50),
    };
    match index % 11 {
        0 => CacheCommand::Delete {
            key,
            version: None,
            request,
        },
        1 => CacheCommand::Add {
            key,
            delta: 1,
            request,
        },
        2 => CacheCommand::Put {
            key,
            value: Bytes::from(index.to_le_bytes().to_vec()),
            expires_at: index * 10 + 5_000,
            cond: Condition::None,
            request,
        },
        _ => keyed(index, 500),
    }
}

/// The state a member that applied `mixed` up to `upto` holds.
fn mixed_upto(upto: u64) -> super::super::cache::CacheState {
    let mut state = super::super::cache::CacheState::default();
    for index in 1..=upto {
        state.apply(index, index * 10, &mixed(index));
    }
    state
}

/// Applies empty runs until the writes a build let go of are folded back
/// into the live maps. Apply is what folds, so nothing else would.
async fn folded(
    machine: &mut super::super::machine::Machine,
    cache: &super::super::machine::Cache,
) {
    use openraft::storage::RaftStateMachine;
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while cache.read().layered() {
        assert!(tokio::time::Instant::now() < deadline, "never folded");
        machine
            .apply(futures::stream::empty())
            .await
            .expect("apply");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// A released cut folds back through apply, a chunk per run, and not on
/// a thread of its own: one competing with apply for the lock and a core
/// is what held reads up during back to back builds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_released_cut_folds_back_on_the_apply_task() {
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempdir().expect("dir");
    let (mut machine, cache) = cache_machine(dir.path()).await;
    machine
        .apply(entries(1, 20_000, mixed))
        .await
        .expect("apply");
    let mut builder = machine.get_snapshot_builder().await;
    machine
        .apply(entries(20_001, 25_000, mixed))
        .await
        .expect("apply");
    builder.build_snapshot().await.expect("build");
    drop(builder);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        cache.read().layered(),
        "the overlay folded off the apply task"
    );
    // One run folds one bounded share, not the whole overlay.
    machine
        .apply(futures::stream::empty())
        .await
        .expect("apply");
    assert!(cache.read().layered(), "one run folded the whole overlay");
    folded(&mut machine, &cache).await;
    assert!(*cache.read() == mixed_upto(25_000), "a write was lost");
}

/// A build cancelled part way, its encode still running, leaves the
/// writes made meanwhile folded back once the encode lets go of the cut.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_dropped_part_way_folds_back_with_nothing_lost() {
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempdir().expect("dir");
    let (mut machine, cache) = cache_machine(dir.path()).await;
    machine
        .apply(entries(1, 20_000, mixed))
        .await
        .expect("apply");
    let mut builder = machine.get_snapshot_builder().await;
    let build = tokio::spawn(async move { builder.build_snapshot().await });
    machine
        .apply(entries(20_001, 21_000, mixed))
        .await
        .expect("apply");
    build.abort();
    machine
        .apply(entries(21_001, 22_000, mixed))
        .await
        .expect("apply");
    folded(&mut machine, &cache).await;
    assert!(*cache.read() == mixed_upto(22_000), "a write was lost");

    // A builder dropped before it built anything folds back too.
    let builder = machine.get_snapshot_builder().await;
    machine
        .apply(entries(22_001, 23_000, mixed))
        .await
        .expect("apply");
    drop(builder);
    folded(&mut machine, &cache).await;
    assert!(*cache.read() == mixed_upto(23_000), "a write was lost");
}

/// A second build taken while the first still holds its cut, or just as
/// the first finishes and its writes are folding back, is exact at its
/// own entry, and nothing is lost once both let go.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_build_while_the_first_holds_or_folds_is_exact() {
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempdir().expect("dir");
    let (mut machine, cache) = cache_machine(dir.path()).await;
    let mut last = 20_000;
    machine.apply(entries(1, last, mixed)).await.expect("apply");
    for round in 0..4 {
        let mut first = machine.get_snapshot_builder().await;
        let first_at = last;
        machine
            .apply(entries(last + 1, last + 5_000, mixed))
            .await
            .expect("apply");
        last += 5_000;
        // Even rounds take the second cut while the first is held; odd
        // ones once the first is built and folding back.
        let mut second = None;
        if round % 2 == 0 {
            second = Some((machine.get_snapshot_builder().await, last));
        }
        let writes = async {
            machine
                .apply(entries(last + 1, last + 1_000, mixed))
                .await
                .expect("apply");
        };
        let (built, ()) = tokio::join!(first.build_snapshot(), writes);
        last += 1_000;
        assert!(built.expect("build").snapshot.bytes == mixed_upto(first_at).snapshot());
        drop(first);
        let (mut second, second_at) = match second {
            Some(second) => second,
            None => (machine.get_snapshot_builder().await, last),
        };
        machine
            .apply(entries(last + 1, last + 1_000, mixed))
            .await
            .expect("apply");
        last += 1_000;
        let built = second.build_snapshot().await.expect("build");
        assert_eq!(built.meta.last_log_id.map(|id| id.index), Some(second_at));
        assert!(
            built.snapshot.bytes == mixed_upto(second_at).snapshot(),
            "round {round}: the second build is not the state at its entry"
        );
    }
    folded(&mut machine, &cache).await;
    assert!(*cache.read() == mixed_upto(last), "a write was lost");
}

/// A built snapshot whose writes are still folding back, the fold held
/// off by `machine.fold_hold`: the machine and its cache, the last entry
/// applied, and the guard that holds the fold.
async fn folding(
    dir: &std::path::Path,
) -> (
    super::super::machine::Machine,
    super::super::machine::Cache,
    u64,
    tokio::sync::OwnedMutexGuard<()>,
) {
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let (mut machine, cache) = cache_machine(dir).await;
    machine
        .apply(entries(1, 20_000, mixed))
        .await
        .expect("apply");
    let mut builder = machine
        .try_create_snapshot_builder(false)
        .await
        .expect("nothing is folding yet");
    machine
        .apply(entries(20_001, 25_000, mixed))
        .await
        .expect("apply");
    let hold = Arc::clone(&machine.fold_hold).lock_owned().await;
    let built = builder.build_snapshot().await.expect("build");
    assert!(built.snapshot.bytes == mixed_upto(20_000).snapshot());
    drop(builder);
    assert!(cache.read().layered(), "the fold ran past its hold");
    (machine, cache, 25_000, hold)
}

/// A snapshot asked for while the last one's writes are still folding
/// back is deferred. Taken, it would finish the fold on the state
/// machine's task, holding apply and reads for the whole overlay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_asked_for_while_a_fold_runs_is_deferred() {
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempdir().expect("dir");
    let (mut machine, cache, last, hold) = folding(dir.path()).await;
    let asked = tokio::time::timeout(PATIENCE, machine.try_create_snapshot_builder(false));
    assert!(
        asked
            .await
            .expect("the request waited on the fold")
            .is_none(),
        "a snapshot was cut while a fold was unfinished"
    );
    assert!(cache.read().layered(), "the cut folded on the apply task");
    // Apply goes on meanwhile.
    let applied = tokio::time::timeout(
        PATIENCE,
        machine.apply(entries(last + 1, last + 1_000, mixed)),
    );
    applied
        .await
        .expect("apply waited on the fold")
        .expect("apply");
    let last = last + 1_000;
    drop(hold);
    folded(&mut machine, &cache).await;
    assert!(*cache.read() == mixed_upto(last), "a write was lost");
    // Once folded, the snapshot is taken, exact at its entry.
    let mut builder = machine
        .try_create_snapshot_builder(false)
        .await
        .expect("the fold is done");
    let built = builder.build_snapshot().await.expect("build");
    assert_eq!(built.meta.last_log_id.map(|id| id.index), Some(last));
    assert!(built.snapshot.bytes == mixed_upto(last).snapshot());
}

/// What a leader sends replaces the state while a fold is still due. The
/// fold then finds nothing of its own to put back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_install_while_a_fold_is_due_takes_the_sent_state() {
    let dir = tempdir().expect("dir");
    let (mut machine, cache, _, hold) = folding(dir.path()).await;
    let sent = mixed_upto(30_000);
    install(&mut machine, 30_000, &sent).await;
    drop(hold);
    folded(&mut machine, &cache).await;
    assert!(
        *cache.read() == sent,
        "the fold wrote over the installed state"
    );
}

/// What a leader sends replaces the state while a build still holds its
/// cut. The build stays exact at its own entry and its fold leaves the
/// installed state alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_install_while_a_build_holds_its_cut_takes_the_sent_state() {
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    let dir = tempdir().expect("dir");
    let (mut machine, cache) = cache_machine(dir.path()).await;
    machine
        .apply(entries(1, 20_000, mixed))
        .await
        .expect("apply");
    let mut builder = machine.get_snapshot_builder().await;
    machine
        .apply(entries(20_001, 21_000, mixed))
        .await
        .expect("apply");
    let sent = mixed_upto(30_000);
    install(&mut machine, 30_000, &sent).await;
    let built = builder.build_snapshot().await.expect("build");
    assert!(built.snapshot.bytes == mixed_upto(20_000).snapshot());
    drop(builder);
    folded(&mut machine, &cache).await;
    assert!(
        *cache.read() == sent,
        "the fold wrote over the installed state"
    );
    machine
        .apply(entries(30_001, 31_000, mixed))
        .await
        .expect("apply");
    assert!(*cache.read() == mixed_upto(31_000));
}

/// Install `sent` as the snapshot through `last`, as a receiver that
/// parsed it hands it in.
async fn install(
    machine: &mut super::super::machine::Machine,
    last: u64,
    sent: &super::super::cache::CacheState,
) {
    use super::super::machine::SnapshotData;
    use openraft::storage::RaftStateMachine;
    use openraft::type_config::alias::{LogIdOf, SnapshotMetaOf};
    let meta = SnapshotMetaOf::<ShardTypes> {
        last_log_id: Some(LogIdOf::<ShardTypes>::new(1.into(), last)),
        last_membership: Default::default(),
    };
    let snapshot = SnapshotData {
        bytes: sent.snapshot(),
        restored: Some(Box::new(sent.clone())),
    };
    machine
        .install_snapshot(&meta, snapshot)
        .await
        .expect("install");
}

/// Entries a snapshot covers can leave the log, and no others. A member
/// that restarts after that holds what the purged entries wrote.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purge_stops_at_the_snapshot_and_a_restart_restores_it() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    write(&cluster, 10, put("k", b"one", 1)).await;
    let mid = write(&cluster, 20, add("n", 5, 2)).await;
    cluster.committed_everywhere(N, mid).await;
    for broker in BROKERS {
        cluster.snapshot(broker, N, mid).await;
    }
    let last = write(&cluster, 30, add("n", 2, 3)).await;
    cluster.committed_everywhere(N, last).await;
    let before = agreed(&cluster).await;
    for broker in BROKERS {
        let member = cluster.runtime(broker).group(&shard(N)).expect("group");
        member
            .raft()
            .trigger()
            .purge_log(last)
            .await
            .expect("purge");
        let purged = eventually(|| cluster.purged(broker, N).filter(|purged| *purged >= mid));
        assert_eq!(purged.await, mid);
    }

    cluster.stop().await;
    cluster.start(true);
    cluster.open(N).await;
    cluster.elected(N).await;
    for broker in BROKERS {
        eventually(|| (state(&cluster, broker) == before).then_some(())).await;
    }
    cluster.stop().await;
}

/// A cluster whose cache shards snapshot every eight entries and keep two
/// under the snapshot.
fn snapshotting() -> Cluster {
    Cluster::with(
        RuntimeConfig {
            cache_snapshot_every: 8,
            cache_log_keep: 2,
            ..timers()
        },
        true,
    )
}

/// A cache shard's log does not grow with its writes: every member
/// snapshots by itself and drops the entries its snapshot covers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_shards_log_is_cut_to_its_snapshot() {
    let mut cluster = snapshotting();
    cluster.form(N).await;
    let mut last = 0;
    for sequence in 1..=40 {
        last = write(&cluster, 10 * sequence, add("n", 1, sequence)).await;
    }
    cluster.committed_everywhere(N, last).await;
    for broker in BROKERS {
        let purged = eventually(|| {
            cluster
                .purged(broker, N)
                .filter(|purged| *purged + 12 >= last)
        });
        assert!(purged.await < last);
    }
    agreed(&cluster).await;
    cluster.stop().await;
}

/// **A backup holds every member's cache snapshots back**, so the log a copy
/// is made of still reaches below the point, and lets them go afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_holds_cache_snapshots_and_then_lets_them_go() {
    let hold = Duration::from_secs(3);
    let config = RuntimeConfig {
        cache_snapshot_every: 8,
        cache_log_keep: 2,
        backup_hold: hold,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    for broker in BROKERS {
        cluster.runtime(broker).hold_for_backup().await;
    }
    let held = std::time::Instant::now();
    cluster.form(N).await;
    let mut last = 0;
    for sequence in 1..=40 {
        last = write(&cluster, 10 * sequence, add("n", 1, sequence)).await;
    }
    cluster.committed_everywhere(N, last).await;
    let purged: Vec<_> = BROKERS.map(|broker| cluster.purged(broker, N)).to_vec();
    if held.elapsed() < hold {
        assert_eq!(purged, [None; 3], "a member snapshotted under the hold");
    }
    tokio::time::sleep(hold).await;
    for sequence in 41..=80 {
        last = write(&cluster, 10 * sequence, add("n", 1, sequence)).await;
    }
    for broker in BROKERS {
        eventually(|| {
            cluster
                .purged(broker, N)
                .filter(|purged| *purged + 12 >= last)
        })
        .await;
    }
    cluster.stop().await;
}

/// **A cache that goes quiet under a hold snapshots once it lapses.** openraft
/// asks for a snapshot only as the log grows, so without being told to the
/// members would keep the whole log until the next writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_gone_quiet_under_a_hold_snapshots_after_it() {
    let hold = Duration::from_secs(3);
    let config = RuntimeConfig {
        cache_snapshot_every: 8,
        cache_log_keep: 2,
        backup_hold: hold,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    cluster.form(N).await;
    for broker in BROKERS {
        cluster.runtime(broker).hold_for_backup().await;
    }
    let mut last = 0;
    for sequence in 1..=9 {
        last = write(&cluster, 10 * sequence, add("n", 1, sequence)).await;
    }
    for broker in BROKERS {
        eventually(|| {
            cluster
                .purged(broker, N)
                .filter(|purged| *purged + 3 >= last)
        })
        .await;
    }
    cluster.stop().await;
}

/// **A backup point is read after any snapshot already being built**, which
/// the hold cannot put off and the purge follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_backup_waits_for_a_snapshot_under_way() {
    let mut cluster = Cluster::with(timers(), true);
    cluster.form(N).await;
    let runtime = cluster.runtime(BROKERS[0]);
    let building = {
        let group = runtime.group(&shard(N)).expect("a member");
        group.backup_hold().building()
    };
    let wait = Duration::from_millis(300);
    tokio::time::timeout(wait, runtime.hold_for_backup())
        .await
        .expect_err("still building");
    drop(building);
    tokio::time::timeout(wait, runtime.hold_for_backup())
        .await
        .expect("built");
    cluster.stop().await;
}

/// **A held log is let go once it has gained its bound**, however long the
/// hold has left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_log_past_its_bytes_snapshots() {
    let config = RuntimeConfig {
        cache_snapshot_every: 8,
        cache_log_keep: 2,
        backup_hold: Duration::from_secs(3600),
        backup_hold_shard_bytes: 64 << 10,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    cluster.form(N).await;
    for broker in BROKERS {
        cluster.runtime(broker).hold_for_backup().await;
    }
    const VALUE: &[u8] = &[7; 8 << 10];
    let mut last = 0;
    // The first writes may land before a check has read the log's size.
    for sequence in 1..=16 {
        last = write(&cluster, 10 * sequence, put("k", VALUE, sequence)).await;
        tokio::time::sleep(Duration::from_millis(150)).await;
    }
    for broker in BROKERS {
        eventually(|| cluster.purged(broker, N).filter(|purged| *purged > 0)).await;
    }
    assert!(last > 0);
    cluster.stop().await;
}

/// **A log that reached its bound and then went quiet snapshots at once.**
/// openraft asks again only as the log grows, so the check has to ask.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_held_log_past_its_bytes_and_quiet_snapshots() {
    let config = RuntimeConfig {
        cache_snapshot_every: 8,
        cache_log_keep: 2,
        backup_hold: Duration::from_secs(3600),
        backup_hold_shard_bytes: 64 << 10,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    cluster.form(N).await;
    for broker in BROKERS {
        cluster.runtime(broker).hold_for_backup().await;
    }
    // Every member's size is read before the writes.
    tokio::time::sleep(backup_hold::CHECK_EVERY + Duration::from_millis(500)).await;
    const VALUE: &[u8] = &[7; 8 << 10];
    // One request for a snapshot and not a second.
    for sequence in 1..=12 {
        write(&cluster, 10 * sequence, put("k", VALUE, sequence)).await;
    }
    for broker in BROKERS {
        eventually(|| cluster.purged(broker, N).filter(|purged| *purged > 0)).await;
    }
    cluster.stop().await;
}

/// A member cut off until its leader has purged the entries it lacks gets
/// the leader's snapshot from the leader, over the transport, and then
/// holds what the others hold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_behind_the_purge_catches_up_by_snapshot() {
    let mut cluster = snapshotting();
    cluster.form(N).await;
    let first = write(&cluster, 10, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, first).await;
    let leader = cluster.elected(N).await;
    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");
    cut_off(&cluster, behind);
    for sequence in 2..=40 {
        write(&cluster, 10 * sequence, add("n", 1, sequence)).await;
    }
    let leader = cluster.elected(N).await;
    eventually(|| {
        cluster
            .purged(&leader.broker, N)
            .filter(|purged| *purged > first + 8)
    })
    .await;
    assert_ne!(state(&cluster, behind), state(&cluster, &leader.broker));

    joined(&cluster, behind);
    let after = write(&cluster, 500, put("k", b"two", 41)).await;
    cluster.committed_everywhere(N, after).await;
    agreed(&cluster).await;
    let member = cluster.runtime(behind).group(&shard(N)).expect("group");
    assert_eq!(member.cache().read().answer(7, 40), Some(Answer::Sum(39)));
    // It was sent the state, not the entries: its own log starts past them.
    // openraft reports the purge after the install returns, so the agreed
    // state can be seen first.
    eventually(|| cluster.purged(behind, N).filter(|purged| *purged > first)).await;
    cluster.stop().await;
}

/// A snapshot arrives in pieces and is installed at the last. A piece from
/// a sender the member has outvoted is answered with the member's vote and
/// not kept, one over the cap is refused at its first piece, and one that
/// skips ahead is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_in_pieces_is_installed_at_the_last() {
    use super::super::install::MAX_SNAPSHOT_BYTES;
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let first = write(&cluster, 10, put("installed-in-pieces", b"one", 1)).await;
    cluster.committed_everywhere(N, first).await;
    let leader = cluster.elected(N).await;
    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");
    cut_off(&cluster, behind);
    let last = write(&cluster, 30, put("installed-in-pieces", b"two", 2)).await;
    let leader = cluster.elected(N).await;
    cluster.snapshot(&leader.broker, N, last).await;
    let leading = cluster
        .runtime(&leader.broker)
        .group(&shard(N))
        .expect("group");
    let snapshot = leading.raft().get_snapshot().await.expect("read");
    let snapshot = snapshot.expect("snapshot");
    let data = snapshot.snapshot.bytes.clone();
    let term = leading.status().term;
    let vote = |term| {
        let leads = LeaderIdOf::<ShardTypes>::new(term, leader.clone());
        <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true)
    };
    let member = cluster.runtime(behind).group(&shard(N)).expect("group");
    let runtime = cluster.runtime(behind);
    let piece = |term, data_len: u64, offset: usize, data: Bytes| {
        let request = RaftRequest {
            group: group(N),
            reform_epoch: 0,
            to: MemberId::new(behind, 1),
            beat: crate::raft::network::Beat::default(),
            report: crate::raft::network::Ask::Nothing,
            deadline: Duration::from_secs(10),
            body: super::super::network::Request::Snapshot {
                vote: vote(term),
                meta: snapshot.meta.clone(),
                data_len,
                offset: offset as u64,
                data,
            },
        };
        runtime.handle_unchecked(request)
    };
    let whole = data.len() as u64;
    let half = data.len() / 2;

    let stale = piece(term - 1, whole, 0, data.slice(..half)).await;
    let Ok(RaftReply(super::super::network::Reply::Snapshot(answer))) = stale else {
        panic!("a stale sender was not answered");
    };
    assert_eq!(answer.vote, vote(term));
    assert_eq!(member.incoming().held(), None);

    let over = piece(term, MAX_SNAPSHOT_BYTES + 1, 0, data.slice(..half)).await;
    assert!(matches!(over, Err(Refused::Unreachable(_))));
    assert_eq!(member.incoming().held(), None);

    assert!(piece(term, whole, 0, data.slice(..half)).await.is_ok());
    assert_eq!(member.incoming().held(), Some(half));
    let skipped = piece(term, whole, half + 1, data.slice(half + 1..)).await;
    assert!(matches!(skipped, Err(Refused::Unreachable(_))));
    assert_ne!(state(&cluster, behind), data);

    // The sender starts again, which replaces what was held.
    assert!(piece(term, whole, 0, data.slice(..half)).await.is_ok());
    assert!(piece(term, whole, half, data.slice(half..)).await.is_ok());
    assert_eq!(member.incoming().held(), None);
    eventually(|| (state(&cluster, behind) == data).then_some(())).await;
    // Read once, where it was received; the install takes that state.
    assert_eq!(super::super::cache::restores_of(&data), 1);
    cluster.stop().await;
}

/// A message for `broker`'s member of the cache group.
fn sent(broker: &str, body: super::super::network::Request) -> RaftRequest {
    RaftRequest {
        group: group(N),
        reform_epoch: 0,
        to: MemberId::new(broker, 1),
        beat: crate::raft::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(10),
        body,
    }
}

/// **A snapshot installed under another vote ends what the stored vote
/// lets through**, as a later leader's append does. A member restarts on
/// its old leader's committed vote and, inside its hold, installs a later
/// leader's snapshot. Its promise is now to that leader, so the old one's
/// vote request is dropped like anyone's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_later_leaders_snapshot_ends_what_the_stored_vote_lets_through() {
    use super::lease::{dropped, stands, vote_of};
    use openraft::async_runtime::watch::WatchReceiver;
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let last = write(&cluster, 10, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, last).await;
    let old = cluster.elected(N).await;
    let leading = cluster.runtime(&old.broker).group(&shard(N));
    let leading = leading.expect("group");
    let term = leading.status().term;
    cluster.snapshot(&old.broker, N, last).await;
    let snapshot = leading.raft().get_snapshot().await.expect("read");
    let snapshot = snapshot.expect("snapshot");
    let data = snapshot.snapshot.bytes.clone();
    drop(leading);
    cluster.stop().await;
    cluster.start(false);
    let mut followers = BROKERS.into_iter().filter(|broker| *broker != &*old.broker);
    let held = followers.next().expect("a follower");
    let later = followers.next().expect("another");

    let log = open_log(cluster.root.path(), held, N, log_config());
    cluster.logs.insert((held.into(), N), log.clone());
    let runtime = cluster.runtime(held);
    runtime.open(group(N), 1, log).await.expect("open");
    let member = runtime.group(&shard(N)).expect("group");
    assert!(member.holds_votes(), "{held} is not held");

    let vote = vote_of(term + 1, later, true);
    let whole = super::super::network::Request::Snapshot {
        vote: vote.clone(),
        meta: snapshot.meta.clone(),
        data_len: data.len() as u64,
        offset: 0,
        data,
    };
    let installed = runtime.handle_unchecked(sent(held, whole)).await;
    assert!(installed.is_ok(), "the snapshot was not taken");
    // openraft publishes the vote after it answers.
    eventually(|| (member.raft().metrics().borrow_watched().vote == vote).then_some(())).await;

    let asked = runtime.handle_unchecked(sent(held, stands(term + 2, &old.broker)));
    assert!(dropped(&asked.await), "the old leader was let through");
    cluster.stop().await;
}

/// **A cache shard's snapshot gives the lease up at every piece.** Only
/// the last piece reaches openraft, so a piece before it must void the
/// lease here. A sender this member has outvoted names a term at or below
/// its own and costs it nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_piece_of_a_higher_terms_snapshot_voids_the_lease() {
    use super::lease::{soon, vote_of};
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let first = write(&cluster, 10, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, first).await;
    let (engine, member) = leading(&cluster).await;
    let leader = cluster.elected(N).await;
    let term = member.status().term;
    let admit = || {
        engine
            .shard(&shard(N))
            .expect("a member here")
            .admit_local_ack(term)
    };
    soon("the lease never held", || admit().is_ok()).await;
    let from = BROKERS
        .into_iter()
        .find(|broker| *broker != &*leader.broker);
    let from = from.expect("a follower");
    let runtime = cluster.runtime(&leader.broker);
    // The first half of a snapshot of eight bytes.
    let piece = |term| {
        let body = super::super::network::Request::Snapshot {
            vote: vote_of(term, from, true),
            meta: Default::default(),
            data_len: 8,
            offset: 0,
            data: Bytes::from_static(b"half"),
        };
        runtime.handle_unchecked(sent(&leader.broker, body))
    };

    let outvoted = piece(term - 1).await;
    let Ok(RaftReply(super::super::network::Reply::Snapshot(answer))) = outvoted else {
        panic!("an outvoted sender was not answered");
    };
    assert_eq!(answer.vote.leader_id().term(), term);
    assert_eq!(member.incoming().held(), None);
    assert!(member.lease().void() < term, "an outvoted sender voided");

    assert!(piece(term + 3).await.is_ok());
    assert_eq!(member.incoming().held(), Some(4));
    assert_eq!(member.lease().void(), term + 2);
    assert!(admit().is_err());
    cluster.stop().await;
}

/// A stream's batch is never written to a cache shard: its raw record
/// would fail to apply on every member and on every restart. It is refused
/// at the call and again by the publish task, and the group goes on taking
/// cache writes. A cache write to a stream shard is refused too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_shard_takes_no_stream_batch_and_a_stream_shard_no_cache_write() {
    use super::super::propose::{AckAt, Batch, Record};
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    cluster.form(1).await;
    let (engine, group) = leading(&cluster).await;
    let batch = || Batch {
        expected: None,
        trim: None,
        commit: false,
        records: vec![Record {
            timestamp_micros: 10,
            payload: Bytes::from_static(b"a stream record"),
            headers: None,
        }],
        ack: AckAt::Written,
        term: None,
        producer: None,
        publisher: None,
    };
    // Refused at the call: nothing is queued.
    let refused = futures::FutureExt::now_or_never(
        engine
            .shard(&shard(N))
            .expect("a member here")
            .propose(batch()),
    );
    assert!(matches!(refused, Some(Err(_))));
    assert!(group.propose_unchecked(batch()).await.is_err());
    let answer = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_write(put("k", b"one", 1), 0, PATIENCE)
        .await
        .expect("write");
    let Answer::Written { version } = answer else {
        panic!("not written: {answer:?}");
    };
    cluster.committed_everywhere(N, version).await;
    agreed(&cluster).await;
    for broker in BROKERS {
        let member = cluster.runtime(broker).group(&shard(N)).expect("group");
        assert_ne!(member.status().role, Role::Stopped);
    }

    let leader = cluster.elected(1).await;
    let stream = RaftEngine::new(cluster.runtime(&leader.broker));
    let refused = stream
        .shard(&shard(1))
        .expect("a member here")
        .cache_write(put("k", b"one", 2), 0, PATIENCE)
        .await;
    assert!(refused.is_err());
    cluster.stop().await;
}

/// A snapshot this member cannot read is refused before openraft is handed
/// it, and the member keeps running and catches up later. openraft would
/// take the restore error as a storage failure and stop the member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_this_member_cannot_read_is_refused_and_it_keeps_running() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let first = write(&cluster, 10, put("k", b"one", 1)).await;
    cluster.committed_everywhere(N, first).await;
    let leader = cluster.elected(N).await;
    let behind = *BROKERS
        .iter()
        .find(|broker| ***broker != *leader.broker)
        .expect("a follower");
    cut_off(&cluster, behind);
    let last = write(&cluster, 30, put("k", b"two", 2)).await;
    let leader = cluster.elected(N).await;
    cluster.snapshot(&leader.broker, N, last).await;
    let leading = cluster
        .runtime(&leader.broker)
        .group(&shard(N))
        .expect("group");
    let snapshot = leading.raft().get_snapshot().await.expect("read");
    let snapshot = snapshot.expect("snapshot");
    // What a later build's format looks like to this one.
    let mut newer = snapshot.snapshot.bytes.to_vec();
    newer[0] = 3;
    let leads = LeaderIdOf::<ShardTypes>::new(leading.status().term, leader.clone());
    let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leads, true);
    let request = RaftRequest {
        group: group(N),
        reform_epoch: 0,
        to: MemberId::new(behind, 1),
        beat: crate::raft::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(10),
        body: super::super::network::Request::Snapshot {
            vote,
            meta: snapshot.meta.clone(),
            data_len: newer.len() as u64,
            offset: 0,
            data: Bytes::from(newer),
        },
    };
    let refused = cluster.runtime(behind).handle_unchecked(request).await;
    let Err(Refused::Unreachable(why)) = refused else {
        panic!("the snapshot was not refused as unreadable");
    };
    assert!(why.contains("cannot read"), "{why}");
    let member = cluster.runtime(behind).group(&shard(N)).expect("group");
    assert_ne!(member.status().role, Role::Stopped);

    joined(&cluster, behind);
    let after = write(&cluster, 50, put("k", b"three", 3)).await;
    cluster.committed_everywhere(N, after).await;
    agreed(&cluster).await;
    cluster.stop().await;
}

/// A measurement, not a check: what one openraft call per cache entry
/// costs next to one call for the whole drain. Run it alone with
/// `--ignored --nocapture`; only the ratio means anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "prints a ratio and checks nothing"]
async fn what_a_write_call_per_entry_costs() {
    const ROUNDS: u64 = 40;
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (_, group) = leading(&cluster).await;
    let term = group.open_term().expect("open");
    for entries in [1, 16, 256] {
        let mut took = Vec::new();
        for (mode, term) in [(0, Some(term)), (1, None)] {
            let started = std::time::Instant::now();
            for round in 0..ROUNDS {
                let commands = (0..entries).map(|entry| Command {
                    offset_rule: false,
                    packed: 0,
                    timestamp_micros: 10,
                    payload: put("k", b"value", (mode * ROUNDS + round) * 1_000 + entry).encode(),
                    producer: None,
                    expected: None,
                    trim: None,
                    commit: false,
                    group: false,
                    publisher: None,
                    headers: None,
                    written: None,
                });
                let commands = commands.collect();
                let told = super::propose::write_each(group.raft(), commands, term).await;
                for told in told {
                    assert!(matches!(told.await, Ok(Ok(_))));
                }
            }
            took.push(started.elapsed().as_secs_f64());
        }
        let ratio = took[0] / took[1];
        println!("{entries} entries a drain: a call per entry takes {ratio:.2}x one call");
    }
    cluster.stop().await;
}

/// How long a snapshot build holds apply on a large state, and what apply
/// costs. A measurement, run on demand:
/// `cargo test -p felix-replication --lib snapshot_apply_stall -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement, not a check"]
async fn snapshot_apply_stall() {
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    use std::time::Instant;
    const KEYS: u64 = 1_000_000;
    const RUN: u64 = 10_000;
    let value = |index: u64| {
        let mut value = vec![0u8; 256];
        value[..8].copy_from_slice(&index.to_le_bytes());
        Bytes::from(value)
    };
    let put = |index: u64| CacheCommand::Put {
        key: format!("key-{:08}", index % KEYS),
        value: value(index),
        expires_at: 0,
        cond: Condition::None,
        request: request(index),
    };
    let dir = tempdir().expect("dir");
    let (mut machine, cache) = cache_machine(dir.path()).await;
    let started = Instant::now();
    let mut last = 0;
    while last < KEYS {
        machine
            .apply(entries(last + 1, last + RUN, put))
            .await
            .expect("apply");
        last += RUN;
    }
    let filled = started.elapsed();
    let size = cache.read().snapshot().len();

    let started = Instant::now();
    let mut builder = machine.get_snapshot_builder().await;
    let held = started.elapsed();
    let build = tokio::spawn(async move {
        let started = Instant::now();
        builder.build_snapshot().await.expect("build");
        started.elapsed()
    });
    let started = Instant::now();
    machine
        .apply(entries(last + 1, last + 1, put))
        .await
        .expect("apply");
    let first = started.elapsed();
    last += 1;
    let (mut runs, mut slowest) = (0, std::time::Duration::ZERO);
    let during = Instant::now();
    while !build.is_finished() {
        let started = Instant::now();
        machine
            .apply(entries(last + 1, last + RUN, put))
            .await
            .expect("apply");
        slowest = slowest.max(started.elapsed());
        last += RUN;
        runs += 1;
    }
    let during = during.elapsed();
    let built = build.await.expect("task");
    println!(
        "snapshot_apply_stall: keys={KEYS} snapshot_bytes={size} fill={filled:?} ({:.0} entries/s) \
         builder_held_apply={held:?} first_apply_after={first:?} build={built:?} \
         runs_during_build={runs} ({RUN} entries each, slowest {slowest:?}, {:.0} entries/s)",
        KEYS as f64 / filled.as_secs_f64(),
        (runs * RUN) as f64 / during.as_secs_f64().max(f64::EPSILON),
    );
}

/// A cache shard on a log that counts written entries can apply an entry
/// its log has not synced. The snapshot is synced, so the log below it must
/// be synced first, or a power cut would leave a snapshot over a log that
/// lost the entries it covers.
#[tokio::test]
async fn a_snapshot_syncs_a_written_commit_log_first() {
    use felix_storage::log::{AppendRecord, LogConfig, RecordMark};
    use openraft::entry::RaftEntry;
    use openraft::storage::{RaftSnapshotBuilder, RaftStateMachine};
    use openraft::type_config::alias::{EntryOf, LogIdOf};
    let dir = tempdir().expect("dir");
    let config = LogConfig {
        fsync_mode: FsyncMode::None,
        ..LogConfig::default()
    };
    let log = felix_storage::raft_log::FrameStore::open(
        &dir.path().join("log"),
        "t/ns/c/0",
        felix_storage::raft_log::FrameStoreConfig::from(&config),
    )
    .expect("log");
    let record = AppendRecord {
        payload: bytes::Bytes::from_static(b"entry"),
        timestamp_micros: 1_700_000_000,
        mark: RecordMark::None,
        publisher: None,
        headers: None,
    };
    log.append_for_tests(Index::new(0), vec![record], 0)
        .await
        .expect("append");
    assert_eq!(log.durable_offset(), 0, "nothing synced yet");
    let snapshots = felix_storage::raft_log::SnapshotStore::open(dir.path()).expect("store");
    let opened =
        super::super::machine::Machine::open(snapshots, ShardKind::Cache, Some(&log), None).await;
    let super::super::machine::Opened { mut machine, .. } = opened.expect("open");
    let command = Command {
        offset_rule: false,
        packed: 0,
        timestamp_micros: 10,
        payload: put("k", b"one", 1).encode(),
        producer: None,
        expected: None,
        written: None,
        trim: None,
        commit: false,
        group: false,
        publisher: None,
        headers: None,
    };
    let id = LogIdOf::<ShardTypes>::new(1.into(), 0);
    let entry = EntryOf::<ShardTypes>::new_normal(id, command);
    machine
        .apply(futures::stream::iter([Ok((entry, None))]))
        .await
        .expect("apply");
    let mut builder = machine.get_snapshot_builder().await;
    builder.build_snapshot().await.expect("build");
    assert_eq!(
        log.durable_offset(),
        1,
        "the log is synced before the snapshot"
    );
}

/// MembersAgree with skewed clocks: each member's clock is a second apart
/// from the leader's, far more than a value lives, and leadership moves to
/// a member with a different clock. After every write the members still
/// hold the same state, because apply, the snapshot and expiry go by the
/// entries' stamps. A member that expired values by its own clock would
/// lose them before the leader does.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_with_skewed_clocks_agree_after_every_write() {
    use super::super::cache::CacheState;
    use std::sync::atomic::Ordering::Relaxed;
    const TTL: u64 = 300;
    let mut cluster = Cluster::new(true);
    let clocks = clocks(&cluster, 10_000);
    // The leader's clock is `leads`. Of the members it reaches, one runs
    // ahead of it and, if there is another, one behind.
    let skew = |leader: &str, leads: u64, live: &[&str]| {
        let followers = live.iter().filter(|broker| **broker != leader);
        for (broker, clock) in followers.zip([leads + 1_000, leads - 1_000]) {
            clocks[broker].store(clock, Relaxed);
        }
        clocks[leader].store(leads, Relaxed);
    };
    cluster.form(N).await;
    let mut at = 10_000;
    let mut sequence = 0;
    let mut live = BROKERS.to_vec();
    let mut cut = None;
    for step in 0..12 {
        if step == 6 {
            // Move leadership to a member whose clock is not the old leader's.
            let old = cluster.elected(N).await.broker;
            cut_off(&cluster, &old);
            live.retain(|broker| **broker != *old);
            cut = Some(old);
        }
        let (engine, leader) = leading(&cluster).await;
        // The second leader's clock runs ahead of the first's.
        let leads = if cut.is_some() { at + 500 } else { at };
        skew(&leader.member.broker, leads, &live);
        sequence += 1;
        let put = put(&format!("k{step}"), b"v", sequence);
        let answer = engine
            .shard(&shard(N))
            .expect("a member here")
            .cache_write(put, TTL, PATIENCE)
            .await;
        assert!(matches!(answer.expect("put"), Answer::Written { .. }));
        sequence += 1;
        let add = add("n", 1, sequence);
        let answer = engine
            .shard(&shard(N))
            .expect("a member here")
            .cache_write(add, 0, PATIENCE)
            .await;
        assert!(matches!(answer.expect("add"), Answer::Sum(_)));
        agreed_among(&cluster, &live).await;
        at += 100;
    }
    joined(&cluster, &cut.expect("cut"));
    let state = agreed(&cluster).await;
    let restored = CacheState::restore(&state, true).expect("restore");
    assert_eq!(restored.sum("n"), Some(12));
}

fn adding(delta: i64) -> crate::raft::CacheOp {
    crate::raft::CacheOp::Add {
        key: "n".into(),
        delta,
    }
}

/// A producer's write answered by one leader and sent again to the next,
/// as a client does when it never heard the answer, is applied once: the
/// new leader holds the first answer in its state and returns it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_producers_retry_after_a_leader_change_applies_once() {
    use crate::raft::{CacheReply, ProducerRequest};
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (engine, first) = leading(&cluster).await;
    let request = ProducerRequest::new(9, 1, 1).expect("a client id");
    let answer = engine
        .shard(&shard(N))
        .expect("a member here")
        .write_cache(adding(5), Some(request), PATIENCE)
        .await
        .expect("write");
    assert_eq!(answer, CacheReply::Sum(5));

    cut_off(&cluster, &first.member.broker);
    let (engine, second) = leading(&cluster).await;
    assert_ne!(second.member, first.member);
    let retried = engine
        .shard(&shard(N))
        .expect("a member here")
        .write_cache(adding(5), Some(request), PATIENCE)
        .await
        .expect("retry");
    assert_eq!(retried, CacheReply::Sum(5));
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .counter_read("n", PATIENCE)
        .await;
    assert_eq!(read.expect("read"), Some(5));

    let next = ProducerRequest::new(9, 2, 1).expect("a client id");
    let answer = engine
        .shard(&shard(N))
        .expect("a member here")
        .write_cache(adding(5), Some(next), PATIENCE)
        .await
        .expect("write");
    assert_eq!(answer, CacheReply::Sum(10));
    cluster.stop().await;
}

/// The ids kept for writes that name no producer are refused to a client.
#[test]
fn a_client_producer_id_cannot_take_the_anonymous_range() {
    use crate::raft::ProducerRequest;
    assert!(ProducerRequest::new(1 << 63, 1, 1).is_none());
    assert!(ProducerRequest::new(u64::MAX, 1, 1).is_none());
    assert!(ProducerRequest::new((1 << 63) - 1, 1, 1).is_some());
}

/// Writes with no producer each apply, concurrent ones included, and the
/// shard keeps no answer for one that was already answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_with_no_producer_each_apply_and_leave_no_answers_behind() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let (engine, group) = leading(&cluster).await;
    let writes: Vec<_> = (0..16)
        .map(|_| {
            let engine = engine.clone();
            tokio::spawn(async move {
                engine
                    .shard(&shard(N))
                    .expect("a member here")
                    .write_cache(adding(1), None, PATIENCE)
                    .await
            })
        })
        .collect();
    let mut sums = BTreeSet::new();
    for write in writes {
        match write.await.expect("task").expect("write") {
            crate::raft::CacheReply::Sum(sum) => assert!(sums.insert(sum)),
            other => panic!("an add answered {other:?}"),
        }
    }
    assert_eq!(sums, (1..=16).collect());
    engine
        .shard(&shard(N))
        .expect("a member here")
        .write_cache(adding(1), None, PATIENCE)
        .await
        .expect("write");
    let producer = engine.anonymous_producer();
    {
        let cache = group.cache().read();
        assert_eq!(cache.sum("n"), Some(17));
        for sequence in 1..=16 {
            assert_eq!(
                cache.answer(producer, sequence),
                None,
                "sequence {sequence}"
            );
        }
        assert!(cache.answer(producer, 17).is_some());
    }
    cluster.stop().await;
}

/// Each write answers as the cache's contract says: conditions on absence
/// and on a version, a delete of a version, a plain delete, and a TTL that
/// runs on the leader's stamps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_cache_write_answers_by_its_condition_and_a_ttl_runs_on_the_stamps() {
    use crate::raft::{CacheCondition, CacheOp, CacheReply};
    use std::sync::atomic::Ordering::Relaxed;
    let mut cluster = Cluster::new(true);
    let clock = clocked(&cluster, 1_000);
    cluster.form(N).await;
    let (engine, _) = leading(&cluster).await;
    let put = |value: &'static [u8], ttl, condition| CacheOp::Put {
        key: "k".into(),
        value: Bytes::from_static(value),
        ttl,
        condition,
    };
    let raft = engine.shard(&shard(N)).expect("a member here");
    let write = |op| raft.write_cache(op, None, PATIENCE);
    let CacheReply::Written { version: one } = write(put(b"one", None, CacheCondition::None))
        .await
        .expect("put")
    else {
        panic!("a put did not write");
    };
    let refused = write(put(b"two", None, CacheCondition::Absent)).await;
    assert_eq!(
        refused.expect("put if absent"),
        CacheReply::Refused { version: Some(one) }
    );
    let CacheReply::Written { version: two } =
        write(put(b"two", None, CacheCondition::Version(one)))
            .await
            .expect("put if version")
    else {
        panic!("a put at the held version did not write");
    };
    assert!(two > one);
    let stale = write(CacheOp::Delete {
        key: "k".into(),
        version: Some(one),
    });
    assert_eq!(
        stale.await.expect("delete if"),
        CacheReply::Refused { version: Some(two) }
    );
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_read("k", PATIENCE)
        .await;
    assert_eq!(read.expect("read"), Some((Bytes::from_static(b"two"), two)));
    let removed = write(CacheOp::Delete {
        key: "k".into(),
        version: Some(two),
    });
    assert_eq!(
        removed.await.expect("delete if"),
        CacheReply::Removed { version: two }
    );
    let gone = write(CacheOp::Delete {
        key: "k".into(),
        version: None,
    });
    assert_eq!(gone.await.expect("delete"), CacheReply::Absent);

    let ttl = Some(Duration::from_millis(5));
    let written = write(put(b"brief", ttl, CacheCondition::Absent)).await;
    assert!(matches!(written.expect("put"), CacheReply::Written { .. }));
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_read("k", PATIENCE)
        .await;
    assert!(read.expect("read").is_some());
    clock.store(1_000 + 5_000, Relaxed);
    let read = engine
        .shard(&shard(N))
        .expect("a member here")
        .cache_read("k", PATIENCE)
        .await;
    assert_eq!(read.expect("read"), None);
    cluster.stop().await;
}

/// A deadline no test clock reaches.
const FAR: u64 = 1 << 62;

/// A cache shard's snapshot at a re-form's gap end on every member, folded
/// from its copy as it is after the group stopped.
async fn gap_snapshots(
    cluster: &Cluster,
    base: LogPoint,
    gap_end: LogPoint,
    voters: &BTreeSet<MemberId>,
) -> Vec<felix_storage::raft_log::StoredSnapshot> {
    let mut folded = Vec::new();
    for broker in BROKERS {
        let snapshot = super::super::machine::gap_snapshot_in(
            &cluster.dir(broker, N),
            &log_config(),
            ShardKind::Cache,
            voters,
            Some(base),
            gap_end,
            false,
        )
        .await
        .unwrap_or_else(|err| panic!("{broker}: {err}"));
        folded.push(snapshot);
    }
    folded
}

/// **A voter's snapshot at a re-form's gap end holds the cache as of the
/// base, whatever snapshot its copy folded from.** One member snapshots
/// part way and the others fold from their whole log; every fold is the
/// state the group held, TTL deadlines, conditional-put versions and
/// producer answers included, at the gap's end with the new voters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_re_forms_gap_snapshot_folds_the_cache_through_the_base() {
    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let one = write(&cluster, 10, put("k", b"one", 1)).await;
    write(
        &cluster,
        20,
        CacheCommand::Put {
            key: "brief".into(),
            value: Bytes::from_static(b"ttl"),
            // Past the leader's clock, so its expiry task leaves it.
            expires_at: FAR,
            cond: Condition::Absent,
            request: request(2),
        },
    )
    .await;
    let mid = write(&cluster, 30, add("n", 5, 3)).await;
    cluster.committed_everywhere(N, mid).await;
    cluster.snapshot("b", N, mid).await;
    let two = write(
        &cluster,
        40,
        CacheCommand::Put {
            key: "k".into(),
            value: Bytes::from_static(b"two"),
            expires_at: 0,
            cond: Condition::Version(one),
            request: request(4),
        },
    )
    .await;
    let last = write(&cluster, 50, add("n", 2, 5)).await;
    cluster.committed_everywhere(N, last).await;
    let before = agreed(&cluster).await;
    let base = eventually(|| {
        BROKERS
            .iter()
            .map(|broker| cluster.last_applied(broker, N))
            .collect::<Option<Vec<_>>>()
            .filter(|applied| applied.iter().all(|at| at.index == Index::new(last)))
            .map(|applied| applied[0])
    })
    .await;
    cluster.stop().await;

    let gap_end = LogPoint {
        term: base.term,
        index: Index::new(base.index.get() + 100),
    };
    let voters: BTreeSet<_> = [MemberId::new("a", 9), MemberId::new("d", 4)].into();
    let folded = gap_snapshots(&cluster, base, gap_end, &voters).await;
    for snapshot in &folded {
        assert_eq!(
            snapshot.last.map(|last| (last.term, last.index)),
            Some((gap_end.term, gap_end.index))
        );
        assert_eq!(snapshot.data, before, "the fold is the group's state");
        let membership = super::super::machine::snapshot_membership(&snapshot.meta)
            .expect("meta")
            .expect("a membership");
        assert_eq!(membership, (gap_end.index.get(), vec![voters.clone()]));
    }
    let state = super::super::cache::CacheState::restore(&folded[1].data, true).expect("restore");
    assert!(matches!(
        state.read("k", 0),
        super::super::cache::Read::Value { version, .. } if version == two
    ));
    assert!(matches!(
        state.read("brief", FAR - 1),
        super::super::cache::Read::Value { .. }
    ));
    assert!(!matches!(
        state.read("brief", FAR),
        super::super::cache::Read::Value { .. }
    ));
    assert_eq!(state.sum("n"), Some(7));
    assert_eq!(state.answer(7, 4), Some(Answer::Written { version: two }));

    // A snapshot past the base holds entries the re-form drops.
    let below = LogPoint {
        term: base.term,
        index: Index::new(mid - 1),
    };
    let refused = super::super::machine::gap_snapshot_in(
        &cluster.dir("b", N),
        &log_config(),
        ShardKind::Cache,
        &voters,
        Some(below),
        gap_end,
        false,
    )
    .await;
    assert!(refused.is_err(), "folded below its snapshot");
}
/// **A watch resuming at or below a re-form's gap end is resnapshotted, not
/// replayed across the gap.** A member holding the gap snapshot has no entries
/// between the base and the gap end, so a replay from there would skip
/// changes without saying so. The snapshot's covered index decides it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_resume_at_or_below_a_re_forms_gap_end_is_resnapshotted() {
    use felix_storage::raft_log::{
        FrameStore, FrameStoreConfig, RaftLog, SnapshotStore, TailBudget,
    };

    let mut cluster = Cluster::new(true);
    cluster.form(N).await;
    let first = write(&cluster, 10, put("k", b"one", 1)).await;
    let last = write(&cluster, 20, put("k", b"two", 2)).await;
    cluster.committed_everywhere(N, last).await;
    let base = eventually(|| {
        BROKERS
            .iter()
            .map(|broker| cluster.last_applied(broker, N))
            .collect::<Option<Vec<_>>>()
            .filter(|applied| applied.iter().all(|at| at.index == Index::new(last)))
            .map(|applied| applied[0])
    })
    .await;
    cluster.stop().await;

    let gap_end = LogPoint {
        term: base.term,
        index: Index::new(base.index.get() + 100),
    };
    let voters: BTreeSet<_> = [MemberId::new("a", 9)].into();
    let dir = cluster.dir("a", N);
    let folded = super::super::machine::gap_snapshot_in(
        &dir,
        &log_config(),
        ShardKind::Cache,
        &voters,
        Some(base),
        gap_end,
        false,
    )
    .await
    .expect("fold");
    let snapshots = SnapshotStore::open(&dir).expect("store");
    assert!(snapshots.install(folded).await.expect("install"));
    let store = FrameStore::open(&dir, "gap", FrameStoreConfig::from(&log_config())).expect("log");
    let log = RaftLog::<ShardTypes, crate::raft::codec::ShardCodec, FrameStore>::on_frames(
        store,
        crate::raft::codec::ShardCodec,
        TailBudget::process(),
    )
    .expect("raft log");

    for from in [first, last, gap_end.index.get()] {
        let replay = super::super::machine::replay_from_log(
            &snapshots,
            log.reader(),
            from,
            gap_end.index.get() + 1,
            &|_| true,
        )
        .await;
        assert!(matches!(replay, Ok(None)), "from {from}: {replay:?}");
    }
}

mod batch;
mod watch;

/// A cache group does not share a thread with stream groups: with every
/// stream group thread held, as hundreds of shards opening at once hold it,
/// the cache still takes a write, answers a read, and keeps its lease
/// through heartbeats (#3470, #3545).
///
/// The threads stay held for the whole test, so a cache that waited on one
/// would never answer. The bound only ends such a hung run, and is loose
/// enough that a loaded CI runner answering slowly does not trip it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cache_answers_while_the_stream_groups_thread_is_busy() {
    use std::sync::atomic::Ordering::Relaxed;
    let threads = RuntimeConfig {
        group_threads: 1,
        cache_threads: 1,
        ..timers()
    };
    let lease = threads.lease;
    let mut cluster = Cluster::with(threads, true);
    cluster.form(0).await;
    cluster.form(N).await;
    let (engine, _) = leading(&cluster).await;
    for broker in BROKERS {
        let runtime = cluster.runtime(broker);
        assert_eq!(runtime.group_thread_loads(), vec![1], "{broker}");
        assert_eq!(runtime.cache_thread_loads(), vec![1], "{broker}");
    }
    let mut held = Vec::new();
    for broker in BROKERS {
        let stream = cluster.runtime(broker).group(&shard(0)).expect("group");
        held.push(hold_group_thread(&stream).await.expect("a group thread"));
    }
    let hung = Duration::from_secs(20);
    let wrote = tokio::time::timeout(
        hung,
        engine.shard(&shard(N)).expect("a member here").cache_write(
            put("k", b"one", 1),
            0,
            PATIENCE,
        ),
    )
    .await;
    assert!(
        matches!(wrote, Ok(Ok(_))),
        "the write waited on the stream groups' thread: {wrote:?}"
    );
    let read = tokio::time::timeout(
        hung,
        engine
            .shard(&shard(N))
            .expect("a member here")
            .cache_read("k", PATIENCE),
    )
    .await;
    assert!(
        matches!(read, Ok(Ok(Some(_)))),
        "the read waited on the stream groups' thread: {read:?}"
    );
    // Past the lease, so the next read needs heartbeats answered while the
    // stream threads are still held.
    let beats = cluster.net.empty_appends.load(Relaxed);
    tokio::time::sleep(lease + Duration::from_millis(500)).await;
    let read = tokio::time::timeout(
        hung,
        engine
            .shard(&shard(N))
            .expect("a member here")
            .cache_read("k", PATIENCE),
    )
    .await;
    assert!(
        matches!(read, Ok(Ok(Some(_)))),
        "the lease read waited on the stream groups' thread: {read:?}"
    );
    assert!(
        cluster.net.empty_appends.load(Relaxed) > beats,
        "no heartbeat went out while the stream threads were held"
    );
    drop(held);
    cluster.stop().await;
}

/// Cache groups spread over as many threads as stream groups get, so many
/// tenant caches do not all land on one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cache_groups_spread_over_their_own_threads() {
    let threads = RuntimeConfig {
        group_threads: 2,
        cache_threads: 2,
        ..timers()
    };
    let mut cluster = Cluster::with(threads, true);
    cluster.form(N).await;
    cluster.form(N + 1).await;
    for broker in BROKERS {
        let runtime = cluster.runtime(broker);
        assert_eq!(runtime.cache_thread_loads(), vec![1, 1], "{broker}");
        assert_eq!(runtime.group_thread_loads(), vec![0, 0], "{broker}");
    }
    cluster.stop().await;
}

/// A broker with too few cores for stream group threads still runs its
/// cache groups on a thread of their own, the default from four to seven
/// cores. Without it a lease cache's core shares the broker runtime with
/// every stream group being opened, and its reads wait seconds (#3577).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn caches_get_their_own_thread_where_stream_groups_get_none() {
    let small_host = RuntimeConfig {
        group_threads: runtime::group_threads_for(4),
        cache_threads: runtime::cache_threads_for(4),
        ..timers()
    };
    let mut cluster = Cluster::with(small_host, true);
    cluster.form(0).await;
    cluster.form(N).await;
    for broker in BROKERS {
        let runtime = cluster.runtime(broker);
        assert_eq!(
            runtime.group_thread_loads(),
            Vec::<usize>::new(),
            "{broker}"
        );
        assert_eq!(runtime.cache_thread_loads(), vec![1], "{broker}");
    }
    cluster.stop().await;
}

fn del(key: &str, sequence: u64) -> CacheCommand {
    CacheCommand::Delete {
        key: key.into(),
        version: None,
        request: request(sequence),
    }
}

/// **Deletes in a small cache free the log within a reclaim tick without
/// keeping `cache_log_keep`, and an idle cache is snapshotted once.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reclaim_frees_cache_space_without_keeping_log_keep_and_snapshots_idle_once() {
    let config = RuntimeConfig {
        cache_snapshot_every: 1 << 20,
        cache_log_keep: 1024,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    cluster.form(N).await;
    const VALUE: &[u8] = &[7; 128 << 10];
    let mut seq = 1u64;
    for i in 0..10 {
        write(&cluster, 10 * seq, put(&format!("k{i}"), VALUE, seq)).await;
        seq += 1;
    }
    let mut last = 0;
    for i in 0..10 {
        last = write(&cluster, 10 * seq, del(&format!("k{i}"), seq)).await;
        seq += 1;
    }
    cluster.committed_everywhere(N, last).await;
    for broker in BROKERS {
        eventually(|| (cluster.last_applied(broker, N)?.index >= Index::new(last)).then_some(()))
            .await;
    }
    // Leader and followers reclaim through `last` without keeping 1,024 entries.
    for broker in BROKERS {
        let purged = cluster
            .runtime(broker)
            .reclaim_cache_space(&shard(N))
            .await
            .expect("reclaimed");
        assert!(purged >= last, "{broker}: purged={purged} < last={last}");
    }
    let snap_after = {
        use openraft::async_runtime::watch::WatchReceiver;
        cluster
            .runtime(BROKERS[0])
            .group(&shard(N))
            .expect("group")
            .raft()
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|id| id.index)
    };
    // Idle cache: second reclaim tick does nothing and does not re-snapshot.
    for broker in BROKERS {
        assert_eq!(
            cluster.runtime(broker).reclaim_cache_space(&shard(N)).await,
            None,
            "{broker} should not reclaim again when idle"
        );
    }
    let snap_again = {
        use openraft::async_runtime::watch::WatchReceiver;
        cluster
            .runtime(BROKERS[0])
            .group(&shard(N))
            .expect("group")
            .raft()
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|id| id.index)
    };
    assert_eq!(snap_again, snap_after);
    agreed(&cluster).await;
    cluster.stop().await;
}

/// **A backup hold defers cache space reclamation until the hold lapses.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn backup_hold_defers_cache_reclaim_until_hold_ends() {
    let hold = Duration::from_secs(2);
    let config = RuntimeConfig {
        cache_snapshot_every: 1 << 20,
        cache_log_keep: 1024,
        backup_hold: hold,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    cluster.form(N).await;
    const VALUE: &[u8] = &[3; 128 << 10];
    let mut seq = 1u64;
    for i in 0..10 {
        write(&cluster, 10 * seq, put(&format!("k{i}"), VALUE, seq)).await;
        seq += 1;
    }
    let mut last = 0;
    for i in 0..10 {
        last = write(&cluster, 10 * seq, del(&format!("k{i}"), seq)).await;
        seq += 1;
    }
    cluster.committed_everywhere(N, last).await;
    for broker in BROKERS {
        cluster.runtime(broker).hold_for_backup().await;
    }
    assert_eq!(
        cluster
            .runtime(BROKERS[0])
            .reclaim_cache_space(&shard(N))
            .await,
        None,
        "backup hold must defer cache reclaim"
    );
    tokio::time::sleep(hold + Duration::from_millis(100)).await;
    let purged = cluster
        .runtime(BROKERS[0])
        .reclaim_cache_space(&shard(N))
        .await
        .expect("reclaimed after hold expired");
    assert!(purged >= last);
    cluster.stop().await;
}

/// **A cache snapshot taken at the entry count, with a few deletes after it,
/// does not stop the reclaim tick from freeing the segment.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reclaim_after_count_snapshot_with_deletes_frees_segment() {
    let config = RuntimeConfig {
        cache_snapshot_every: 8,
        cache_log_keep: 4,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    cluster.form(N).await;
    const VALUE: &[u8] = &[9; 128 << 10];
    let mut seq = 1u64;
    for i in 0..10 {
        write(&cluster, 10 * seq, put(&format!("k{i}"), VALUE, seq)).await;
        seq += 1;
    }
    // Wait for the entry-count snapshot to land (entries 0..=7 are 8 entries).
    eventually(|| {
        use openraft::async_runtime::watch::WatchReceiver;
        cluster
            .runtime(BROKERS[0])
            .group(&shard(N))?
            .raft()
            .metrics()
            .borrow_watched()
            .snapshot
            .map(|id| id.index)
    })
    .await;
    // Delete all keys after the count snapshot.
    let mut last = 0;
    for i in 0..10 {
        last = write(&cluster, 10 * seq, del(&format!("k{i}"), seq)).await;
        seq += 1;
    }
    cluster.committed_everywhere(N, last).await;
    for broker in BROKERS {
        eventually(|| (cluster.last_applied(broker, N)?.index >= Index::new(last)).then_some(()))
            .await;
        let purged = cluster
            .runtime(broker)
            .reclaim_cache_space(&shard(N))
            .await
            .expect("reclaimed");
        assert!(purged >= last, "{broker}: purged={purged} < last={last}");
    }
    agreed(&cluster).await;
    cluster.stop().await;
}

/// **A cache member that was down through a reclaim purge catches up via
/// snapshot install and matches the quorum state.**
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn down_cache_member_catches_up_after_reclaim_purge() {
    let config = RuntimeConfig {
        cache_snapshot_every: 1 << 20,
        cache_log_keep: 1024,
        ..timers()
    };
    let mut cluster = Cluster::with(config, true);
    cluster.form(N).await;
    let first = write(&cluster, 10, put("keep", b"v", 1)).await;
    cluster.committed_everywhere(N, first).await;

    let leader = cluster.elected(N).await;
    let down_broker = BROKERS
        .iter()
        .copied()
        .find(|b| *b != &*leader.broker)
        .expect("a follower");
    cut_off(&cluster, down_broker);

    const VALUE: &[u8] = &[5; 128 << 10];
    let mut seq = 2u64;
    for i in 0..10 {
        write(&cluster, 10 * seq, put(&format!("tmp{i}"), VALUE, seq)).await;
        seq += 1;
    }
    let mut last = 0;
    for i in 0..10 {
        last = write(&cluster, 10 * seq, del(&format!("tmp{i}"), seq)).await;
        seq += 1;
    }
    for broker in BROKERS {
        if broker != down_broker {
            eventually(|| {
                (cluster.last_applied(broker, N)?.index >= Index::new(last)).then_some(())
            })
            .await;
        }
    }
    // Wait until the leader observes `down_broker` as silent and reclaims past it.
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let purged = loop {
        if let Some(p) = cluster
            .runtime(&leader.broker)
            .reclaim_cache_space(&shard(N))
            .await
            && p >= last
        {
            break p;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "leader never reclaimed past silent follower"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(purged >= last);

    joined(&cluster, down_broker);
    eventually(|| (cluster.last_applied(down_broker, N)?.index >= Index::new(last)).then_some(()))
        .await;
    agreed(&cluster).await;
    cluster.stop().await;
}
