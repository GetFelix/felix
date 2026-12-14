//! Members opened as copies of their shard directories, through a root that
//! passed the gate.

use felix_storage::log::Index;
use felix_storage::raft_copy::{
    ControlPlaneCopy, CopyRoot, Evidence, Gate, RotateReason, check, kept_copies,
};
use felix_storage::{run_state, sim_fs, storage_identity};
use openraft::async_runtime::watch::WatchReceiver;

use super::*;

/// One data root per broker.
struct Roots {
    dir: TempDir,
    roots: HashMap<&'static str, CopyRoot>,
}

impl Roots {
    fn new() -> Self {
        let dir = tempdir().expect("dir");
        let mut roots = HashMap::new();
        for (n, broker) in BROKERS.iter().enumerate() {
            let copies = Self::start(&dir.path().join(broker), n as u8 + 1);
            roots.insert(*broker, copies);
        }
        Self { dir, roots }
    }

    /// A data root that starts with storage id `[id; 16]` and mints copy
    /// ids from `100 * id`.
    fn start(root: &Path, id: u8) -> CopyRoot {
        std::fs::create_dir_all(root).expect("root");
        storage_identity::load_or_create(root, || [id; 16]).expect("id");
        let Gate::Passed(passed) = check(
            root,
            Evidence {
                witness_dir: None,
                control_plane: None,
                restored: false,
            },
        )
        .expect("gate") else {
            panic!("a new root did not pass");
        };
        let next = std::sync::atomic::AtomicU64::new(100 * u64::from(id));
        CopyRoot::open(root, passed, move || {
            next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        })
    }

    /// `broker` loses its whole data root and starts on an empty one, under
    /// storage id `[id; 16]`.
    fn wipe(&mut self, broker: &'static str, id: u8) {
        drop(self.roots.remove(broker));
        let root = self.dir.path().join(broker);
        std::fs::remove_dir_all(&root).expect("wipe");
        self.roots.insert(broker, Self::start(&root, id));
    }

    fn shard_dir(&self, broker: &str) -> std::path::PathBuf {
        self.dir.path().join(broker).join("shards").join("0")
    }
}

/// How long a publish answered on a written majority may take.
const ANSWERED: Duration = Duration::from_secs(10);

/// Set in the process that poisons a log, see [`ran_in_poisoning_process`].
const POISONING_PROCESS: &str = "FELIX_TEST_POISONING_PROCESS";

/// A copy id is minted where the copy is, so the broker that forms a group
/// asks each other broker for its member. The set it forms names the copy
/// every directory holds, a silent broker stops it, and so does a member a
/// group already reached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_first_members_are_the_copies_the_brokers_hold() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut opened = BTreeSet::new();
    let mut logs = Vec::new();
    for broker in BROKERS {
        let member = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        opened.insert(member.member);
        logs.push(member.log);
    }
    let (a, key, within) = (cluster.runtime("a"), shard(0), Duration::from_secs(5));

    cluster.net.cut.lock().insert("c".into());
    match a.first_members(&key, BROKERS, within).await {
        Err(NotBlank::Unanswered(member, _)) => assert_eq!(&*member.broker, "c"),
        other => panic!("a silent broker counted as a member: {other:?}"),
    }
    cluster.net.cut.lock().clear();

    let members = a
        .first_members(&key, BROKERS, within)
        .await
        .expect("every broker is blank");
    assert_eq!(members, opened);
    assert!(members.iter().all(|member| member.copy != 0));
    // The questions are pre-votes: they leave the members as they were.
    for status in cluster.statuses(0) {
        assert_eq!(status.term, 0, "{status:?}");
    }

    a.initialize(&key, members).await.expect("initialize");
    cluster.elected(0).await;
    cluster.write(0, b"record").await;
    match cluster
        .runtime("b")
        .first_members(&key, BROKERS, within)
        .await
    {
        Err(NotBlank::Formed(_)) => {}
        other => panic!("a formed group looked blank: {other:?}"),
    }
    cluster.stop().await;
    for log in logs {
        log.close().await.expect("close");
    }
}

/// A broker a target adds joins by the copy its directory holds: the
/// leader asks for its id, as the first members are asked for, and the
/// driver adds that copy. A silent broker the group does not hold stops
/// the call.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_names_the_copy_a_new_broker_holds() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut opened = HashMap::new();
    let mut logs = Vec::new();
    for broker in BROKERS {
        let member = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        opened.insert(broker, member.member);
        logs.push(member.log);
    }
    let (a, key, within) = (cluster.runtime("a"), shard(0), Duration::from_secs(5));
    let first = a
        .first_members(&key, ["a", "b"], within)
        .await
        .expect("blank");
    // c is cut while the group forms, since it is no member yet and would
    // never see the leader.
    cluster.net.cut.lock().insert("c".into());
    a.initialize(&key, first).await.expect("initialize");
    cluster.elected(0).await;
    cluster.write(0, b"record").await;

    match a.target_members(&key, BROKERS, within).await {
        Err(NotBlank::Unanswered(member, _)) => assert_eq!(&*member.broker, "c"),
        other => panic!("a silent new broker got a member id: {other:?}"),
    }
    // A silent broker the group holds keeps the member it has.
    cluster.net.cut.lock().insert("b".into());
    cluster.net.cut.lock().remove("c");
    let kept = a
        .target_members(&key, BROKERS, within)
        .await
        .expect("members");
    assert_eq!(kept, opened.values().cloned().collect());
    cluster.net.cut.lock().clear();

    let voters = a
        .target_members(&key, BROKERS, within)
        .await
        .expect("members");
    assert_eq!(voters, opened.values().cloned().collect());
    let target = Target {
        voters: voters.clone(),
        version: TargetVersion {
            incarnation: 0,
            counter: 1,
        },
    };
    let _telling = Telling::start(cluster.runtimes(), key.clone(), target);
    eventually(|| {
        BROKERS
            .iter()
            .all(|broker| cluster.runtime(broker).group(&key).expect("group").voters() == voters)
            .then_some(())
    })
    .await;
    cluster.stop().await;
    for log in logs {
        log.close().await.expect("close");
    }
}

/// A target that leaves out the leader's own broker names no member there,
/// so draining the leader's broker can be asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_target_without_the_leaders_broker_leaves_its_member_out() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut opened = HashMap::new();
    let mut logs = Vec::new();
    for broker in BROKERS {
        let member = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        opened.insert(broker, member.member);
        logs.push(member.log);
    }
    let (a, key, within) = (cluster.runtime("a"), shard(0), Duration::from_secs(5));
    let first = a.first_members(&key, BROKERS, within).await.expect("blank");
    a.initialize(&key, first).await.expect("initialize");
    cluster.elected(0).await;

    let drained = a
        .target_members(&key, ["b", "c"], within)
        .await
        .expect("members");
    assert_eq!(drained, [opened["b"].clone(), opened["c"].clone()].into());
    cluster.stop().await;
    for log in logs {
        log.close().await.expect("close");
    }
}
/// The broker's members batch their log marks: a run of writes costs each
/// root a few synced mark writes (the votes and one batch a second), not one
/// per flush round, and the mark still catches up with the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_shipped_log_mark_is_one_write_a_second() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = Vec::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.push(opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&shard(0), members.clone())
            .await
            .expect("initialize");
    }
    let first = cluster.write(0, b"first").await;
    cluster.committed_everywhere(0, first).await;
    let term = |broker: &str| {
        cluster
            .runtime(broker)
            .status(&shard(0))
            .expect("status")
            .term
    };
    let before: HashMap<_, _> = BROKERS
        .iter()
        .map(|broker| {
            let sequence = roots.roots[broker].mark_log().sequence();
            (*broker, (sequence, term(broker)))
        })
        .collect();
    let started = std::time::Instant::now();
    let mut last = first;
    for _ in 0..100 {
        last = cluster.write(0, b"record").await;
    }
    cluster.committed_everywhere(0, last).await;
    let seconds = started.elapsed().as_secs_f64().ceil() as u64;
    for broker in BROKERS {
        let (sequence, at) = before[broker];
        let writes = roots.roots[broker].mark_log().sequence() - sequence;
        // A batch a second, one more for the tick either side, and an
        // election on a loaded runner costs a root a vote and its commit
        // (one spare). An exact mark would take about 100.
        let terms = term(broker) - at;
        assert!(
            writes <= seconds + 2 + 3 * terms,
            "{broker}: {writes} mark writes for 100 writes in {seconds} s over {terms} terms"
        );
    }
    let name = runtime::mark_name(&shard(0));
    let deadline = tokio::time::Instant::now() + PATIENCE;
    for broker in BROKERS {
        while roots.roots[broker]
            .mark_log()
            .marks(&name)
            .and_then(|marks| marks.log)
            .is_none_or(|at| at.index < Index::new(last))
        {
            assert!(
                tokio::time::Instant::now() < deadline,
                "{broker}: the batched mark never caught up"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    cluster.stop().await;
    for log in logs {
        log.close().await.expect("close");
    }
}

/// One broker's copy under a batch that never ticks again after the open,
/// with five records written.
async fn written_under_an_idle_batch(cluster: &mut Cluster, roots: &Roots) -> (OpenedMember, u64) {
    let opened = cluster
        .runtime("a")
        .open_copy(
            group(0),
            &roots.shard_dir("a"),
            log_config(),
            &roots.roots["a"],
        )
        .await
        .expect("open copy");
    cluster
        .runtime("a")
        .initialize(&shard(0), BTreeSet::from([opened.member.clone()]))
        .await
        .expect("initialize");
    let mut last = 0;
    for _ in 0..5 {
        last = cluster.write(0, b"record").await;
    }
    assert!(log_mark(roots) < Some(last), "the batch ran");
    (opened, last)
}

fn idle_batch() -> Cluster {
    Cluster::with(
        RuntimeConfig {
            log_mark: felix_storage::raft_copy::LogMarkMode::Batched(Duration::from_secs(3600)),
            ..timers()
        },
        true,
    )
}

fn log_mark(roots: &Roots) -> Option<u64> {
    roots.roots["a"]
        .mark_log()
        .marks(&runtime::mark_name(&shard(0)))
        .and_then(|marks| marks.log)
        .map(|at| at.index)
        .map(Index::get)
}

/// A copy closed before its batch ran comes back with its log mark at what
/// it recovered, before any append: otherwise the mark trails the log until
/// the next write, however long that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reopened_copy_marks_what_it_recovered() {
    let mut cluster = idle_batch();
    let roots = Roots::new();
    let (first, last) = written_under_an_idle_batch(&mut cluster, &roots).await;
    assert!(cluster.runtime("a").close(&shard(0)).await);
    first.log.close().await.expect("close");
    assert!(log_mark(&roots) < Some(last), "the close marked the log");

    let second = cluster
        .runtime("a")
        .open_copy(
            group(0),
            &roots.shard_dir("a"),
            log_config(),
            &roots.roots["a"],
        )
        .await
        .expect("reopen");
    assert_eq!(log_mark(&roots), Some(last));
    cluster.stop().await;
    second.log.close().await.ok();
}

/// A planned stop writes the batched log marks once more, so they end at
/// the flushed log instead of up to a batch interval behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_planned_stop_writes_the_last_batch() {
    let mut cluster = idle_batch();
    let roots = Roots::new();
    let (opened, last) = written_under_an_idle_batch(&mut cluster, &roots).await;
    cluster.stop().await;
    assert_eq!(log_mark(&roots), Some(last));
    opened.log.close().await.expect("close");
}

/// A copy whose directory was wiped comes back under a new id. A request
/// for the old id is refused, the group still counts the old id as its
/// voter, and the new copy never votes: the old promise is not made again
/// from an empty log.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wiped_copy_comes_back_under_a_new_id_that_does_not_vote() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = HashMap::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        assert_eq!(
            opened.rotation.as_ref().map(|rotation| rotation.reason),
            Some(RotateReason::Empty)
        );
        members.insert(opened.member);
        logs.insert(broker, opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&shard(0), members.clone())
            .await
            .expect("initialize");
    }
    cluster.write(0, b"before").await;

    let old = cluster
        .runtime("c")
        .status(&shard(0))
        .expect("status")
        .member;
    // Out of the cluster's view: a member that hears from no leader would
    // keep `elected` waiting.
    cluster.net.cut.lock().insert("c".into());
    assert!(cluster.runtime("c").close(&shard(0)).await);
    logs.remove("c").expect("log").close().await.expect("close");
    std::fs::remove_dir_all(roots.shard_dir("c")).expect("wipe");
    let reopened = cluster
        .runtime("c")
        .open_copy(
            group(0),
            &roots.shard_dir("c"),
            log_config(),
            &roots.roots["c"],
        )
        .await
        .expect("reopen");
    assert_eq!(
        reopened.rotation.as_ref().map(|rotation| rotation.reason),
        Some(RotateReason::Empty)
    );
    let new = reopened.member.clone();
    assert_eq!(new.broker, old.broker);
    assert_ne!(new.copy, old.copy);

    let request = RaftRequest {
        group: group(0),
        reform_epoch: 0,
        to: old.clone(),
        beat: crate::raft::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: {
            let candidate = LeaderIdOf::<ShardTypes>::new(99, MemberId::new("b", 1));
            let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(candidate, false);
            Request::Vote(VoteRequest::new(vote, None))
        },
    };
    assert!(matches!(
        cluster.runtime("c").handle_unchecked(request).await,
        Err(Refused::OtherCopy(_, copy)) if copy == new.copy
    ));

    // The group goes on with the two copies kept.
    cluster.write(0, b"after").await;
    let leader = cluster.elected(0).await;
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let voters: BTreeSet<MemberId> = member
        .raft()
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    assert!(
        voters.contains(&old) && !voters.contains(&new),
        "{voters:?}"
    );
    let status = cluster.runtime("c").status(&shard(0)).expect("status");
    assert_eq!(status.member, new);
    assert_eq!(status.role, Role::Learner);
    assert_eq!(status.term, 0, "the new copy voted");

    reopened.log.close().await.ok();
    cluster.stop().await;
    for (_, log) in logs {
        log.close().await.ok();
    }
}

/// The acceptance of issue #1331 on a Raft shard: a wiped voter never votes
/// under its old member id, and an acknowledged record it held survives
/// every later election. `a` leads and `b` and `c` follow; R is
/// acknowledged on `a` and `b` while `c` lags. `b` loses its data root and
/// comes back under a new storage id and copy id. With `a` down, `b` and
/// `c` would elect `c` without R if `b` voted as the voter it was. They do
/// not: every vote asked of `b`'s old id is refused, and no leader is
/// elected. Once `a` is back, R is read where it was kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wiped_voter_never_votes_under_its_old_id_and_its_record_survives() {
    let mut cluster = Cluster::new(true);
    let mut roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = HashMap::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.insert(broker, opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&shard(0), members.clone())
            .await
            .expect("initialize");
    }
    let before = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, before).await;

    let leader = cluster.elected(0).await;
    let a: &'static str = BROKERS
        .into_iter()
        .find(|broker| *broker == &*leader.broker)
        .expect("a broker");
    let mut followers = BROKERS.into_iter().filter(|broker| *broker != a);
    let b = followers.next().expect("a follower");
    let c = followers.next().expect("another follower");
    let old = cluster.runtime(b).status(&shard(0)).expect("status").member;

    // R is acknowledged with `a` and `b` holding it, `c` lagging.
    cluster.net.cut.lock().insert(c.into());
    cluster.net.muted.lock().insert(c.into());
    let engine = RaftEngine::new(cluster.runtime(a));
    let r = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(Batch {
            expected: None,
            trim: None,
            commit: false,
            records: vec![Record {
                timestamp_micros: 1_700_000_000,
                payload: Bytes::from_static(b"R"),
                headers: None,
            }],
            ack: AckAt::Flushed,
            term: None,
            producer: None,
            publisher: None,
        })
        .await
        .expect("written");
    engine
        .shard(&shard(0))
        .expect("a member here")
        .await_commit(r, PATIENCE)
        .await
        .expect("R acknowledged");
    let r_at = r.end - 1;
    let read_r = async |log: &FrameStore| {
        let range = felix_storage::log::ReadRange {
            start: r_at,
            max_bytes: 1 << 20,
        };
        let records = log.read_range_with_trims(range).await.expect("read");
        records.first().map(|record| record.payload.clone())
    };
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while read_r(&logs[b]).await.as_deref() != Some(&b"R"[..]) {
        assert!(tokio::time::Instant::now() < deadline, "{b} never held R");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_ne!(
        read_r(&logs[c]).await.as_deref(),
        Some(&b"R"[..]),
        "{c} was not lagging"
    );

    // `b` loses its data root and starts again on an empty one.
    let old_storage = roots.roots[b].storage_id();
    cluster.net.cut.lock().insert(b.into());
    assert!(cluster.runtime(b).close(&shard(0)).await);
    logs.remove(b).expect("log").close().await.expect("close");
    roots.wipe(b, 9);
    assert_ne!(roots.roots[b].storage_id(), old_storage);
    let reopened = cluster
        .runtime(b)
        .open_copy(group(0), &roots.shard_dir(b), log_config(), &roots.roots[b])
        .await
        .expect("reopen");
    let new = reopened.member.clone();
    assert_eq!(new.broker, old.broker);
    assert_ne!(new.copy, old.copy);

    // `a` goes down; `b` and `c` hear each other and nobody else.
    {
        let mut cut = cluster.net.cut.lock();
        cut.clear();
        cut.insert(a.into());
    }
    {
        let mut muted = cluster.net.muted.lock();
        muted.clear();
        muted.insert(a.into());
    }
    let since = cluster.net.votes.lock().len();
    let settle = tokio::time::Instant::now() + 3 * timers().election_max;
    while tokio::time::Instant::now() < settle {
        for broker in [b, c] {
            let status = cluster.runtime(broker).status(&shard(0));
            assert!(
                status.is_none_or(|status| status.role != Role::Leader),
                "{broker} was elected without R"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let votes: Vec<VoteSeen> = cluster.net.votes.lock()[since..].to_vec();
    let asked_old: Vec<_> = votes.iter().filter(|seen| seen.to == old).collect();
    assert!(
        !asked_old.is_empty(),
        "{c} never asked {b}'s old id for a vote: {votes:?}"
    );
    assert!(
        asked_old
            .iter()
            .all(|seen| seen.answer == VoteAnswer::OtherCopy),
        "{b}'s old id answered a vote: {asked_old:?}"
    );
    assert!(
        votes
            .iter()
            .all(|seen| seen.from != old && seen.from != new),
        "{b} asked for a vote: {votes:?}"
    );
    let status = cluster.runtime(b).status(&shard(0)).expect("status");
    assert_eq!(status.member, new);
    assert_eq!(status.role, Role::Learner);
    assert_eq!(status.term, 0, "the new copy voted");

    // `a` comes back, and R is still there. `b`'s new copy is not in the
    // membership, so it hears no leader and is left out of the look.
    cluster.net.muted.lock().clear();
    {
        let mut cut = cluster.net.cut.lock();
        cut.clear();
        cut.insert(b.into());
    }
    let after = cluster.write(0, b"after").await;
    assert!(after > r_at);
    for broker in [a, c] {
        let deadline = tokio::time::Instant::now() + PATIENCE;
        loop {
            let held = read_r(&logs[broker]).await;
            if held.as_deref() == Some(&b"R"[..]) {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "{broker} lost R: {held:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    reopened.log.close().await.ok();
    cluster.stop().await;
    for (_, log) in logs {
        log.close().await.ok();
    }
}

/// A copy syncs its root's vouched-unsynced marker before its written
/// position reaches a leader, and the leader does before it counts its own
/// unsynced write. A copy whose marker does not sync sends no written
/// report. The leader still counts its answers to appends, which on this
/// fsync-on-commit log come after the fsync, so it is never counted past
/// what it has synced.
///
/// It poisons a log, so the body runs in a process of its own.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_written_report_leaves_only_after_the_roots_marker_is_synced() {
    if ran_in_poisoning_process(
        "raft::tests::identity::a_written_report_leaves_only_after_the_roots_marker_is_synced",
    )
    .await
    {
        return;
    }
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = Vec::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.push(opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&shard(0), members.clone())
            .await
            .expect("initialize");
    }
    let before = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, before).await;
    let vouched = |broker: &str| {
        run_state::vouched_unsynced(&roots.dir.path().join(broker)).expect("read the marker")
    };
    for broker in BROKERS {
        assert!(!vouched(broker), "{broker} vouched with no report asked");
    }

    let leader = cluster.elected(0).await;
    let mut followers = BROKERS
        .iter()
        .copied()
        .filter(|broker| *broker != &*leader.broker);
    let silent = followers.next().expect("a follower");
    let telling = followers.next().expect("another follower");
    roots.roots[silent].mark_log().fail_vouch();

    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    let member_of = |broker: &str| {
        let status = cluster.runtime(broker).status(&shard(0));
        status.expect("status").member
    };
    let group = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let reported = |broker: &str| {
        let reports = cluster.net.written_reports.lock();
        reports.iter().any(|from| from == broker)
    };
    // The first wait makes the leader ask; later appends carry the ask.
    while !reported(telling) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no written report arrived"
        );
        let batch = Batch {
            expected: None,
            trim: None,
            commit: false,
            records: vec![Record {
                timestamp_micros: 1_700_000_000,
                payload: Bytes::from_static(b"relaxed"),
                headers: None,
            }],
            ack: AckAt::Written,
            term: None,
            producer: None,
            publisher: None,
        };
        let written = engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(batch)
            .await
            .expect("written");
        engine
            .shard(&shard(0))
            .expect("a member here")
            .await_quorum_ack(written, AckAt::Written, PATIENCE)
            .await
            .expect("acknowledged");
        cluster.committed_everywhere(0, written.end - 1).await;
    }
    assert!(vouched(telling), "a report left before its marker");
    assert!(
        vouched(&leader.broker),
        "the leader counted its own unsynced write before its marker"
    );
    assert!(!vouched(silent));
    assert!(
        !reported(silent),
        "a copy whose marker did not sync reported"
    );
    // Its answers still count, but only once its fsync is through: with the
    // next flush failing, a write it holds is never counted.
    let positions = cluster
        .runtime(silent)
        .group(&shard(0))
        .expect("group")
        .positions();
    let counted = || group.reports().from(&member_of(silent));
    // A commit index can reach the follower on a heartbeat before the
    // leader has counted its answer to the append.
    while counted().is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the unmarked copy's answers were not counted"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let log = &logs[BROKERS
        .iter()
        .position(|broker| *broker == silent)
        .expect("silent")];
    log.fail_flush_past(Index::new(log.tail_offset().await.expect("tail")));
    let held = positions.borrow().written.expect("written").index;
    let batch = Batch {
        expected: None,
        trim: None,
        commit: false,
        records: vec![Record {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(b"unsynced"),
            headers: None,
        }],
        ack: AckAt::Written,
        term: None,
        producer: None,
        publisher: None,
    };
    let written = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch)
        .await
        .expect("written");
    engine
        .shard(&shard(0))
        .expect("a member here")
        .await_quorum_ack(written, AckAt::Written, PATIENCE)
        .await
        .expect("acknowledged by the leader and the marked copy");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while positions.borrow().written.is_none_or(|at| at.index <= held) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the unmarked copy never wrote the entry"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // Long enough for an answer at the write to have been counted.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let counted = counted().expect("counted");
    assert!(
        counted.index <= held,
        "an unmarked copy counted at {counted:?}, past its fsync at index {held}"
    );

    cluster.stop().await;
    for log in logs {
        log.close().await.ok();
    }
}

/// The leader's own marker syncs before it counts its unsynced write, but a
/// slow sync holds up only the written count. The commit still acknowledges,
/// and a write that cannot commit still times out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_marker_sync_does_not_hold_the_commit_or_the_timeout() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = Vec::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.push(opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&shard(0), members.clone())
            .await
            .expect("initialize");
    }
    let before = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, before).await;
    let leader = cluster.elected(0).await;
    let stalled = roots.roots[&*leader.broker].mark_log().stall_vouch().await;

    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    let batch = |payload: &'static [u8]| Batch {
        expected: None,
        trim: None,
        commit: false,
        records: vec![Record {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(payload),
            headers: None,
        }],
        ack: AckAt::Written,
        term: None,
        producer: None,
        publisher: None,
    };
    // Well inside the wait's own timeout, so a wait stuck behind the marker
    // fails here.
    let soon = Duration::from_secs(20);
    let written = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(b"commits"))
        .await
        .expect("written");
    let acked = engine
        .shard(&shard(0))
        .expect("a member here")
        .await_quorum_ack(written, AckAt::Written, PATIENCE);
    tokio::time::timeout(soon, acked)
        .await
        .expect("the commit waited on the marker")
        .expect("acknowledged at its commit");

    // No follower answers, so nothing commits.
    for broker in BROKERS.iter().filter(|broker| **broker != &*leader.broker) {
        cluster.net.cut.lock().insert((*broker).into());
    }
    let stuck = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(b"stuck"))
        .await
        .expect("written");
    let brief = Duration::from_millis(200);
    let timed_out = engine
        .shard(&shard(0))
        .expect("a member here")
        .await_quorum_ack(stuck, AckAt::Written, brief);
    let timed_out = tokio::time::timeout(soon, timed_out)
        .await
        .expect("the timeout waited on the marker");
    assert!(
        matches!(timed_out, Err(crate::engine::CommitError::TimedOut { .. })),
        "{timed_out:?}"
    );
    assert!(
        !run_state::vouched_unsynced(&roots.dir.path().join(&*leader.broker)).expect("read"),
        "the marker was written while stalled"
    );
    drop(stalled);

    cluster.stop().await;
    for log in logs {
        log.close().await.ok();
    }
}

/// Start a run on `root`, which is on the simulated filesystem, as a broker
/// whose own fsync mode is `OnCommit`, and open it as a
/// copy root. `control_plane` stands in for the control plane's copy of the
/// root sequence, which a restart compares against.
fn start_sim_run(root: &Path, mint_from: u64, control_plane: Option<ControlPlaneCopy>) -> CopyRoot {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let relaxed = run_state::relaxed(&log_config().fsync_mode);
    run_state::begin(
        root,
        relaxed,
        None,
        Some(sim_fs::boot_id(root).expect("boot")),
        || false,
        || {
            let mut id = [0x5A; 16];
            let n = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            id[8..].copy_from_slice(&n.to_be_bytes());
            id
        },
    )
    .expect("begin a run");
    let Gate::Passed(passed) = check(
        root,
        Evidence {
            witness_dir: None,
            control_plane,
            restored: false,
        },
    )
    .expect("gate") else {
        panic!("{} did not pass the gate", root.display());
    };
    let next = std::sync::atomic::AtomicU64::new(mint_from);
    CopyRoot::open(root, passed, move || {
        next.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    })
}

/// Issue #2423. Every broker's own fsync mode is `OnCommit`, but a Raft copy
/// reports a record written before its fsync, and the leader counts that for
/// a relaxed stream. The leader and follower F1 write record R, and R is
/// acknowledged on the written count while F2 is cut off. Then F1 loses
/// power before R is synced. It synced its root's marker before the report
/// left, so it boots under a new storage id and its copy with it. With the leader cut off, F1
/// and F2 cannot elect a leader without R, and once the leader is back R
/// commits.
///
/// The roots are on the simulated filesystem. The cut lands in R's append on
/// F1, so R comes back torn and recovery drops it, and whatever F1 writes
/// after the cut, its log mark included, is lost at the reboot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_back_from_a_power_cut_does_not_vote_with_the_cut_log() {
    power_cut_keeps(Acked::Counted).await;
}

/// The same loss, with R a `Quorum` publish on a stream not fsynced on
/// commit: its publisher is answered on the written majority, so R is a
/// record a client was told is kept.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_publish_answered_on_a_written_majority_survives_a_power_cut() {
    power_cut_keeps(Acked::Published).await;
}

/// How R is acknowledged in [`power_cut_keeps`].
#[derive(Clone, Copy)]
enum Acked {
    /// A wait on the written count.
    Counted,
    /// A publish answered at `AnswerAt::Majority`.
    Published,
}

async fn power_cut_keeps(acked: Acked) {
    let dir = tempdir().expect("dir");
    let root_of = |broker: &str| dir.path().join(broker);
    let mut roots = HashMap::new();
    for (n, broker) in BROKERS.iter().enumerate() {
        sim_fs::register_root(&root_of(broker));
        roots.insert(
            *broker,
            start_sim_run(&root_of(broker), 100 * (n as u64 + 1), None),
        );
    }
    let shard_dir = |broker: &str| root_of(broker).join("shards").join("0");
    let mut cluster = Cluster::new(true);
    let mut members = BTreeSet::new();
    let mut logs = HashMap::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(group(0), &shard_dir(broker), log_config(), &roots[broker])
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.insert(broker, opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&shard(0), members.clone())
            .await
            .expect("initialize");
    }
    let before = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, before).await;

    let leader = cluster.elected(0).await;
    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    let batch = |payload: &'static [u8]| Batch {
        expected: None,
        trim: None,
        commit: false,
        records: vec![Record {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(payload),
            headers: None,
        }],
        ack: AckAt::Written,
        term: None,
        producer: None,
        publisher: None,
    };
    let mut followers = BROKERS
        .iter()
        .copied()
        .filter(|broker| *broker != &*leader.broker);
    let failing = followers.next().expect("a follower");
    let other = followers.next().expect("another follower");
    let old = cluster
        .runtime(failing)
        .status(&shard(0))
        .expect("status")
        .member;
    let heard = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let written_reports = || {
        let reports = cluster.net.written_reports.lock();
        reports.iter().filter(|from| *from == failing).count()
    };
    // Each pass is a write the leader counts on the written count, which is
    // what makes it ask for reports; a commit already there never does.
    let count_one = async || {
        let again = engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(batch(b"primed"))
            .await
            .expect("written");
        engine
            .shard(&shard(0))
            .expect("a member here")
            .await_quorum_ack(again, AckAt::Written, PATIENCE)
            .await
            .expect("acknowledged");
        engine
            .shard(&shard(0))
            .expect("a member here")
            .await_commit(again, PATIENCE)
            .await
            .expect("committed");
        cluster.committed_everywhere(0, again.end - 1).await;
    };

    // While the follower's marker cannot sync, the leader still hears from
    // it: an append this log fsynced before answering counts as a report,
    // and needs no marker. Only a report ahead of the fsync does.
    let stalled = roots[failing].mark_log().stall_vouch().await;
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while heard.reports().from(&old).is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower's answers were never counted"
        );
        count_one().await;
    }
    assert_eq!(
        written_reports(),
        0,
        "a written report left before its marker"
    );
    assert!(
        !sim_fs::entry_is_durable(&root_of(failing), run_state::VOUCHED_UNSYNCED_FILE_NAME)
            .expect("simulated root"),
        "the marker synced while it was held"
    );

    drop(stalled);
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while written_reports() == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never vouched"
        );
        count_one().await;
    }
    // The leader counts this copy ahead of its fsync from here on, so the
    // marker has to be on the device already, not only in the page cache.
    assert!(
        sim_fs::entry_is_durable(&root_of(failing), run_state::VOUCHED_UNSYNCED_FILE_NAME)
            .expect("simulated root"),
        "a report left before its marker was synced"
    );
    let log = logs.remove(failing).expect("log");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while log.durable_offset() < log.tail_offset().await.expect("tail") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never synced"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    // What the control plane would hold: the root as of the cut.
    let held = ControlPlaneCopy {
        storage_id: roots[failing].storage_id(),
        sequence: roots[failing].mark_log().sequence(),
    };
    let cut = Arc::new(std::sync::atomic::AtomicBool::new(false));
    {
        let cut = Arc::clone(&cut);
        sim_fs::arm_power_cut(&root_of(failing), 7, move |_, _| {
            cut.store(true, std::sync::atomic::Ordering::Release);
        })
        .expect("arm the cut");
    }
    cluster.net.cut.lock().insert(other.into());
    cluster.net.muted.lock().insert(other.into());
    let r_at = match acked {
        Acked::Counted => {
            let r = engine
                .shard(&shard(0))
                .expect("a member here")
                .propose(batch(b"R"))
                .await
                .expect("written");
            engine
                .shard(&shard(0))
                .expect("a member here")
                .await_quorum_ack(r, AckAt::Written, PATIENCE)
                .await
                .expect("R acknowledged on the written count");
            r.end - 1
        }
        Acked::Published => {
            let (broker, handle) = super::deliver::broker_on(&engine).await;
            let proposed = engine
                .shard(&shard(0))
                .expect("a member here")
                .publish(
                    &broker,
                    &handle,
                    None,
                    vec![Bytes::from_static(b"R")],
                    AckAt::Written,
                    AnswerAt::Majority,
                    PATIENCE,
                )
                .expect("proposed");
            let answered = tokio::time::timeout(ANSWERED, tokio::spawn(proposed.complete()));
            let outcome = answered
                .await
                .expect("R answered")
                .expect("joined")
                .expect("R answered on the written majority");
            outcome.offsets.expect("offsets").0
        }
    };
    assert!(
        cut.load(std::sync::atomic::Ordering::Acquire),
        "the power was not cut in R's append"
    );

    // F1 boots again.
    cluster.net.cut.lock().insert(failing.into());
    assert!(cluster.runtime(failing).close(&shard(0)).await);
    let _ = log.close().await;
    drop(roots.remove(failing));
    assert!(sim_fs::reboot(&root_of(failing)).expect("reboot"));
    let root = start_sim_run(&root_of(failing), 900, Some(held));
    let reopened = cluster
        .runtime(failing)
        .open_copy(group(0), &shard_dir(failing), log_config(), &root)
        .await
        .expect("reopen");

    // The leader goes away and F2 comes back. A copy that kept its id would
    // elect a leader with F2, and neither holds R.
    {
        let mut cut = cluster.net.cut.lock();
        cut.clear();
        cut.insert(leader.broker.to_string());
    }
    {
        let mut muted = cluster.net.muted.lock();
        muted.clear();
        muted.insert(leader.broker.to_string());
    }
    let settle = tokio::time::Instant::now() + 3 * timers().election_max;
    while tokio::time::Instant::now() < settle {
        for broker in [failing, other] {
            let status = cluster.runtime(broker).status(&shard(0));
            assert!(
                status.is_none_or(|status| status.role != Role::Leader),
                "{broker} was elected without R"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The leader comes back, and R commits where it was written.
    cluster.net.muted.lock().clear();
    {
        let mut cut = cluster.net.cut.lock();
        cut.clear();
        cut.insert(failing.into());
    }
    let after = cluster.write(0, b"after").await;
    assert!(after > r_at);
    for broker in [&*leader.broker, other] {
        let range = felix_storage::log::ReadRange {
            start: r_at,
            max_bytes: 1 << 20,
        };
        let records = logs[broker]
            .read_range_with_trims(range)
            .await
            .expect("read");
        assert_eq!(
            records.first().map(|record| &record.payload[..]),
            Some(&b"R"[..]),
            "{broker} lost R"
        );
    }
    assert_eq!(
        reopened.rotation.as_ref().map(|rotation| rotation.reason),
        Some(RotateReason::StorageId)
    );
    assert_ne!(reopened.member.copy, old.copy);
    let status = cluster.runtime(failing).status(&shard(0)).expect("status");
    assert_eq!(status.role, Role::Learner);

    reopened.log.close().await.ok();
    cluster.stop().await;
    for (_, log) in logs {
        log.close().await.ok();
    }
    for broker in BROKERS {
        sim_fs::unregister_root(&root_of(broker));
    }
}

/// Issue #2469. The leader and follower F1 write record R, and R is
/// acknowledged on the written count while F2 is cut off. F1's flush fails,
/// so a restart would cut its log back to the last sync, without R. It comes
/// back under a new copy id instead. With the leader cut off, F1 and F2
/// cannot elect a leader without R, and once the leader is back R commits.
///
/// The body runs in a process of its own. A poisoned log is counted for the
/// whole process and never forgotten, and the replica tests in this binary
/// attest no trusted copy once one is.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_whose_flush_failed_does_not_vote_with_the_cut_log() {
    flush_failed_copy(
        "raft::tests::identity::a_copy_whose_flush_failed_does_not_vote_with_the_cut_log",
        false,
    )
    .await;
}

/// Issue #2475. As above, but the poison marker cannot be written either,
/// and F1 is reopened in the same process, so no run record rotates it. The
/// kernel may drop pages a failed fsync left behind: the test cuts F1's
/// segments back to their length at the last sync before the reopen. F1
/// still comes back under a new copy id.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_reopened_after_a_failed_flush_and_marker_does_not_vote() {
    flush_failed_copy(
        "raft::tests::identity::a_copy_reopened_after_a_failed_flush_and_marker_does_not_vote",
        true,
    )
    .await;
}

/// The length of every segment file in `dir`.
fn segment_lengths(dir: &Path) -> Vec<(std::path::PathBuf, u64)> {
    std::fs::read_dir(dir)
        .expect("shard dir")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "log"))
        .map(|path| {
            let len = std::fs::metadata(&path).expect("segment").len();
            (path, len)
        })
        .collect()
}

/// Run the test `name` again in a child process and check it passed, unless
/// this is that child. True when the caller should return: a poisoned log is
/// counted for the whole process and never forgotten, and the replica tests
/// in this binary attest no trusted copy once one is.
async fn ran_in_poisoning_process(name: &str) -> bool {
    if std::env::var_os(POISONING_PROCESS).is_some() {
        return false;
    }
    let name = name.to_owned();
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(std::env::current_exe().expect("this binary"))
            .args(["--exact", &name, "--nocapture"])
            .env(POISONING_PROCESS, "1")
            .output()
            .expect("child")
    })
    .await
    .expect("join");
    let stdout = String::from_utf8_lossy(&output.stdout);
    // "1 passed": a filter that matched nothing also exits 0.
    assert!(
        output.status.success() && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    true
}

/// The body of the two tests above. `marker_fails` fails the poison marker
/// write and cuts F1's log back to its last sync before the reopen.
async fn flush_failed_copy(name: &str, marker_fails: bool) {
    if ran_in_poisoning_process(name).await {
        return;
    }
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = HashMap::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.insert(broker, opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&shard(0), members.clone())
            .await
            .expect("initialize");
    }
    let before = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, before).await;

    let leader = cluster.elected(0).await;
    let engine = RaftEngine::new(cluster.runtime(&leader.broker));
    let batch = |payload: &'static [u8]| Batch {
        expected: None,
        trim: None,
        commit: false,
        records: vec![Record {
            timestamp_micros: 1_700_000_000,
            payload: Bytes::from_static(payload),
            headers: None,
        }],
        ack: AckAt::Written,
        term: None,
        producer: None,
        publisher: None,
    };
    // A wait on the written count makes the leader ask for reports.
    let primed = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(b"primed"))
        .await
        .expect("written");
    engine
        .shard(&shard(0))
        .expect("a member here")
        .await_quorum_ack(primed, AckAt::Written, PATIENCE)
        .await
        .expect("acknowledged");
    engine
        .shard(&shard(0))
        .expect("a member here")
        .await_commit(primed, PATIENCE)
        .await
        .expect("committed");
    cluster.committed_everywhere(0, primed.end - 1).await;

    let mut followers = BROKERS
        .iter()
        .copied()
        .filter(|broker| *broker != &*leader.broker);
    let failing = followers.next().expect("a follower");
    let other = followers.next().expect("another follower");
    // A first report waits on its root's marker, and is dropped if the
    // append's answer is ready before it. Later ones do not wait.
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while !run_state::vouched_unsynced(&roots.dir.path().join(failing)).expect("read the marker") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never vouched"
        );
        let again = engine
            .shard(&shard(0))
            .expect("a member here")
            .propose(batch(b"primed"))
            .await
            .expect("written");
        // The leader asks for reports only once a wait has had to count
        // them, which a commit that is already there never does.
        engine
            .shard(&shard(0))
            .expect("a member here")
            .await_quorum_ack(again, AckAt::Written, PATIENCE)
            .await
            .expect("acknowledged");
        cluster.committed_everywhere(0, again.end - 1).await;
    }
    let old = cluster
        .runtime(failing)
        .status(&shard(0))
        .expect("status")
        .member;
    let log = logs.remove(failing).expect("log");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while log.durable_offset() < log.tail_offset().await.expect("tail") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never synced"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let synced = segment_lengths(&roots.shard_dir(failing));
    if marker_fails {
        log.fail_poison_marker();
    }
    // Only the flush of R fails: an idle flush in between passes and leaves
    // the failure armed.
    let armed = log.tail_offset().await.expect("tail");
    log.fail_flush_past(Index::new(armed));
    cluster.net.cut.lock().insert(other.into());
    cluster.net.muted.lock().insert(other.into());
    // The failing flush would answer the append with an error at once, and
    // the answer beats the written report, which is then dropped. Hold the
    // flush until the report has left.
    let reported = |net: &Net| {
        net.written_reports
            .lock()
            .iter()
            .filter(|from| from.as_str() == failing)
            .count()
    };
    let before_r = reported(&cluster.net);
    let held = log.hold_flushes().await;
    let r = engine
        .shard(&shard(0))
        .expect("a member here")
        .propose(batch(b"R"))
        .await
        .expect("written");
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while reported(&cluster.net) == before_r {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never reported R written"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    drop(held);
    engine
        .shard(&shard(0))
        .expect("a member here")
        .await_quorum_ack(r, AckAt::Written, PATIENCE)
        .await
        .expect("R acknowledged on the written count");
    let committed = cluster
        .runtime(&leader.broker)
        .status(&shard(0))
        .expect("status")
        .committed;
    assert!(
        committed.is_none_or(|at| at < r.end - 1),
        "R committed, so it was not acknowledged on the written count alone"
    );
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while !log.is_poisoned() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the flush never failed"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        armed >= log.durable_offset(),
        "R was written past the last sync"
    );

    // F1 restarts.
    cluster.net.cut.lock().insert(failing.into());
    assert!(cluster.runtime(failing).close(&shard(0)).await);
    // A poisoned log has nothing left to flush, so its close may fail.
    let _ = log.close().await;
    if marker_fails {
        assert!(
            !roots.shard_dir(failing).join("poisoned").exists(),
            "the marker was written"
        );
        for (path, len) in &synced {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(path)
                .expect("segment");
            file.set_len(*len).expect("cut");
        }
    }
    let reopened = cluster
        .runtime(failing)
        .open_copy(
            group(0),
            &roots.shard_dir(failing),
            log_config(),
            &roots.roots[failing],
        )
        .await
        .expect("reopen");

    // The leader goes away and F2 comes back. A cut copy that kept its id
    // would elect a leader with F2, and neither holds R.
    {
        let mut cut = cluster.net.cut.lock();
        cut.clear();
        cut.insert(leader.broker.to_string());
    }
    {
        let mut muted = cluster.net.muted.lock();
        muted.clear();
        muted.insert(leader.broker.to_string());
    }
    let settle = tokio::time::Instant::now() + 3 * timers().election_max;
    while tokio::time::Instant::now() < settle {
        for broker in [failing, other] {
            let status = cluster.runtime(broker).status(&shard(0));
            assert!(
                status.is_none_or(|status| status.role != Role::Leader),
                "{broker} was elected without R"
            );
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The leader comes back, and a write in whatever term follows commits R
    // where it was written. The new copy is left out: nothing is sent to it.
    cluster.net.muted.lock().clear();
    {
        let mut cut = cluster.net.cut.lock();
        cut.clear();
        cut.insert(failing.into());
    }
    let after = cluster.write(0, b"after").await;
    assert!(after > r.end - 1);
    for broker in [&*leader.broker, other] {
        let range = felix_storage::log::ReadRange {
            start: r.end - 1,
            max_bytes: 1 << 20,
        };
        let records = logs[broker]
            .read_range_with_trims(range)
            .await
            .expect("read");
        assert_eq!(
            records.first().map(|record| &record.payload[..]),
            Some(&b"R"[..]),
            "{broker} lost R"
        );
    }

    assert_eq!(
        reopened.rotation.as_ref().map(|rotation| rotation.reason),
        Some(RotateReason::Poisoned)
    );
    let new = reopened.member.clone();
    assert_eq!(new.broker, old.broker);
    assert_ne!(new.copy, old.copy);
    let request = RaftRequest {
        group: group(0),
        reform_epoch: 0,
        to: old.clone(),
        beat: crate::raft::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: {
            let candidate = LeaderIdOf::<ShardTypes>::new(99, MemberId::new("b", 1));
            let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(candidate, false);
            Request::Vote(VoteRequest::new(vote, None))
        },
    };
    assert!(matches!(
        cluster.runtime(failing).handle_unchecked(request).await,
        Err(Refused::OtherCopy(_, copy)) if copy == new.copy
    ));
    let member = cluster
        .runtime(&leader.broker)
        .group(&shard(0))
        .expect("group");
    let voters: BTreeSet<MemberId> = member
        .raft()
        .metrics()
        .borrow_watched()
        .membership_config
        .membership()
        .voter_ids()
        .collect();
    assert!(
        voters.contains(&old) && !voters.contains(&new),
        "{voters:?}"
    );
    let status = cluster.runtime(failing).status(&shard(0)).expect("status");
    assert_eq!(status.member, new);
    assert_eq!(status.role, Role::Learner);
    assert_eq!(status.term, 0, "the new copy voted");

    reopened.log.close().await.ok();
    cluster.stop().await;
    for (_, log) in logs {
        log.close().await.ok();
    }
}

/// A single-copy group whose log is poisoned by a failed fsync comes back
/// as a new copy with no group and an empty log. It leads nothing and
/// refuses writes, so it never serves an empty log as the shard's data. The
/// shard stays held until an operator re-forms it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_poisoned_single_copy_group_comes_back_empty_and_serves_nothing() {
    if ran_in_poisoning_process(
        "raft::tests::identity::a_poisoned_single_copy_group_comes_back_empty_and_serves_nothing",
    )
    .await
    {
        return;
    }
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let runtime = cluster.runtime("a");
    let opened = runtime
        .open_copy(
            group(0),
            &roots.shard_dir("a"),
            log_config(),
            &roots.roots["a"],
        )
        .await
        .expect("open copy");
    let old = opened.member.clone();
    let log = opened.log;
    runtime
        .initialize(&shard(0), BTreeSet::from([old.clone()]))
        .await
        .expect("initialize");
    let write = |payload: &'static [u8]| {
        let member = runtime.group(&shard(0)).expect("group");
        async move {
            let command = Command {
                offset_rule: false,
                packed: 0,
                timestamp_micros: 1_700_000_000,
                payload: Bytes::from_static(payload),
                producer: None,
                expected: None,
                trim: None,
                commit: false,
                group: false,
                publisher: None,
                headers: None,
                written: None,
                cond: None,
            };
            member.raft().client_write(command).await
        }
    };
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while write(b"before").await.is_err() {
        assert!(tokio::time::Instant::now() < deadline, "no leader");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    log.fail_next_flush();
    let _ = write(b"poisoning").await;
    assert!(log.is_poisoned(), "the flush did not fail");
    assert!(runtime.close(&shard(0)).await);
    // A poisoned log has nothing left to flush, so its close may fail.
    let _ = log.close().await;

    let reopened = runtime
        .open_copy(
            group(0),
            &roots.shard_dir("a"),
            log_config(),
            &roots.roots["a"],
        )
        .await
        .expect("reopen");
    assert_eq!(
        reopened.rotation.as_ref().map(|rotation| rotation.reason),
        Some(RotateReason::Poisoned)
    );
    assert_ne!(reopened.member.copy, old.copy);
    assert_eq!(reopened.log.tail_offset().await.expect("tail"), 0);

    tokio::time::sleep(3 * timers().election_max).await;
    let status = runtime.status(&shard(0)).expect("status");
    assert_ne!(status.role, Role::Leader, "an empty copy led the shard");
    assert_eq!(status.leader, None);
    assert!(write(b"after").await.is_err(), "an empty copy took a write");
    assert_eq!(reopened.log.tail_offset().await.expect("tail"), 0);

    cluster.stop().await;
    reopened.log.close().await.ok();
}

/// The marks' name is on disk: it stays the same across builds, and a `/`
/// in a user's name cannot make two shards share one.
#[test]
fn the_mark_name_is_stable_and_unambiguous() {
    use super::super::runtime::mark_name;
    let key = |tenant: &str, namespace: &str, stream: &str, kind| ShardKey {
        tenant_id: tenant.to_string(),
        namespace: namespace.to_string(),
        stream: stream.to_string(),
        shard: 3,
        kind,
    };
    assert_eq!(
        mark_name(&key("t", "ns", "orders", ShardKind::Stream)),
        "1:t/2:ns/6:orders/3/stream"
    );
    assert_eq!(
        mark_name(&key("t", "ns", "orders", ShardKind::Cache)),
        "1:t/2:ns/6:orders/3/cache"
    );
    assert_ne!(
        mark_name(&key("a/b", "c", "d", ShardKind::Stream)),
        mark_name(&key("a", "b/c", "d", ShardKind::Stream))
    );
}

/// A rotated copy's kept directory is held while the new copy has committed
/// less than it holds, and deleted once the group commits past it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_copy_is_reclaimed_once_the_new_copy_commits_past_it() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let dir = roots.shard_dir("a");
    let open = |runtime: GroupRuntime| {
        let (dir, roots) = (dir.clone(), &roots);
        async move {
            runtime
                .open_copy(group(0), &dir, log_config(), &roots.roots["a"])
                .await
        }
    };

    let first = open(cluster.runtime("a")).await.expect("open copy");
    let set = BTreeSet::from([first.member.clone()]);
    cluster
        .runtime("a")
        .initialize(&shard(0), set)
        .await
        .expect("initialize");
    let mut last = 0;
    for _ in 0..5 {
        last = cluster.write(0, b"before").await;
    }
    assert!(cluster.runtime("a").close(&shard(0)).await);
    first.log.close().await.expect("close");

    // Without its copy file the directory rotates, keeping these records.
    std::fs::remove_file(dir.join("raft-copy")).expect("copy file");
    let second = open(cluster.runtime("a")).await.expect("reopen");
    assert_eq!(
        second.rotation.as_ref().map(|rotation| rotation.reason),
        Some(RotateReason::NoCopyFile)
    );
    assert_eq!(second.kept.reclaimed, Vec::<std::path::PathBuf>::new());
    assert_eq!(second.kept.held.len(), 1, "{:?}", second.kept);
    assert!(
        second
            .kept
            .wait_for()
            .is_some_and(|held| held >= Index::new(5))
    );
    assert_eq!(kept_copies(&dir).expect("kept").len(), 1);

    let set = BTreeSet::from([second.member.clone()]);
    cluster
        .runtime("a")
        .initialize(&shard(0), set)
        .await
        .expect("initialize");
    while last < (second.kept.wait_for().expect("held")).get() + 1 {
        last = cluster.write(0, b"after").await;
    }
    eventually(|| kept_copies(&dir).expect("kept").is_empty().then_some(())).await;

    second.log.close().await.ok();
    cluster.stop().await;
}

/// The commit that covers a kept copy is the shard's last: no later write
/// wakes the reclaim task, so the save of that commit has to be polled for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_kept_copy_is_reclaimed_when_the_last_commit_is_exactly_the_covering_one() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let dir = roots.shard_dir("a");
    let open = |runtime: GroupRuntime| {
        let (dir, roots) = (dir.clone(), &roots);
        async move {
            runtime
                .open_copy(group(0), &dir, log_config(), &roots.roots["a"])
                .await
        }
    };

    let first = open(cluster.runtime("a")).await.expect("open copy");
    let set = BTreeSet::from([first.member.clone()]);
    cluster
        .runtime("a")
        .initialize(&shard(0), set)
        .await
        .expect("initialize");
    for _ in 0..5 {
        cluster.write(0, b"before").await;
    }
    assert!(cluster.runtime("a").close(&shard(0)).await);
    first.log.close().await.expect("close");

    // Without its copy file the directory rotates, keeping these records.
    std::fs::remove_file(dir.join("raft-copy")).expect("copy file");
    let second = open(cluster.runtime("a")).await.expect("reopen");
    assert_eq!(
        second.rotation.as_ref().map(|rotation| rotation.reason),
        Some(RotateReason::NoCopyFile)
    );
    assert_eq!(second.kept.reclaimed, Vec::<std::path::PathBuf>::new());
    assert_eq!(second.kept.held.len(), 1, "{:?}", second.kept);
    assert!(
        second
            .kept
            .wait_for()
            .is_some_and(|held| held >= Index::new(5))
    );
    assert_eq!(kept_copies(&dir).expect("kept").len(), 1);

    let set = BTreeSet::from([second.member.clone()]);
    cluster
        .runtime("a")
        .initialize(&shard(0), set)
        .await
        .expect("initialize");
    // Stop at the wait index: nothing later wakes the watchers, so only the
    // save poll can notice the commit landing on disk.
    let wait = second.kept.wait_for().expect("held").get();
    let mut last = 0;
    while last < wait {
        last = cluster.write(0, b"after").await;
    }
    assert_eq!(last, wait, "the last write must be the covering one");
    tokio::time::timeout(
        Duration::from_secs(10),
        eventually(|| kept_copies(&dir).expect("kept").is_empty().then_some(())),
    )
    .await
    .expect("the kept copy was not reclaimed after the last commit");

    second.log.close().await.ok();
    cluster.stop().await;
}

/// A re-form's apply stops a copy and fails before the rest (#2403). The
/// other two elect without it. The stopped copy never runs as its old
/// member, also after a reopen, and refuses every message. Once it hears
/// the new leader it rotates, and the target readmits its new id as a
/// learner that catches up and is promoted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_stopped_by_an_unfinished_reform_rejoins_under_a_new_id() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let (key, within) = (shard(0), Duration::from_secs(5));
    let mut members = BTreeSet::new();
    let mut logs = HashMap::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.insert(broker, opened.log);
    }
    for runtime in cluster.runtimes() {
        runtime
            .initialize(&key, members.clone())
            .await
            .expect("initialize");
    }
    cluster.write(0, b"before").await;

    let a = cluster.runtime("a");
    let before = a.status(&key).expect("status");
    let old = before.member.clone();
    // Cut until the stale leader below has been tried.
    cluster.net.cut.lock().insert("a".into());
    assert!(a.close(&key).await);
    logs.remove("a").expect("log").close().await.expect("close");
    felix_storage::raft_copy::stop(&roots.shard_dir("a"), before.last_index).expect("stop");
    let a_dir = roots.shard_dir("a");
    let reopen = || a.open_copy(group(0), &a_dir, log_config(), &roots.roots["a"]);
    assert!(matches!(reopen().await, Err(OpenError::Stopped(_))));
    assert!(a.status(&key).is_none(), "a stopped copy serves");

    // A vote for a candidate far ahead is refused, not granted.
    let ask_vote = || RaftRequest {
        group: group(0),
        reform_epoch: 0,
        to: old.clone(),
        beat: crate::raft::network::Beat::default(),
        report: crate::raft::network::Ask::Nothing,
        deadline: Duration::from_secs(1),
        body: {
            let candidate = LeaderIdOf::<ShardTypes>::new(99, MemberId::new("b", 1));
            let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(candidate, false);
            Request::Vote(VoteRequest::new(vote, None))
        },
    };
    assert!(matches!(
        a.handle_unchecked(ask_vote()).await,
        Err(Refused::Stopped(..))
    ));

    // A leader far ahead that commits no further than the copy's last
    // entry may have counted the copy, so it may still need it.
    let at_own = |commit: Option<u64>| RaftRequest {
        body: {
            let leader = LeaderIdOf::<ShardTypes>::new(99, MemberId::new("b", 1));
            let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leader, true);
            Request::Append(openraft::raft::AppendEntriesRequest {
                vote,
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: commit.map(|index| {
                    openraft::type_config::alias::LogIdOf::<ShardTypes>::new(99.into(), index)
                }),
            })
        },
        ..ask_vote()
    };
    for commit in [None, before.last_index] {
        assert!(matches!(
            a.handle_unchecked(at_own(commit)).await,
            Err(Refused::Stopped(..))
        ));
        assert!(matches!(reopen().await, Err(OpenError::Stopped(_))));
    }
    // A broker not placed in the group's epoch proves nothing, however
    // far its commit is.
    let placed: BTreeSet<String> = BROKERS.map(str::to_owned).into();
    a.admit(&group(0), placed.clone(), placed);
    a.admit_until(Some(
        tokio::time::Instant::now() + Duration::from_secs(3600),
    ));
    let outsider = RaftRequest {
        body: {
            let leader = LeaderIdOf::<ShardTypes>::new(99, MemberId::new("x", 1));
            let vote = <VoteOf<ShardTypes> as RaftVote>::from_leader_id(leader, true);
            Request::Append(openraft::raft::AppendEntriesRequest {
                vote,
                prev_log_id: None,
                entries: Vec::new(),
                leader_commit: Some(openraft::type_config::alias::LogIdOf::<ShardTypes>::new(
                    99.into(),
                    u64::MAX,
                )),
            })
        },
        ..ask_vote()
    };
    assert!(matches!(
        a.handle_from("x", outsider).await,
        Err(Refused::Stopped(..))
    ));
    assert!(matches!(reopen().await, Err(OpenError::Stopped(_))));
    cluster.net.cut.lock().clear();

    // b and c elect and go on; the next open of a after the leader's
    // append reaches it is the rejoin.
    cluster.write(0, b"after").await;
    let deadline = tokio::time::Instant::now() + PATIENCE;
    let rejoined = loop {
        match reopen().await {
            Ok(opened) => break opened,
            Err(OpenError::Stopped(_)) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(err) => panic!("reopen: {err}"),
        }
    };
    let rotation = rejoined.rotation.clone().expect("rotated");
    assert_eq!(rotation.reason, RotateReason::Stopped);
    assert_eq!(rotation.replaced, Some(old.copy));
    let new = rejoined.member.clone();
    assert_ne!(new.copy, old.copy);
    assert_eq!(kept_copies(&roots.shard_dir("a")).expect("kept").len(), 1);
    let status = a.status(&key).expect("status");
    assert_eq!(
        (status.member.clone(), status.role),
        (new.clone(), Role::Learner)
    );
    assert_eq!(status.term, 0, "the new copy voted");

    // Readmission: the target names a's new copy, so the leader swaps the
    // old member for a learner with the new id and promotes it once caught
    // up.
    // a's new copy hears no leader until the target names it.
    let leader = ["b", "c"]
        .into_iter()
        .find(|broker| {
            cluster
                .runtime(broker)
                .status(&key)
                .is_some_and(|status| status.role == Role::Leader)
        })
        .expect("b or c leads");
    let voters = cluster
        .runtime(leader)
        .target_members(&key, BROKERS, within)
        .await
        .expect("members");
    assert!(
        voters.contains(&new) && !voters.contains(&old),
        "{voters:?}"
    );
    let target = Target {
        voters: voters.clone(),
        version: TargetVersion {
            incarnation: 0,
            counter: 1,
        },
    };
    let _telling = Telling::start(cluster.runtimes(), key.clone(), target);
    eventually(|| {
        BROKERS
            .iter()
            .all(|broker| cluster.runtime(broker).group(&key).expect("group").voters() == voters)
            .then_some(())
    })
    .await;
    let last = cluster.write(0, b"rejoined").await;
    eventually(|| (a.status(&key).expect("status").last_index >= Some(last)).then_some(())).await;

    rejoined.log.close().await.ok();
    cluster.stop().await;
    for (_, log) in logs {
        log.close().await.ok();
    }
}

/// A follower whose mark writes fail stops on the storage error, and the
/// other two go on. Once its disk takes writes again, the root heals and the
/// member opens again from its directory, as after a crash: the same copy,
/// since its log was never cut, and it catches up with what it missed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_stopped_on_a_storage_error_reopens_once_the_disk_heals() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = HashMap::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.insert(broker, opened.log);
    }
    cluster
        .runtime("a")
        .initialize(&shard(0), members)
        .await
        .expect("initialize");
    let before = cluster.write(0, b"before").await;
    cluster.committed_everywhere(0, before).await;

    let leader = cluster.elected(0).await;
    let failing = *BROKERS
        .iter()
        .find(|broker| **broker != &*leader.broker)
        .expect("a follower");
    let runtime = cluster.runtime(failing);
    let old = runtime.status(&shard(0)).expect("status").member;
    let marks = roots.roots[failing].mark_log();
    marks.fail_writes(true);
    let deadline = tokio::time::Instant::now() + PATIENCE;
    while runtime.storage_failure(&shard(0)).is_none() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the follower never stopped"
        );
        cluster.write(0, b"while failing").await;
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let missed = cluster.write(0, b"missed").await;
    roots.roots[failing]
        .heal()
        .await
        .expect_err("healed while the disk refuses writes");

    marks.fail_writes(false);
    roots.roots[failing].heal().await.expect("heal");
    assert!(runtime.close(&shard(0)).await);
    logs.remove(failing).expect("log").close().await.ok();
    let reopened = runtime
        .open_copy(
            group(0),
            &roots.shard_dir(failing),
            log_config(),
            &roots.roots[failing],
        )
        .await
        .expect("reopen");
    assert_eq!(reopened.member, old);
    assert!(reopened.rotation.is_none());
    logs.insert(failing, reopened.log);
    let after = cluster.write(0, b"after").await;
    assert!(after > missed);
    cluster.committed_everywhere(0, after).await;
    assert_eq!(runtime.storage_failure(&shard(0)), None);
    cluster.stop().await;
    for log in logs.into_values() {
        log.close().await.expect("close");
    }
}

/// A follower closed while its leader replicates to it and opened again at
/// once, round after round, finds its directory free every time: the close
/// waits for its group to stop and the log's close lets go of the lock,
/// whatever clone of the log a task still holds. It catches up each time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_reopens_at_once_after_a_close_under_load() {
    let mut cluster = Cluster::new(true);
    let roots = Roots::new();
    let mut members = BTreeSet::new();
    let mut logs = HashMap::new();
    for broker in BROKERS {
        let opened = cluster
            .runtime(broker)
            .open_copy(
                group(0),
                &roots.shard_dir(broker),
                log_config(),
                &roots.roots[broker],
            )
            .await
            .expect("open copy");
        members.insert(opened.member);
        logs.insert(broker, opened.log);
    }
    cluster
        .runtime("a")
        .initialize(&shard(0), members)
        .await
        .expect("initialize");
    let leader = cluster.elected(0).await;
    let follower = *BROKERS
        .iter()
        .find(|broker| **broker != &*leader.broker)
        .expect("a follower");
    let runtime = cluster.runtime(follower);
    for round in 0..10 {
        let written = cluster.write(0, b"before").await;
        cluster.committed_everywhere(0, written).await;
        let load = {
            let group = cluster
                .runtime(&leader.broker)
                .group(&shard(0))
                .expect("group");
            tokio::spawn(async move {
                for _ in 0..50 {
                    let command = Command {
                        offset_rule: false,
                        packed: 0,
                        timestamp_micros: 1_700_000_000,
                        payload: Bytes::from_static(b"load"),
                        producer: None,
                        expected: None,
                        trim: None,
                        commit: false,
                        group: false,
                        publisher: None,
                        headers: None,
                        written: None,
                        cond: None,
                    };
                    let _ = group.raft().client_write(command).await;
                }
            })
        };
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert!(runtime.close(&shard(0)).await);
        logs.remove(follower)
            .expect("log")
            .close()
            .await
            .expect("close");
        let reopened = runtime
            .open_copy(
                group(0),
                &roots.shard_dir(follower),
                log_config(),
                &roots.roots[follower],
            )
            .await;
        let reopened = match reopened {
            Ok(reopened) => reopened,
            Err(err) => panic!("round {round}: the reopen failed: {err}"),
        };
        logs.insert(follower, reopened.log);
        load.await.expect("load");
        let written = cluster.write(0, b"after").await;
        cluster.committed_everywhere(0, written).await;
    }
    cluster.stop().await;
    for (_, log) in logs {
        log.close().await.ok();
    }
}
