//! A shard whose leader dies while the control plane is down elects a new
//! leader among its followers, and the control plane adopts it when it
//! returns. See "Electing without the control plane" in
//! `docs/replication-design.md`.
//!
//! Every test checks from the brokers' logs that no two brokers open the
//! shard for writes at one term.
//!
//! Run with `cargo test -p felix-cluster --test failures replica_election::`.
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, Endpoint, Fault, StreamSpec};
use serial_test::serial;

const STREAM: &str = "orders";

/// From the leader's death to a new leader serving: the suspect window, a
/// pre-vote, a place delay or two, the ballot and one fence, with room for a
/// split round's backoff.
const ELECTED_WITHIN: Duration = Duration::from_secs(20);

fn store(cluster: &Cluster) -> &felix_controlplane_service::store::MetadataStore {
    &cluster
        .control_plane
        .as_ref()
        .expect("control plane running")
        .store
}

async fn stored_assignment(
    cluster: &Cluster,
) -> felix_controlplane_service::model::ShardAssignment {
    store(cluster)
        .list_shard_assignments()
        .await
        .expect("assignments")
        .into_iter()
        .find(|assignment| assignment.key.stream == STREAM)
        .expect("the stream's assignment")
}

/// Publish `count` numbered records through `via`, each acknowledged.
async fn publish_acked(cluster: &Cluster, via: &str, tag: &str, count: usize) -> Vec<String> {
    let mut acked = Vec::new();
    for i in 0..count {
        let payload = format!("{tag}-{i}");
        cluster
            .publish_via(via, STREAM, payload.clone().into_bytes())
            .await
            .unwrap_or_else(|err| panic!("publish {payload} via {via}: {err:#}"));
        acked.push(payload);
    }
    acked
}

/// The broker log goes to a file with the formatter's colours on.
fn strip_ansi(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        if c == '\u{1b}' {
            for c in chars.by_ref() {
                if c.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

/// What one replay of the stream from the start came to.
enum ReadBack {
    /// The broker answered and the replay ran to the end of what it holds.
    Held(BTreeSet<String>),
    /// The broker refused, is still opening, or went quiet or dropped the
    /// replay before the end. Nothing can be said about what it holds.
    Refused(String),
}

/// What `read` says about `wanted`. A refusal is never a missing record.
enum Verdict {
    Complete,
    Unreadable(String),
    Missing(Vec<String>),
}

fn judge(wanted: &[String], read: ReadBack) -> Verdict {
    match read {
        ReadBack::Refused(why) => Verdict::Unreadable(why),
        ReadBack::Held(held) => {
            let missing: Vec<String> = wanted
                .iter()
                .filter(|record| !held.contains(*record))
                .cloned()
                .collect();
            if missing.is_empty() {
                Verdict::Complete
            } else {
                Verdict::Missing(missing)
            }
        }
    }
}

/// Replay the stream from the start on `node` until it has nothing more to
/// send. Only an idle replay counts as a read: a refusal, an error or an
/// early end leaves the broker's contents unknown.
async fn read_back(cluster: &Cluster, node: &str) -> ReadBack {
    let (_client, mut replay) = match cluster.replay_on(node, STREAM).await {
        Ok(opened) => opened,
        Err(err) => return ReadBack::Refused(format!("{err:#}")),
    };
    let mut held = BTreeSet::new();
    loop {
        match tokio::time::timeout(Duration::from_secs(2), replay.next_event()).await {
            Ok(Ok(Some(event))) => {
                held.insert(String::from_utf8_lossy(&event.payload).into_owned());
            }
            Ok(Ok(None)) => return ReadBack::Refused("the broker ended the replay".to_string()),
            Ok(Err(err)) => return ReadBack::Refused(format!("delivery error: {err:#}")),
            Err(_) => return ReadBack::Held(held),
        }
    }
}

/// Every record of `wanted` that `node` does not hold, replaying the stream
/// from the start. Waits a while for a follower still catching up, and for a
/// broker that cannot be read yet. A broker that stays unreadable fails as
/// not serving, not as having lost records.
async fn missing_on(cluster: &Cluster, node: &str, wanted: &[String]) -> Vec<String> {
    let within = felix_cluster::wait::budget(Duration::from_secs(20));
    let deadline = tokio::time::Instant::now() + within;
    loop {
        match judge(wanted, read_back(cluster, node).await) {
            Verdict::Complete => return Vec::new(),
            Verdict::Unreadable(why) => {
                if tokio::time::Instant::now() >= deadline {
                    panic!(
                        "no broker serving {STREAM} within {}s; last refusal from {node}: {why}",
                        within.as_secs()
                    );
                }
            }
            Verdict::Missing(missing) => {
                if tokio::time::Instant::now() >= deadline {
                    return missing;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

/// Three brokers and an RF 3 `Quorum` stream. The control plane is not on the
/// path of an election.
async fn raft_start() -> Cluster {
    raft_start_with(3, 3, false, Vec::new()).await
}

/// [`raft_start`] with `nodes` brokers, the stream at `rf`, and more broker
/// environment.
async fn raft_start_with(
    nodes: usize,
    rf: u32,
    proxy_links: bool,
    env: Vec<(String, String)>,
) -> Cluster {
    Cluster::start(ClusterConfig {
        nodes,
        streams: vec![StreamSpec::quorum(STREAM, 1, rf)],
        broker_env: [(
            "FELIX_PUBLISH_QUORUM_TIMEOUT_MS".to_string(),
            "2000".to_string(),
        )]
        .into_iter()
        .chain(env)
        .collect(),
        proxy_links,
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster")
}

/// Broker environment for a start from the control-plane view: the switch
/// and a short startup wait.
fn start_from_view_env() -> Vec<(String, String)> {
    vec![
        (
            "FELIX_START_WITHOUT_CONTROLPLANE".to_string(),
            "true".to_string(),
        ),
        (
            "FELIX_CONTROLPLANE_STARTUP_WAIT_MS".to_string(),
            "1000".to_string(),
        ),
    ]
}

/// On Raft: the broker serving the shard within the election bound.
async fn raft_serving(cluster: &Cluster) -> String {
    cluster
        .serving_leader(STREAM, ELECTED_WITHIN)
        .await
        .expect("a serving leader")
}

/// How the control plane is unavailable.
#[derive(Clone, Copy)]
enum Outage {
    Crashed,
    Paused,
}

/// On Raft, with the control plane down or paused, killing the leader
/// elects a follower that holds every acknowledged record and takes new
/// writes. The control plane's return changes nothing, and does not mark a
/// live broker down for a pause.
async fn raft_elected_without_the_control_plane(outage: Outage) {
    let mut cluster = raft_start().await;
    let first = raft_serving(&cluster).await;
    let mut acked = publish_acked(&cluster, &first, "before", 20).await;
    let old = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds the records");
    let others: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != old)
        .collect();
    let registered = incarnations(&cluster, &others).await;

    match outage {
        Outage::Crashed => cluster
            .crash_control_plane()
            .await
            .expect("crash the control plane"),
        Outage::Paused => cluster
            .pause_control_plane()
            .expect("pause the control plane"),
    }
    cluster.kill_node(&old).expect("kill the leader");
    let elected = raft_serving(&cluster).await;
    assert!(others.contains(&elected), "{elected} is not a follower");
    acked.extend(publish_acked(&cluster, &elected, "elected", 20).await);
    let missing = missing_on(&cluster, &elected, &acked).await;
    assert!(
        missing.is_empty(),
        "{elected} lost acknowledged records: {missing:?}"
    );

    match outage {
        Outage::Crashed => cluster
            .recover_control_plane()
            .await
            .expect("recover the control plane"),
        Outage::Paused => cluster.resume_control_plane(),
    }
    acked.extend(publish_acked(&cluster, &elected, "after", 5).await);
    assert_eq!(
        cluster
            .wait_for_every_member_level(STREAM, Duration::from_secs(30))
            .await
            .expect("the survivors are level"),
        elected,
        "the control plane's return moved the leader"
    );
    if matches!(outage, Outage::Paused) {
        assert_eq!(
            incarnations(&cluster, &others).await,
            registered,
            "the control plane marked a live broker down for its own pause"
        );
    }
    let missing = missing_on(&cluster, &elected, &acked).await;
    assert!(missing.is_empty(), "{elected} lost {missing:?}");
    cluster.shutdown().await;
}

/// On Raft: a writer publishing throughout, the control plane crashed and
/// the leader killed. A follower leads and takes the writer's records; the
/// old leader restarts and catches up, and every acknowledged record reads
/// back from whoever leads.
async fn raft_leader_kill_under_load() {
    let mut cluster = raft_start().await;
    let old = raft_serving(&cluster).await;
    let writer = Writer::start(&cluster);
    felix_cluster::wait::until(Duration::from_secs(10), "the writer to get going", || {
        let acked = writer.acked();
        async move { acked >= 20 }
    })
    .await
    .expect("the writer's records are acknowledged");

    cluster
        .crash_control_plane()
        .await
        .expect("crash the control plane");
    writer.skip(&cluster, &old);
    cluster.kill_node(&old).expect("kill the leader");
    let elected = raft_serving(&cluster).await;
    let at_election = writer.acked();
    felix_cluster::wait::until(
        Duration::from_secs(10),
        "the elected leader to take the writer's records",
        || {
            let acked = writer.acked();
            async move { acked >= at_election + 20 }
        },
    )
    .await
    .unwrap_or_else(|err| {
        panic!(
            "the writer's records are acknowledged after the election: {err:#}; \
             {elected} was elected; per broker (acked, failed, last failure): {:?}",
            writer.tally()
        )
    });

    cluster
        .recover_control_plane()
        .await
        .expect("recover the control plane");
    // A broker starts only once the control plane answers.
    cluster
        .restart_node(&old)
        .await
        .expect("restart the old leader");
    writer.resume();
    tokio::time::sleep(Duration::from_secs(3)).await;
    let acked = writer.stop().await;

    let leader = raft_serving(&cluster).await;
    let missing = missing_on(&cluster, &leader, &acked).await;
    assert!(
        missing.is_empty(),
        "{leader} lacks {} of {} acknowledged records, first {:?}",
        missing.len(),
        acked.len(),
        missing.first()
    );
    cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every broker is caught up with the leader");
    cluster.shutdown().await;
}

/// On Raft a broker starts only once the control plane answers, so a
/// follower restarted during the outage is not a member yet. With the
/// leader also dead one member of three is up: nothing is elected or
/// acknowledged until the control plane returns, and then nothing
/// acknowledged is lost.
///
/// With `from_view`, the restarted follower has
/// `FELIX_START_WITHOUT_CONTROLPLANE` on and starts from its control-plane
/// view, and still opens no Raft member before the control plane answers:
/// the unified fence is always on and its restore check has not run.
async fn raft_restarted_member_waits_for_the_control_plane(from_view: bool) {
    let env = if from_view {
        start_from_view_env()
    } else {
        Vec::new()
    };
    let mut cluster = raft_start_with(3, 3, false, env).await;
    let first = raft_serving(&cluster).await;
    let mut acked = publish_acked(&cluster, &first, "before", 20).await;
    let old = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds the records");
    let mut others = cluster.node_ids().into_iter().filter(|id| *id != old);
    let restarted = others.next().expect("a follower");
    let alone = others.next().expect("a second follower");
    if from_view {
        let generation = stored_assignment(&cluster).await.generation;
        view_written(&cluster, &restarted, generation).await;
    }

    cluster
        .crash_control_plane()
        .await
        .expect("crash the control plane");
    cluster.kill_node(&restarted).expect("kill a follower");
    cluster
        .start_node_unready_in_place(&restarted)
        .expect("start the follower again without waiting for it");
    if from_view {
        felix_cluster::wait::until(
            Duration::from_secs(30),
            "the restarted follower to start from its view",
            || async { node_logged(&cluster, &restarted, FROM_VIEW) },
        )
        .await
        .expect("the restarted follower starts from its control-plane view");
    }
    cluster.kill_node(&old).expect("kill the leader");

    let deadline = tokio::time::Instant::now() + ELECTED_WITHIN;
    while tokio::time::Instant::now() < deadline {
        cluster
            .publish_via(&alone, STREAM, b"too-early".to_vec())
            .await
            .expect_err("one member of three acknowledged a write");
        for node in [&alone, &restarted] {
            assert!(
                cluster
                    .metric(node, "felix_broker_raft_shards_led")
                    .await
                    .ok()
                    .flatten()
                    .is_none_or(|led| led < 1.0),
                "{node} led its group while the control plane was down"
            );
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    cluster
        .recover_control_plane()
        .await
        .expect("recover the control plane");
    cluster
        .await_node_ready(&restarted)
        .await
        .expect("the restarted follower comes up once the control plane answers");
    let leader = raft_serving(&cluster).await;
    acked.extend(publish_acked(&cluster, &leader, "after", 5).await);
    let missing = missing_on(&cluster, &leader, &acked).await;
    assert!(
        missing.is_empty(),
        "{leader} lost acknowledged records: {missing:?}"
    );
    // The restarted broker rejoined its shard's group and caught up.
    cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member, the restarted one included, holds the records");
    cluster.shutdown().await;
}

/// **A follower is elected while the control plane is down.** Three brokers,
/// RF 3. With the control plane stopped, the leader is killed: a follower
/// opens within the bound, every acknowledged record reads back from it, it
/// acknowledges new writes, and the control plane adopts it on its return.
#[serial]
#[tokio::test]
async fn a_follower_is_elected_while_the_control_plane_is_down() {
    raft_elected_without_the_control_plane(Outage::Crashed).await;
}

/// The incarnation each of `nodes` is registered under. A broker the control
/// plane marked down registers again under a new one.
async fn incarnations(cluster: &Cluster, nodes: &[String]) -> BTreeMap<String, u64> {
    let mut registered = BTreeMap::new();
    for id in nodes {
        let node = store(cluster).get_node(id).await.expect("registered node");
        registered.insert(id.clone(), node.status.incarnation);
    }
    registered
}

/// **A follower is elected while the control plane is paused.** A paused
/// control plane takes every request and answers none, so each one waits out
/// its timeout, where a crashed one fails at once. Three brokers, RF 3. With
/// the control plane paused the leader is killed: a follower opens at the
/// first generation it stands for (or the next, after a split round), serves
/// within the bound, and the control plane adopts it when it resumes without
/// marking a live broker down for the pause.
#[serial]
#[tokio::test]
async fn a_follower_is_elected_while_the_control_plane_is_paused() {
    raft_elected_without_the_control_plane(Outage::Paused).await;
}

/// On Raft: five brokers, RF 5. The leader dies and the two lowest-id
/// followers stand, unable to reach each other, so neither hears the
/// other's term; the other two cannot ask for votes, and the candidates'
/// requests reach them late over connections both opened beforehand. Both are seen as candidates at the same term,
/// and no term has two leaders. Nothing acknowledged is lost.
async fn raft_two_candidates_at_one_term() {
    // Election timeouts of 1 to 1.05 s instead of 1 to 2 s, so the two
    // followers, which last heard the leader at the same beat, stand within
    // a tick of each other rather than up to a second apart, when the first
    // has already won. The lease is cut to fit under the shorter timeout.
    let mut cluster = raft_start_with(
        5,
        5,
        true,
        vec![
            (
                "FELIX_TEST_RAFT_ELECTION_MAX_MS".to_string(),
                "1050".to_string(),
            ),
            ("FELIX_SHARD_RAFT_LEASE_MS".to_string(), "800".to_string()),
        ],
    )
    .await;
    let old = raft_serving(&cluster).await;
    let mut acked = publish_acked(&cluster, &old, "before", 10).await;
    cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds the records");
    let mut followers: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != old)
        .collect();
    followers.sort();
    let (candidates, voters) = followers.split_at(2);

    // A follower dials the voters only when it campaigns, and a fresh dial
    // over the late links below outlasts a vote call, so a candidate that
    // never led would never reach them while one that did would, and win
    // alone. Both dial now: cut off from the leader's heartbeats they ask
    // for pre-votes, which the voters, still hearing the leader, refuse.
    let unheard = Fault::Refuse {
        node: old.clone(),
        peers: candidates.to_vec(),
    };
    cluster
        .inject(&unheard)
        .await
        .expect("keep the leader's beats from the candidates");
    tokio::time::sleep(Duration::from_secs(3)).await;
    cluster
        .heal(&unheard)
        .await
        .expect("heal the leader's beats");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the candidates to follow the leader again",
        || async {
            for candidate in candidates {
                let follows = cluster
                    .raft_member(candidate, STREAM)
                    .await
                    .is_some_and(|raft| {
                        raft.role == "follower" && raft.leader.as_ref() == Some(&old)
                    });
                if !follows {
                    return false;
                }
            }
            true
        },
    )
    .await
    .expect("the candidates follow the leader");

    for fault in Fault::partition(
        Endpoint::node(candidates[0].clone()),
        Endpoint::node(candidates[1].clone()),
    ) {
        cluster
            .inject(&fault)
            .await
            .expect("cut the candidates apart");
    }
    for voter in voters {
        cluster
            .inject(&Fault::Refuse {
                node: voter.clone(),
                peers: cluster.node_ids(),
            })
            .await
            .expect("keep a voter from standing");
    }
    // Slow enough that both candidacies overlap, under the vote timeout.
    for candidate in candidates {
        for voter in voters {
            cluster
                .inject(&Fault::Delay {
                    from: Endpoint::node(candidate.clone()),
                    to: Endpoint::node(voter.clone()),
                    by: Duration::from_millis(700),
                })
                .await
                .expect("delay a candidate's requests");
        }
    }
    let old_term = cluster
        .raft_member(&old, STREAM)
        .await
        .expect("the leader reports its member")
        .term;
    cluster.kill_node(&old).expect("kill the leader");

    // Term -> who was seen standing at it, and who was seen leading it.
    let mut stood: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
    let mut led: BTreeMap<u64, BTreeSet<String>> = BTreeMap::new();
    let deadline = tokio::time::Instant::now() + ELECTED_WITHIN * 2;
    let contested = |stood: &BTreeMap<u64, BTreeSet<String>>| {
        // Above the old term: a pre-vote does not take a new one.
        stood
            .range(old_term + 1..)
            .any(|(_, brokers)| brokers.len() > 1)
    };
    while tokio::time::Instant::now() < deadline && !(contested(&stood) && !led.is_empty()) {
        for node in &followers {
            if let Some(raft) = cluster.raft_member(node, STREAM).await {
                let seen = match raft.role.as_str() {
                    "candidate" => &mut stood,
                    "leader" => &mut led,
                    _ => continue,
                };
                seen.entry(raft.term).or_default().insert(node.clone());
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        contested(&stood),
        "the candidates were never seen standing at the same term, so nothing was tested: {stood:?}"
    );
    for (term, leaders) in &led {
        assert!(
            leaders.len() <= 1,
            "term {term} had two leaders: {leaders:?}"
        );
    }

    cluster.heal_all().await.expect("heal");
    let elected = raft_serving(&cluster).await;
    acked.extend(publish_acked(&cluster, &elected, "elected", 10).await);
    let missing = missing_on(&cluster, &elected, &acked).await;
    assert!(
        missing.is_empty(),
        "{elected} lost acknowledged records: {missing:?}"
    );
    cluster.shutdown().await;
}

/// **Two followers stand at once and exactly one opens.** Five brokers,
/// RF 5. The two lowest-id followers cannot reach each other, so neither
/// counts the other ahead of it, and the other two cannot ask for votes at
/// all. A test gate holds both candidates' pre-votes until each is waiting,
/// then lets them go together, and what the two send the others arrives
/// late, so each one's pre-vote lands before the other's fence: both put a
/// ballot for the same generation on disk and fence the same two voters.
/// Those voters' ballots let only one of them open there. Without the
/// ballot check both would.
#[serial]
#[tokio::test]
async fn two_followers_stand_at_once_and_one_opens() {
    raft_two_candidates_at_one_term().await;
}

/// Per broker: publishes acknowledged, failed, and the last failure.
type Tally = BTreeMap<SocketAddr, (usize, usize, Option<String>)>;

/// Publishes numbered records through the given brokers in turn until
/// stopped, keeping the ones acknowledged. Holds no borrow of the cluster, so
/// the test can kill and restart brokers under it.
struct Writer {
    acked: Arc<Mutex<Vec<String>>>,
    stop: Arc<AtomicBool>,
    /// Brokers left out of the rotation: a killed one would cost every
    /// round its full timeout.
    skipped: Arc<Mutex<BTreeSet<SocketAddr>>>,
    tally: Arc<Mutex<Tally>>,
    task: tokio::task::JoinHandle<()>,
}

impl Writer {
    fn start(cluster: &Cluster) -> Self {
        let addrs: Vec<SocketAddr> = cluster
            .node_ids()
            .iter()
            .map(|id| cluster.node(id).expect("node").client_addr)
            .collect();
        let tenant = cluster.tenant_id.clone();
        let namespace = cluster.namespace.clone();
        let token = cluster.client_token();
        let acked = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let skipped = Arc::new(Mutex::new(BTreeSet::new()));
        let tally = Arc::new(Mutex::new(BTreeMap::new()));
        let task = tokio::spawn({
            let acked = Arc::clone(&acked);
            let stop = Arc::clone(&stop);
            let skipped = Arc::clone(&skipped);
            let tally = Arc::clone(&tally);
            async move {
                let mut i = 0usize;
                let mut turn = 0usize;
                while !stop.load(Ordering::Relaxed) {
                    let addr = addrs[turn % addrs.len()];
                    turn += 1;
                    let skip = skipped.lock().expect("skip lock").contains(&addr);
                    if skip {
                        continue;
                    }
                    let payload = format!("w-{i}");
                    let sent = tokio::time::timeout(Duration::from_secs(3), async {
                        let client = felix_cluster::client::connect(addr, &tenant, &token).await?;
                        let publisher = client.publisher().await?;
                        publisher
                            .publish(
                                &tenant,
                                &namespace,
                                STREAM,
                                payload.clone().into_bytes(),
                                felix_wire::AckMode::PerMessage,
                            )
                            .await?;
                        anyhow::Ok(())
                    })
                    .await;
                    let failure = match sent {
                        Ok(Ok(())) => {
                            acked.lock().expect("acked lock").push(payload);
                            None
                        }
                        Ok(Err(err)) => Some(format!("{err:#}")),
                        Err(_) => Some("no answer within 3s".to_string()),
                    };
                    {
                        let mut tally = tally.lock().expect("tally lock");
                        let entry = tally.entry(addr).or_insert((0, 0, None));
                        match failure {
                            None => entry.0 += 1,
                            Some(why) => {
                                entry.1 += 1;
                                entry.2 = Some(why);
                            }
                        }
                    }
                    i += 1;
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        });
        Self {
            acked,
            stop,
            skipped,
            tally,
            task,
        }
    }

    /// Leave `node` out of the rotation until [`Self::resume`].
    fn skip(&self, cluster: &Cluster, node: &str) {
        let addr = cluster.node(node).expect("node").client_addr;
        self.skipped.lock().expect("skip lock").insert(addr);
    }

    /// Put every skipped broker back in the rotation.
    fn resume(&self) {
        self.skipped.lock().expect("skip lock").clear();
    }

    /// Per broker: acknowledged, failed, and the last failure.
    fn tally(&self) -> Tally {
        self.tally.lock().expect("tally lock").clone()
    }

    fn acked(&self) -> usize {
        self.acked.lock().expect("acked lock").len()
    }

    async fn stop(self) -> Vec<String> {
        self.stop.store(true, Ordering::Relaxed);
        self.task.await.expect("writer task");
        Arc::try_unwrap(self.acked)
            .expect("the writer is done")
            .into_inner()
            .expect("acked lock")
    }
}

/// **The control plane stays down across a leader kill under load.** Three
/// brokers, RF 3, a writer publishing throughout. The control plane crashes,
/// the leader is killed, and a follower is elected and takes the writer's
/// records, all before the control plane is back. It then adopts the elected
/// leader, and the old leader restarts and catches up. Every acknowledged
/// record reads back from the elected leader, every other broker is caught
/// up with it, and no generation has two leaders.
#[serial]
#[tokio::test]
async fn the_control_plane_stays_down_across_a_leader_kill_under_load() {
    raft_leader_kill_under_load().await;
}

/// **A broker restarted while the control plane is down does not vote**, with
/// `FELIX_START_WITHOUT_CONTROLPLANE` off, the default. Three brokers, RF 3.
/// A broker starts only once the control plane answers, so a follower
/// restarted during the outage neither votes nor stands, and with the leader
/// also dead only one copy is serving: no majority, no new generation until
/// the control plane returns. With the switch on it still waits: see
/// [`a_broker_restarted_while_the_control_plane_is_down_waits_for_it_under_the_unified_fence`].
#[serial]
#[tokio::test]
async fn a_broker_restarted_while_the_control_plane_is_down_does_not_vote() {
    raft_restarted_member_waits_for_the_control_plane(false).await;
}

/// What a broker logs when it starts from its control-plane view.
const FROM_VIEW: &str = "starting from the control-plane view";

/// Whether `node`'s current log has `message`.
fn node_logged(cluster: &Cluster, node: &str, message: &str) -> bool {
    let dir = &cluster.node(node).expect("node").data_dir;
    std::fs::read_to_string(dir.join("broker.log"))
        .unwrap_or_default()
        .lines()
        .map(strip_ansi)
        .any(|line| line.contains(message))
}

/// Wait until `node`'s control-plane view names the stream's set at
/// `generation`, so a restart has it to start from.
async fn view_written(cluster: &Cluster, node: &str, generation: u64) {
    let path = cluster
        .node(node)
        .expect("node")
        .storage_dir()
        .join("controlplane.view");
    let wanted = format!("\"generation\":{generation}");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the control-plane view to hold the set",
        || async {
            let body =
                String::from_utf8_lossy(&std::fs::read(&path).unwrap_or_default()).into_owned();
            body.contains(&wanted)
        },
    )
    .await
    .unwrap_or_else(|err| panic!("{node} wrote no usable view: {err:#}"));
}

/// **With the unified fence a broker restarted while the control plane is
/// down does not vote**, even with `FELIX_START_WITHOUT_CONTROLPLANE` on. It
/// attests nothing until the control plane answers and its restore check has
/// run, so the two live copies cannot promote while the control plane is down.
/// When it returns, the restarted broker registers, a leader is elected and
/// adopted, and no acknowledged record is lost.
#[serial]
#[tokio::test]
async fn a_broker_restarted_while_the_control_plane_is_down_waits_for_it_under_the_unified_fence() {
    raft_restarted_member_waits_for_the_control_plane(true).await;
}

/// **A broker restarted from its saved control-plane view stays out of
/// leadership until it registers, leaving the shard writable (#3436).**
#[serial]
#[tokio::test]
async fn a_view_started_broker_keeps_the_shard_writable_across_restart() {
    let mut cluster = raft_start_with(3, 3, false, start_from_view_env()).await;
    let first = raft_serving(&cluster).await;
    let mut acked = publish_acked(&cluster, &first, "before", 10).await;
    let restarted = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds the records");
    let survivor = cluster
        .node_ids()
        .into_iter()
        .find(|id| *id != restarted)
        .expect("a surviving broker");
    let generation = stored_assignment(&cluster).await.generation;
    view_written(&cluster, &restarted, generation).await;

    cluster.kill_node(&restarted).expect("kill the leader");
    let during_leader = raft_serving(&cluster).await;
    acked.extend(publish_acked(&cluster, &during_leader, "during", 5).await);

    cluster
        .crash_control_plane()
        .await
        .expect("crash control plane so restarted broker boots from view");
    cluster
        .start_node_unready_in_place(&restarted)
        .expect("restart leader from view");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the restarted broker to start from its view",
        || async { node_logged(&cluster, &restarted, FROM_VIEW) },
    )
    .await
    .expect("restarted broker did not start from its control-plane view");
    cluster
        .recover_control_plane()
        .await
        .expect("recover control plane");
    // While the restarted broker has not yet reported ready (registered +
    // seeded), it must not lead the group, and the survivors keep taking writes.
    let ready_url = format!(
        "http://{}/ready",
        cluster.node(&restarted).expect("node").metrics_addr
    );
    let http = reqwest::Client::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        let led = cluster
            .metric(&restarted, "felix_broker_raft_shards_led")
            .await
            .ok()
            .flatten();
        let ready = http
            .get(&ready_url)
            .send()
            .await
            .is_ok_and(|res| res.status().is_success());
        if ready {
            break;
        }
        if let Some(led) = led {
            assert!(
                led < 1.0,
                "{restarted} led its group before registering and becoming ready"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    cluster
        .await_node_ready(&restarted)
        .await
        .expect("restarted broker becomes ready");
    let after_leader = raft_serving(&cluster).await;
    acked.extend(publish_acked(&cluster, &after_leader, "after", 5).await);
    let missing = missing_on(&cluster, &survivor, &acked).await;
    assert!(
        missing.is_empty(),
        "{survivor} lost acknowledged records: {missing:?}"
    );
    cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds the records after restart");
    cluster.shutdown().await;
}

#[test]
fn a_refused_read_is_not_a_lost_record() {
    let wanted = vec!["a".to_string(), "b".to_string()];
    let refused = ReadBack::Refused("still opening the shard".to_string());
    assert!(matches!(judge(&wanted, refused), Verdict::Unreadable(_)));
}

#[test]
fn a_read_that_succeeds_without_a_record_is_a_loss() {
    let wanted = vec!["a".to_string(), "b".to_string()];
    let held = ReadBack::Held(BTreeSet::from(["a".to_string()]));
    match judge(&wanted, held) {
        Verdict::Missing(missing) => assert_eq!(missing, vec!["b".to_string()]),
        _ => panic!("an absent record on a successful read must be reported as missing"),
    }
    let all = ReadBack::Held(wanted.iter().cloned().collect());
    assert!(matches!(judge(&wanted, all), Verdict::Complete));
}
