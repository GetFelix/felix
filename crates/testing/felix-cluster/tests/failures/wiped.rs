//! A follower that lost its data directory, or whose machine crashed under the
//! default `Periodic` fsync and so may have lost its unsynced tail, is never
//! promoted on a report about the copy it had. One that stopped cleanly, or
//! whose process alone was killed, and restarted still is. A leader whose
//! machine crashed does not lead from its copy again; one whose process was
//! killed keeps its identity and loses nothing. A wiped follower still votes
//! in the next leader's fence.
//!
//! The leader here cannot reach the follower after it comes back (its peer
//! requests to it are refused), so its reports keep naming the follower
//! caught up under the identity it had before. That is the idle-shard case
//! where nothing tells the leader otherwise. Placement compares that
//! identity with the one the follower registered with.
//!
//! Run with `cargo test -p felix-cluster --test failures wiped::`.
use std::time::{Duration, Instant};

use felix_cluster::{Cluster, ClusterConfig, Fault, StreamSpec};
use serial_test::serial;

const STREAM: &str = "orders";
const RECORDS: usize = 20;

fn config() -> ClusterConfig {
    ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3)],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    }
}

/// How a follower goes down before it is started again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Stop {
    /// SIGTERM and the drain: a clean stop, which keeps the storage id.
    Clean,
    /// SIGKILL alone under `Periodic`: the page cache keeps the unsynced
    /// tail, so the storage id is kept.
    Kill,
    /// SIGKILL and a restart of the machine under `Periodic`: the unsynced
    /// tail may be gone.
    MachineCrash,
    /// SIGKILL and the data directory removed.
    Wipe,
}

impl Stop {
    /// Whether the follower comes back as the copy it was, so on Raft it is
    /// still a voter.
    fn keeps_its_copy(self) -> bool {
        matches!(self, Self::Clean | Self::Kill)
    }
}

/// Stop `node` the way an orchestrator does and wait until the control plane
/// has it gone. The drain records a clean stop, so it keeps its storage id.
async fn stop_cleanly(cluster: &mut Cluster, node: &str) {
    cluster.terminate_node(node).expect("terminate");
    let status = cluster
        .wait_for_exit(node, Duration::from_secs(60))
        .await
        .expect("exit");
    assert!(status.success(), "{node} did not stop cleanly: {status}");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the control plane to notice the stop",
        || async {
            cluster
                .placeable_nodes()
                .await
                .is_ok_and(|live| !live.iter().any(|live| live == node))
        },
    )
    .await
    .expect("the stopped node leaves placement");
}

/// The records this test wrote that `node` replays from the start, retried
/// while it opens.
async fn replay(cluster: &Cluster, node: &str) -> Vec<String> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let mut payloads = Vec::new();
        if let Ok((_client, mut subscription)) = cluster.replay_on(node, STREAM).await {
            while let Ok(Ok(Some(event))) =
                tokio::time::timeout(Duration::from_secs(2), subscription.next_event()).await
            {
                // The harness writes its own probe record at startup.
                let payload = String::from_utf8_lossy(&event.payload).into_owned();
                if payload.starts_with("record-") {
                    payloads.push(payload);
                }
                if payloads.len() == RECORDS {
                    return payloads;
                }
            }
        }
        assert!(
            Instant::now() < deadline,
            "{node} never served every acknowledged record: {payloads:?}"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// On Raft: [`RECORDS`] acknowledged records, then every member holding
/// them. Returns the leader, the follower that stays (`b`) and the one that
/// restarts (`c`). A Raft group has no leader report to wait on, so this
/// waits for every member to hold the leader's whole log.
async fn raft_written(cluster: &Cluster) -> (String, String, String) {
    let leader = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("a serving leader");
    for i in 0..RECORDS {
        cluster
            .publish_via(&leader, STREAM, format!("record-{i}").into_bytes())
            .await
            .expect("publish");
    }
    let leader = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds the acknowledged records");
    let mut followers = cluster.node_ids().into_iter().filter(|id| *id != leader);
    let b = followers.next().expect("a follower");
    let c = followers.next().expect("a second follower");
    (leader, b, c)
}

/// On Raft: stop `c` as `stop` says and start it again while the leader
/// cannot reach it, so what it holds is what it kept through the stop.
async fn raft_restart_unreached(cluster: &mut Cluster, leader: &str, c: &str, stop: Stop) {
    cluster
        .inject(&Fault::Refuse {
            node: leader.to_string(),
            peers: vec![c.to_string()],
        })
        .await
        .expect("inject");
    match stop {
        Stop::Clean => stop_cleanly(cluster, c).await,
        Stop::Kill => cluster.stop_node(c).await.expect("kill c"),
        Stop::MachineCrash => {
            cluster.stop_node(c).await.expect("kill c");
            cluster.reboot_node(c).expect("reboot c's machine");
        }
        Stop::Wipe => {
            cluster.stop_node(c).await.expect("kill c");
            let storage = cluster.node(c).expect("c").storage_dir();
            std::fs::remove_dir_all(&storage).expect("wipe c's storage");
        }
    }
    cluster.restart_node(c).await.expect("restart c");
}

/// On Raft, a follower that was stopped, crashed or wiped and cannot be
/// caught up from the leader holds a copy that may be short. With the leader
/// and `b` gone it is one voter of three, so nothing is elected and nothing
/// is acknowledged. A follower that kept its copy (a clean stop or a process
/// kill) is a voter again once `b` is back, and whoever leads has every
/// record. A crashed or wiped one comes back under a new copy id, which the
/// group refuses until it is re-admitted: `b` and that copy are two of three
/// brokers but one voter, so nothing leads until the old leader is back.
async fn raft_not_led_by_a_short_copy(stop: Stop) {
    let mut cluster = Cluster::start(config()).await.expect("start");
    let (leader, b, c) = raft_written(&cluster).await;
    raft_restart_unreached(&mut cluster, &leader, &c, stop).await;
    cluster.kill_node(&leader).expect("kill the leader");
    stop_cleanly(&mut cluster, &b).await;

    let deadline = Instant::now() + Duration::from_secs(4);
    while Instant::now() < deadline {
        cluster
            .publish_via(&c, STREAM, b"too-early".to_vec())
            .await
            .expect_err("one member of three acknowledged a write");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    cluster.restart_node(&b).await.expect("restart b");
    // Whoever leads must not be `c` under a copy the group does not count.
    let mut not = &leader;
    if !stop.keeps_its_copy() {
        raft_no_leader_of(&cluster, &leader, &b, &c, stop).await;
        cluster
            .restart_node(&leader)
            .await
            .expect("bring the old leader back");
        not = &c;
    }
    let serving = cluster
        .promoted_leader(STREAM, not, Duration::from_secs(60))
        .await
        .expect("a leader once two voters are up");
    assert_eq!(replay(&cluster, &serving).await, all_records(), "{stop:?}");
    cluster.shutdown().await;
}

/// On Raft, with `leader` down: `b` and the crashed or wiped `c` are both
/// running, a majority of the group's voters by name, yet neither leads and
/// neither takes a write for several election timeouts. If `c`'s new copy
/// counted as the voter it replaced, `b` would be elected here.
async fn raft_no_leader_of(cluster: &Cluster, leader: &str, b: &str, c: &str, stop: Stop) {
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "b and c to run members, with c one of b's voters",
        || async {
            let Some(at_b) = cluster.raft_member(b, STREAM).await else {
                return false;
            };
            cluster.raft_member(c, STREAM).await.is_some()
                && [leader, b, c]
                    .iter()
                    .all(|node| at_b.voters.iter().any(|voter| voter == node))
        },
    )
    .await
    .expect("the hazard is set up");
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        for node in [b, c] {
            let role = cluster
                .raft_member(node, STREAM)
                .await
                .map(|raft| raft.role);
            assert_ne!(
                role.as_deref(),
                Some("leader"),
                "{node} led with the {stop:?} copy counted"
            );
            let acked = cluster
                .publish_via(node, STREAM, b"too-early".to_vec())
                .await
                .is_ok();
            assert!(
                !acked,
                "{node} acknowledged a write with the {stop:?} copy counted"
            );
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// On Raft: the broker serving the shard once it takes a write.
async fn raft_serves_again(cluster: &Cluster) -> String {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(serving) = cluster.serving_leader(STREAM, Duration::from_secs(5)).await
            && cluster
                .publish_via(&serving, STREAM, b"after-the-restart".to_vec())
                .await
                .is_ok()
        {
            return serving;
        }
        assert!(Instant::now() < deadline, "the shard never served again");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

fn all_records() -> Vec<String> {
    (0..RECORDS).map(|i| format!("record-{i}")).collect()
}

/// **A wiped follower is not promoted (#1266).**
#[tokio::test]
#[serial]
async fn a_wiped_follower_is_not_promoted() {
    raft_not_led_by_a_short_copy(Stop::Wipe).await;
}

/// **A wiped follower takes the next leader's fence but does not count in
/// it (#1267, #1335).** Its ballots went with the directory, so it answers a
/// fence only as its routing view backs it, and its leader never reached it
/// after the wipe. It comes back under a new storage identity, holding none of
/// what it answered for, so the successor's majority cannot rest on it: with
/// the old leader dead the successor waits, and serves with every record once
/// the old leader is back. Fsync on every commit, so the old leader's SIGKILL
/// keeps its identity and its answer counts. The refusal itself is tested in
/// `felix-replication`'s replica tests.
#[tokio::test]
#[serial]
async fn a_wiped_follower_takes_the_fence_but_does_not_count() {
    let mut cluster = Cluster::start(ClusterConfig {
        broker_env: vec![(
            "FELIX_DURABLE_FSYNC_MODE".to_string(),
            "on_commit".to_string(),
        )],
        ..config()
    })
    .await
    .expect("start");
    // The wiped copy comes back under a new copy id, which the group
    // refuses until it is re-admitted: `b` and it are two of three
    // brokers but one voter, so nothing leads until the old leader is
    // back. Whoever leads then holds every record.
    let (leader, b, c) = raft_written(&cluster).await;
    raft_restart_unreached(&mut cluster, &leader, &c, Stop::Wipe).await;
    cluster.kill_node(&leader).expect("kill the leader");
    raft_no_leader_of(&cluster, &leader, &b, &c, Stop::Wipe).await;
    cluster
        .restart_node(&leader)
        .await
        .expect("bring the old leader back");
    let serving = cluster
        .promoted_leader(STREAM, &c, Duration::from_secs(60))
        .await
        .expect("a leader of b and the old leader");
    let mut served = false;
    let deadline = Instant::now() + Duration::from_secs(30);
    while !served && Instant::now() < deadline {
        served = cluster
            .publish_via(&serving, STREAM, b"after-the-wipe".to_vec())
            .await
            .is_ok();
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(served, "the new leader never took a write");
    assert_eq!(replay(&cluster, &serving).await, all_records());
    assert_eq!(replay(&cluster, &b).await, all_records());
    cluster.shutdown().await;
}

/// **A follower whose machine crashed under `Periodic` fsync is not promoted
/// (#1284).** It kept its data directory, but not necessarily the records it
/// acknowledged since the last sync, so it starts under a new storage id.
#[tokio::test]
#[serial]
async fn a_crashed_follower_is_not_promoted() {
    raft_not_led_by_a_short_copy(Stop::MachineCrash).await;
}

/// **A follower that stopped cleanly and restarted is promoted past the
/// report's TTL (#1250, #1266).** Its identity survived the restart, so the dead
/// leader's last report still describes its log, and it is trusted for as
/// long as the leader was heard from, not only for the TTL after it was
/// made.
#[tokio::test]
#[serial]
async fn a_restarted_follower_is_promoted_past_the_ttl() {
    raft_not_led_by_a_short_copy(Stop::Clean).await;
}

/// **A follower whose process was killed under `Periodic` is promoted the
/// same way (#1367).** The page cache kept everything it wrote, so it keeps
/// its identity and the report still describes its log.
#[tokio::test]
#[serial]
async fn a_killed_follower_is_promoted_past_the_ttl() {
    raft_not_led_by_a_short_copy(Stop::Kill).await;
}

/// **A leader whose process was killed under `Periodic` keeps its identity
/// and loses nothing (#1367).** The page cache kept its unsynced tail, so it
/// comes back under the same storage id, nothing makes it give its copy up,
/// and the shard serves every record it acknowledged and takes new ones.
#[tokio::test]
#[serial]
async fn a_killed_leader_keeps_its_identity_and_serves_again() {
    let mut cluster = Cluster::start(config()).await.expect("start");
    let (leader, _b, _c) = raft_written(&cluster).await;
    cluster.kill_node(&leader).expect("kill the leader");
    cluster
        .restart_node(&leader)
        .await
        .expect("restart the leader");
    let serving = raft_serves_again(&cluster).await;
    assert_eq!(replay(&cluster, &serving).await, all_records());
    cluster.shutdown().await;
}

/// **A leader whose machine crashed under `Periodic` fsync is replaced, though
/// it came back, and nothing it acknowledged is lost (#1295).** It may have
/// acknowledged records from the tail the crash cost it, so it starts under a
/// new storage id and leads nothing from its copy. Placement promotes a
/// follower its last report names caught up: on the new id if it registers
/// before it is marked down, as for a dead leader otherwise. It then rejoins
/// as a follower and is copied again under the new id.
///
/// Its probe may reach placement before the identity change does. It finds
/// both followers level with the leader and names them caught up, so a
/// follower is promoted that way too, never the leader reclaimed (#1314).
#[tokio::test]
#[serial]
async fn a_crashed_leader_that_comes_back_is_replaced() {
    // Every member held the records before the crash, so a leader that
    // lost its unsynced tail cannot be elected over one that kept it.
    let mut cluster = Cluster::start(config()).await.expect("start");
    let (leader, _b, _c) = raft_written(&cluster).await;
    cluster.kill_node(&leader).expect("kill the leader");
    cluster
        .reboot_node(&leader)
        .expect("reboot the leader's machine");
    cluster
        .restart_node(&leader)
        .await
        .expect("restart the leader");
    let serving = raft_serves_again(&cluster).await;
    assert_eq!(replay(&cluster, &serving).await, all_records());
    cluster.shutdown().await;
}
