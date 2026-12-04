//! A set change that swaps two members does not serve until a majority of the
//! set it leaves has agreed. The control plane refuses the swap in one step
//! and it is made as two single-member steps, each a joint-consensus change
//! that commits only with a majority of the voters it leaves. Shards also
//! serve after a rolling restart and when a broker learns of one from a
//! snapshot.
//!
//! Run with `cargo test -p felix-cluster --test failures joint_fence::`.
use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, StreamSpec};
use serde_json::json;
use serial_test::serial;

const STREAM: &str = "orders";

async fn start() -> Cluster {
    Cluster::start(ClusterConfig {
        nodes: 5,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3)],
        broker_env: vec![(
            "FELIX_PUBLISH_QUORUM_TIMEOUT_MS".to_string(),
            "2000".to_string(),
        )],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster")
}

async fn assignment(cluster: &Cluster) -> felix_cluster::Assignment {
    let key = format!("{}/{}/{STREAM}/0", cluster.tenant_id, cluster.namespace);
    cluster
        .shard_assignments()
        .await
        .expect("assignments")
        .remove(&key)
        .expect("the stream is placed")
}

/// The group's voters as its leader last reported them, sorted.
async fn raft_voters(cluster: &Cluster) -> Vec<String> {
    cluster
        .control_plane
        .as_ref()
        .expect("control plane running")
        .store
        .list_shard_assignments()
        .await
        .expect("assignments")
        .into_iter()
        .find(|assignment| assignment.key.stream == STREAM)
        .and_then(|assignment| assignment.raft_voters)
        .map(|voters| voters.members.into_keys().collect())
        .unwrap_or_default()
}

fn sorted(mut nodes: Vec<String>) -> Vec<String> {
    nodes.sort();
    nodes
}

/// Asks the control plane for `leader` and `replicas` as the stream's set.
async fn put_set(cluster: &Cluster, leader: &str, replicas: &[String]) -> anyhow::Result<()> {
    let store = &cluster
        .control_plane
        .as_ref()
        .expect("control plane running")
        .store;
    let mut next = store
        .list_shard_assignments()
        .await?
        .into_iter()
        .find(|assignment| assignment.key.stream == STREAM)
        .expect("the stream's assignment");
    next.leader = leader.to_string();
    next.replicas = replicas.to_vec();
    store.put_shard_assignment(next).await?;
    Ok(())
}

/// The Raft form. A formed group's set moves only by steps its reported
/// voters keep a majority of, so the control plane refuses to swap both
/// followers at once and the swap is made as two single-member steps. With
/// both old followers down, the first step needs a majority of the voters it
/// leaves, so nothing is acknowledged and the voters stay the old set. Once
/// the follower the step keeps is back it commits, the second step completes the swap,
/// and the new set acknowledges with both old followers gone.
async fn raft_a_two_member_swap_waits_for_the_old_majority(mut cluster: Cluster) {
    let leader = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(60))
        .await
        .expect("every member level");
    let before = assignment(&cluster).await;
    let mut old_set = before.replicas.clone();
    old_set.push(before.leader.clone());
    let old_set = sorted(old_set);
    assert!(
        old_set.contains(&leader),
        "{leader} leads outside {old_set:?}"
    );
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "the old voters reported",
        || async { raft_voters(&cluster).await == old_set },
    )
    .await
    .expect("the group reports its voters");
    let old_followers: Vec<String> = old_set
        .iter()
        .filter(|id| **id != leader)
        .cloned()
        .collect();
    let spares: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| !old_set.contains(id))
        .collect();
    assert_eq!(spares.len(), 2, "two spares: {spares:?}");
    // old_followers[0] is the one the first step drops.
    let kept = &old_followers[1];

    for follower in &old_followers {
        cluster.kill_node(follower).expect("kill an old follower");
    }
    // The hazard: the leader and both spares are running, a majority of the
    // set they would make.
    let refused = put_set(&cluster, &leader, &spares).await;
    assert!(
        refused.is_err(),
        "the control plane took a swap of both followers at once"
    );

    // One step: the first old follower for the first spare.
    let step = vec![spares[0].clone(), kept.clone()];
    put_set(&cluster, &leader, &step)
        .await
        .expect("a one-member step is taken");
    let mut step_set = step.clone();
    step_set.push(leader.clone());
    let step_set = sorted(step_set);

    // Long enough for the leader to try the change several times over.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < deadline {
        for node in std::iter::once(&leader).chain(&spares) {
            assert!(
                cluster
                    .publish_via(node, STREAM, b"too-early".to_vec())
                    .await
                    .is_err(),
                "{node} acknowledged with no majority of the old set"
            );
        }
        for spare in &spares {
            let role = cluster
                .raft_member(spare, STREAM)
                .await
                .map(|raft| raft.role);
            assert_ne!(
                role.as_deref(),
                Some("leader"),
                "{spare} led without the old set"
            );
        }
        let voters = raft_voters(&cluster).await;
        assert_eq!(voters, old_set, "the voters changed with no old majority");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    // The kept follower back makes an old majority with the leader. It is
    // the one that must return: a target names every member's copy as that
    // broker reported it for this set, so no target for the step exists
    // while a member of it is down.
    cluster
        .restart_node(kept)
        .await
        .expect("restart one old follower");
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "a target naming the first step",
        || async {
            cluster
                .raft_target(STREAM, 0)
                .await
                .ok()
                .flatten()
                .is_some_and(|target| sorted(target.into_keys().collect()) == step_set)
        },
    )
    .await
    .expect("the step is asked for");
    felix_cluster::wait::until(
        Duration::from_secs(120),
        "the first step's voters",
        || async { raft_voters(&cluster).await == step_set },
    )
    .await
    .expect("the step commits once an old majority is back");
    cluster
        .kill_node(kept)
        .expect("kill the restarted old follower");

    // Second step: the kept follower, down again, for the second spare. The
    // reported voters keep the leader and the first spare, a majority of the
    // new set; the control plane may refuse until that report lands.
    felix_cluster::wait::until(Duration::from_secs(60), "the second step taken", || async {
        put_set(&cluster, &leader, &spares).await.is_ok()
    })
    .await
    .expect("the second step is taken");
    let mut new_set = spares.clone();
    new_set.push(leader.clone());
    let new_set = sorted(new_set);
    felix_cluster::wait::until(Duration::from_secs(120), "the new voters", || async {
        raft_voters(&cluster).await == new_set
    })
    .await
    .expect("the second step commits");
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "the new set to acknowledge",
        || async {
            let Ok(serving) = cluster.serving_leader(STREAM, Duration::from_secs(5)).await else {
                return false;
            };
            new_set.contains(&serving)
                && cluster
                    .publish_via(&serving, STREAM, b"after".to_vec())
                    .await
                    .is_ok()
        },
    )
    .await
    .expect("the new set serves");
    cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(60))
        .await
        .expect("both new followers hold the leader's log");
    cluster.shutdown().await;
}

/// **A two-member swap waits for a majority of the set it leaves.** Five
/// brokers, RF 3: the leader keeps the shard while both followers are
/// replaced at once by the two spares, as `replicas_after_cut_over` can do,
/// with both old followers down. The new set alone is a majority with the
/// leader, but the old set is not, so the shard does not serve. Once one old
/// follower is back it does, and the new followers hold its writes.
#[serial]
#[tokio::test]
async fn a_two_member_swap_waits_for_the_old_majority() {
    let cluster = start().await;
    raft_a_two_member_swap_waits_for_the_old_majority(cluster).await;
}

/// Publish to `stream` through any broker until one is acknowledged, placing
/// shards on each try so a refusal the leader reported is answered.
async fn serves(cluster: &Cluster, stream: &str, what: &str) {
    felix_cluster::wait::until(Duration::from_secs(90), what, || async {
        cluster.place_shards().await;
        cluster
            .publish_via_any(stream, b"served".to_vec())
            .await
            .is_ok()
    })
    .await
    .unwrap_or_else(|err| panic!("{what}: {err}"));
}

/// **A rolling restart leaves every shard serving** (#1872). A Raft group
/// restarts from its own log, so serving after every restart is the check.
#[serial]
#[tokio::test]
async fn a_rolling_restart_serves_every_shard() {
    const STREAMS: [&str; 3] = ["restart-a", "restart-b", "restart-c"];
    let mut cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: STREAMS
            .iter()
            .map(|name| StreamSpec::quorum(*name, 1, 3))
            .collect(),
        broker_env: vec![(
            "FELIX_PUBLISH_QUORUM_TIMEOUT_MS".to_string(),
            "2000".to_string(),
        )],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster");
    for stream in STREAMS {
        serves(&cluster, stream, "a publish before the restarts").await;
    }

    for node in cluster.node_ids() {
        cluster.kill_node(&node).expect("kill");
        cluster.restart_node(&node).await.expect("restart");
        for stream in STREAMS {
            serves(
                &cluster,
                stream,
                &format!("{stream} serves after {node} restarted"),
            )
            .await;
        }
    }
    cluster.shutdown().await;
}

/// **A shard whose leader learns it only from a snapshot serves** (#1872).
/// The leader is down when the shard is first assigned to it, so its watch
/// takes the assignment from the snapshot it starts with.
#[serial]
#[tokio::test]
async fn a_shard_learned_only_from_a_snapshot_serves() {
    const LATER: &str = "learned-from-snapshot";
    let mut cluster = start().await;
    let ids = cluster.node_ids();
    let leader = ids[0].clone();
    let replicas = vec![ids[1].clone(), ids[2].clone()];
    cluster.kill_node(&leader).expect("kill the leader-to-be");

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .expect("http client");
    let response = http
        .post(format!(
            "{}/v1/tenants/{}/namespaces/{}/streams",
            cluster.control_plane_url(),
            cluster.tenant_id,
            cluster.namespace
        ))
        .bearer_auth(cluster.admin_token())
        .json(&json!({
            "tenant_id": cluster.tenant_id,
            "namespace": cluster.namespace,
            "stream": LATER,
            "kind": "Stream",
            "shards": 1,
            "replication_factor": 3,
            "retention": { "max_age_seconds": null, "max_size_bytes": null },
            "consistency": "Quorum",
            "delivery": "AtLeastOnce",
            "durable": true,
        }))
        .send()
        .await
        .expect("create");
    let status = response.status();
    assert!(status.is_success(), "create: {status}");

    // The shard's first assignment, naming the broker that is down.
    let store = &cluster
        .control_plane
        .as_ref()
        .expect("control plane running")
        .store;
    let assignments = store.list_shard_assignments().await.expect("assignments");
    assert!(
        !assignments.iter().any(|a| a.key.stream == LATER),
        "placed before the test assigned it: {assignments:?}"
    );
    let mut key = assignments
        .into_iter()
        .find(|a| a.key.stream == STREAM)
        .expect("the startup stream's assignment")
        .key;
    key.stream = LATER.to_string();
    let first = store
        .put_shard_assignment(felix_controlplane_service::model::ShardAssignment {
            key,
            leader: leader.clone(),
            replicas: replicas.clone(),
            generation: 0,
            state: felix_controlplane_service::model::ShardState::Assigning,
            // The store stamps the new stream's own.
            incarnation: 0,
            successor: None,
            joining: None,
            move_started_at_millis: None,
            move_reason: None,
            fence_storage_ids: Default::default(),
            member_storage_ids: Default::default(),
            learners: Default::default(),
            pending_set: None,
            previous_generation: None,
            readmitted: Default::default(),
            placed: None,
            switch: None,
            raft_copy_ids: Default::default(),
            raft_target: None,
            raft_target_counter: 0,
            raft_floor: None,
            raft_formed: None,
            raft_voters: None,
            raft_seed: None,
            raft_bases: None,
            raft_leader: None,
            raft_ordered: None,
        })
        .await
        .expect("assign the new shard");

    cluster.restart_node(&leader).await.expect("restart");
    serves(&cluster, LATER, "the shard learned from a snapshot serves").await;

    let now = cluster
        .control_plane
        .as_ref()
        .expect("control plane running")
        .store
        .list_shard_assignments()
        .await
        .expect("assignments")
        .into_iter()
        .find(|a| a.key.stream == LATER)
        .expect("still assigned");
    assert_eq!(now.leader, leader, "placed elsewhere: {now:?}");
    assert_eq!(
        now.generation, first.generation,
        "opened by a rename, not on the snapshot's mark: {now:?} after {first:?}"
    );
    cluster.shutdown().await;
}
