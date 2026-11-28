//! Once the fleet finalizes `majority_ack`, a `Quorum` stream acknowledges a
//! write when a majority of its replicas has answered that it holds it at the
//! leader's generation. The control plane's report and the leader's lease are
//! off the write's path, so a leader cut off from the control plane goes on
//! acknowledging what its followers hold, and nothing else.
//!
//! Run with `cargo test -p felix-cluster --test failures majority_ack::`.
use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, Endpoint, Fault, StreamSpec};
use serial_test::serial;

const STREAM: &str = "orders";
const LEASE_HELD: &str = "felix_broker_lease_held";

/// Three brokers, a `Quorum` stream on all three, and both features the
/// follower acks need finalized.
async fn start(quorum_timeout: Duration) -> Cluster {
    start_nodes(3, quorum_timeout).await
}

/// `nodes` brokers and an RF 3 `Quorum` stream, both features finalized.
async fn start_nodes(nodes: usize, quorum_timeout: Duration) -> Cluster {
    start_with(
        nodes,
        vec![StreamSpec::quorum(STREAM, 1, 3)],
        quorum_timeout,
    )
    .await
}

async fn start_with(nodes: usize, streams: Vec<StreamSpec>, quorum_timeout: Duration) -> Cluster {
    start_with_env(nodes, streams, quorum_timeout, &[]).await
}

/// [`start_with`], with more broker environment.
async fn start_with_env(
    nodes: usize,
    streams: Vec<StreamSpec>,
    quorum_timeout: Duration,
    env: &[(&str, &str)],
) -> Cluster {
    let mut broker_env = vec![(
        "FELIX_PUBLISH_QUORUM_TIMEOUT_MS".to_string(),
        quorum_timeout.as_millis().to_string(),
    )];
    broker_env.extend(env.iter().map(|(k, v)| (k.to_string(), v.to_string())));
    let cluster = Cluster::start(ClusterConfig {
        nodes,
        streams,
        proxy_links: true,
        broker_env,
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster");
    if felix_cluster::suite_runs_on_raft() {
        // A Raft group acknowledges on a majority by construction: there is
        // no fleet feature to turn on.
        return cluster;
    }
    let store = &cluster
        .control_plane
        .as_ref()
        .expect("control plane running")
        .store;
    for feature in ["generation_start", "majority_ack"] {
        store
            .finalize_fleet_feature(feature)
            .await
            .unwrap_or_else(|err| panic!("finalize {feature}: {err}"));
    }
    for id in cluster.node_ids() {
        felix_cluster::wait::until(Duration::from_secs(20), "both features to turn on", || {
            let id = id.clone();
            let cluster = &cluster;
            async move {
                cluster
                    .metric(&id, "felix_broker_fleet_feature_enabled")
                    .await
                    .ok()
                    .flatten()
                    == Some(2.0)
            }
        })
        .await
        .expect("every broker enables generation_start and majority_ack");
    }
    cluster
}

/// Cut every broker off from the control plane, and wait until `leader` no
/// longer holds its lease.
async fn partition_control_plane(cluster: &Cluster, leader: &str) {
    for id in cluster.node_ids() {
        for fault in Fault::partition(Endpoint::node(&id), Endpoint::ControlPlane) {
            cluster.inject(&fault).await.expect("partition");
        }
    }
    if felix_cluster::suite_runs_on_raft() {
        // No lease on Raft: the group never asks the control plane to write.
        return;
    }
    felix_cluster::wait::until(Duration::from_secs(20), "the lease to lapse", || async {
        cluster.metric(leader, LEASE_HELD).await.ok().flatten() == Some(0.0)
    })
    .await
    .expect("the leader's lease lapses with the control plane gone");
}

/// The broker serving the shard: placement's owner on hybrid, the elected
/// member on Raft.
async fn serving_leader(cluster: &Cluster) -> String {
    cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("a serving leader")
}

/// Everything `node` replays. Reads still need the lease, so a replay is
/// retried until the node has renewed it.
async fn held_by(cluster: &Cluster, node: &str) -> Vec<String> {
    let held = cluster
        .whole_replay_on(
            node,
            STREAM,
            Duration::from_secs(2),
            Duration::from_secs(20),
        )
        .await
        .unwrap_or_else(|err| panic!("replay on {node}: {err:#}"));
    felix_cluster::replay::payloads(&held)
}

/// **With the control plane unreachable, a leader keeps acknowledging what a
/// majority of its replicas holds.** Its lease has lapsed and no report can
/// land, and neither is in the condition any more. Once the control plane is
/// back, whoever leads holds every write acknowledged meanwhile.
#[serial]
#[tokio::test]
async fn acknowledgements_continue_while_the_control_plane_is_partitioned() {
    let cluster = start(Duration::from_secs(10)).await;
    let leader = serving_leader(&cluster).await;
    cluster
        .publish_via(&leader, STREAM, b"before".to_vec())
        .await
        .expect("publish with the control plane reachable");

    partition_control_plane(&cluster, &leader).await;

    let mut acknowledged = vec!["before".to_string()];
    for i in 0..5 {
        let payload = format!("partitioned-{i}");
        cluster
            .publish_via(&leader, STREAM, payload.clone().into_bytes())
            .await
            .unwrap_or_else(|err| {
                panic!(
                    "{payload} is on a majority at the leader's generation, so it is \
                     acknowledged whatever the lease and the report say: {err:#}"
                )
            });
        acknowledged.push(payload);
    }
    if !felix_cluster::suite_runs_on_raft() {
        assert_eq!(
            cluster.metric(&leader, LEASE_HELD).await.ok().flatten(),
            Some(0.0),
            "the lease has to be lapsed while the writes are acknowledged",
        );
    }

    cluster.heal_all().await.expect("heal");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "a leader to take writes again",
        || async {
            cluster
                .publish_via_any(STREAM, b"after".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("the shard serves once the control plane is back");
    let owner = serving_leader(&cluster).await;
    let held = held_by(&cluster, &owner).await;
    for record in &acknowledged {
        assert!(
            held.contains(record),
            "{owner} lost {record}, which was acknowledged: it holds {held:?}"
        );
    }
    cluster.shutdown().await;
}

/// **A `Leader` stream stays on the lease after the finalize.** Its writes are
/// acknowledged by the leader alone, so no follower answer can stand in for
/// the lease: with the control plane gone, the `Quorum` stream beside it keeps
/// acknowledging and the `Leader` stream refuses, for the lease. See
/// "`Leader` mode rests on the lease" in `docs/semantics.md`.
#[serial]
#[tokio::test]
async fn a_leader_stream_refuses_writes_on_a_lapsed_lease_after_the_finalize() {
    if felix_cluster::suite_runs_on_raft() {
        raft_leader_stream_refuses_on_a_lapsed_lease().await;
        return;
    }
    let cluster = start_with(
        3,
        vec![
            StreamSpec::quorum(STREAM, 1, 3),
            StreamSpec::replicated(LEADER_STREAM, 1, 3),
        ],
        Duration::from_secs(10),
    )
    .await;
    let quorum_leader = cluster.owner(STREAM).await.expect("owner");
    let leader = cluster.owner(LEADER_STREAM).await.expect("owner");
    cluster
        .publish_via(&leader, LEADER_STREAM, b"before".to_vec())
        .await
        .expect("publish with the control plane reachable");

    // Every broker is cut off, so both leaders' leases lapse.
    partition_control_plane(&cluster, &leader).await;
    felix_cluster::wait::until(Duration::from_secs(20), "the lease to lapse", || async {
        cluster
            .metric(&quorum_leader, LEASE_HELD)
            .await
            .ok()
            .flatten()
            == Some(0.0)
    })
    .await
    .expect("the Quorum leader's lease lapses too");

    cluster
        .publish_via(&quorum_leader, STREAM, b"quorum".to_vec())
        .await
        .expect("the Quorum stream acknowledges on its followers without the lease");
    let refused = cluster
        .publish_via(&leader, LEADER_STREAM, b"leader".to_vec())
        .await
        .expect_err("a Leader stream acknowledged a write on a lapsed lease");
    let why = format!("{refused:#}");
    assert!(
        why.contains("lease"),
        "refused, but not for the lease: {why}"
    );
    cluster.shutdown().await;
}

const LEADER_STREAM: &str = "audit";

/// On Raft the lease rests on the followers' answers, not the control plane.
/// With the control plane gone, both streams still acknowledge. Then the
/// `Leader` stream's leader is cut off from its followers both ways and its
/// lease runs out while it still leads its old term: the next write there is
/// refused for the lease, not acknowledged on the leader alone.
async fn raft_leader_stream_refuses_on_a_lapsed_lease() {
    let cluster = start_with(
        3,
        vec![
            StreamSpec::quorum(STREAM, 1, 3),
            StreamSpec::replicated(LEADER_STREAM, 1, 3),
        ],
        Duration::from_secs(10),
    )
    .await;
    let quorum_leader = serving_leader(&cluster).await;
    let leader = cluster
        .serving_leader(LEADER_STREAM, Duration::from_secs(30))
        .await
        .expect("a serving leader");
    partition_control_plane(&cluster, &leader).await;
    cluster
        .publish_via(&quorum_leader, STREAM, b"quorum".to_vec())
        .await
        .expect("the Quorum stream acknowledges with the control plane gone");
    cluster
        .publish_via(&leader, LEADER_STREAM, b"before".to_vec())
        .await
        .expect("the Leader stream acknowledges on its lease with the control plane gone");
    let term = cluster
        .raft_member(&leader, LEADER_STREAM)
        .await
        .expect("the leader reports its member")
        .term;
    // The cut must land after "before" has committed. A batch still in flight
    // never settles once the followers are gone, and the next write then waits
    // out its timeout instead of being refused for the lease.
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the leader to commit everything it holds",
        || async {
            cluster
                .raft_member(&leader, LEADER_STREAM)
                .await
                .is_some_and(|m| m.committed.is_some() && m.committed == m.last_index)
        },
    )
    .await
    .expect("the leader commits what it acknowledged before the cut");

    for follower in cluster.node_ids().into_iter().filter(|id| *id != leader) {
        for fault in Fault::partition(Endpoint::node(&leader), Endpoint::node(&follower)) {
            cluster.inject(&fault).await.expect("cut the leader off");
        }
    }
    // Longer than the lease (1.5 s) and the longest election timeout (2 s).
    tokio::time::sleep(Duration::from_secs(3)).await;
    let raft = cluster
        .raft_member(&leader, LEADER_STREAM)
        .await
        .expect("the cut-off leader reports its member");
    assert!(
        raft.role == "leader" && raft.term == term,
        "the cut-off broker no longer leads its old term, so its lease is not what is tested: {raft:?}"
    );
    let refused = tokio::time::timeout(
        Duration::from_secs(15),
        cluster.publish_via(&leader, LEADER_STREAM, b"leader".to_vec()),
    )
    .await
    .expect("a write on a lapsed lease is answered")
    .expect_err("a Leader stream acknowledged a write on a lapsed lease");
    // Openraft's lease check and the group's own name the lease differently.
    let why = format!("{refused:#}");
    assert!(
        why.contains("lease") || why.contains("no majority has answered this leader"),
        "refused, but not for the lease: {why} (committed {:?}, last index {:?})",
        raft.committed,
        raft.last_index
    );
    cluster.shutdown().await;
}

/// **No majority, no acknowledgement**, with the lease out of the picture:
/// the control plane is gone, so the lease is lapsed either way, and what
/// holds the write back is the followers not having it.
#[serial]
#[tokio::test]
async fn a_write_no_majority_holds_is_not_acknowledged() {
    let cluster = start(Duration::from_secs(3)).await;
    let leader = serving_leader(&cluster).await;
    cluster
        .publish_via(&leader, STREAM, b"before".to_vec())
        .await
        .expect("publish while whole");
    partition_control_plane(&cluster, &leader).await;

    let followers: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != leader)
        .collect();
    let refuse = Fault::Refuse {
        node: leader.clone(),
        peers: followers,
    };
    cluster
        .inject(&refuse)
        .await
        .expect("cut the followers off");
    let refused = cluster
        .publish_via(&leader, STREAM, b"alone".to_vec())
        .await
        .expect_err("a write only the leader holds was acknowledged");
    let why = format!("{refused:#}");
    assert!(
        !why.contains("lease"),
        "the write was refused for the lease, which proves nothing here: {why}"
    );

    cluster.heal(&refuse).await.expect("heal the peers");
    // A Raft leader that lost its followers may have stepped down, so the
    // write goes to whoever serves.
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "a write to be acknowledged again once a follower answers",
        || async {
            cluster
                .publish_via_any(STREAM, b"together".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("acknowledged again once a follower answers");
    cluster.shutdown().await;
}

/// **A leader cut off from the control plane keeps writing past its lease,
/// and loses nothing it acknowledged.** The control plane promotes a follower
/// from a report that predates those writes; the new leader fences a majority
/// and takes the furthest log before it serves, so every write acknowledged
/// on a majority is in it. From the fence on, the old leader's followers
/// refuse it and nothing more is acknowledged there.
#[serial]
#[tokio::test]
async fn a_leader_cut_off_from_the_control_plane_loses_nothing_it_acknowledged() {
    if felix_cluster::suite_runs_on_raft() {
        raft_cut_off_leader_loses_nothing().await;
        return;
    }
    let cluster = start(Duration::from_secs(2)).await;
    let old = cluster.owner(STREAM).await.expect("owner");
    cluster
        .publish_via(&old, STREAM, b"before".to_vec())
        .await
        .expect("publish while whole");
    for fault in Fault::partition(Endpoint::node(&old), Endpoint::ControlPlane) {
        cluster.inject(&fault).await.expect("partition");
    }

    // The harness's control plane places only when asked, so nothing is
    // promoted until the loop below starts: this write is acknowledged with
    // the old leader's own lease lapsed and nobody else leading.
    felix_cluster::wait::until(Duration::from_secs(10), "the lease to lapse", || async {
        cluster.metric(&old, LEASE_HELD).await.ok().flatten() == Some(0.0)
    })
    .await
    .expect("the old leader's lease lapses");
    cluster
        .publish_via(&old, STREAM, b"past-the-lease".to_vec())
        .await
        .expect("a majority holds it, so it is acknowledged without the lease");

    // Then writing and promotion at once. The control plane promotes only
    // from a report fresher than about two expiries, and the old leader can
    // send none from here, so placement is stepped straight away.
    let promoted = std::sync::atomic::AtomicBool::new(false);
    let writes = async {
        let mut acknowledged = vec!["before".to_string(), "past-the-lease".to_string()];
        let mut after_promotion = 0;
        for i in 0.. {
            if after_promotion >= 10 {
                break;
            }
            if promoted.load(std::sync::atomic::Ordering::SeqCst) {
                after_promotion += 1;
            }
            let payload = format!("cut-off-{i}");
            if cluster
                .publish_via(&old, STREAM, payload.clone().into_bytes())
                .await
                .is_ok()
            {
                acknowledged.push(payload);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        acknowledged
    };
    let promotion = async {
        let promoted_in =
            felix_cluster::wait::until(Duration::from_secs(30), "a new leader", || async {
                cluster.place_shards().await;
                cluster.owner(STREAM).await.is_ok_and(|owner| owner != old)
            })
            .await;
        promoted.store(true, std::sync::atomic::Ordering::SeqCst);
        promoted_in
    };
    let (acknowledged, promoted_in) = tokio::join!(writes, promotion);
    promoted_in.expect("the control plane promotes a follower");

    cluster.heal_all().await.expect("heal");
    let new = cluster.owner(STREAM).await.expect("owner");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the new leader to serve",
        || async {
            cluster
                .publish_via(&new, STREAM, b"after".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("the new leader serves");
    let held = held_by(&cluster, &new).await;
    for record in &acknowledged {
        assert!(
            held.contains(record),
            "{new} lost {record}, which {old} acknowledged: it holds {held:?}"
        );
    }
    cluster.shutdown().await;
}

/// On Raft the control plane is not on the write path, so the cut that
/// matters is the leader's from its followers: it keeps accepting writes it
/// cannot get a majority for while the followers elect a leader of their own.
/// Nothing the old leader acknowledged may be missing from the new one.
async fn raft_cut_off_leader_loses_nothing() {
    let cluster = start(Duration::from_secs(2)).await;
    let old = serving_leader(&cluster).await;
    cluster
        .publish_via(&old, STREAM, b"before".to_vec())
        .await
        .expect("publish while whole");
    let old = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds it");
    let followers: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != old)
        .collect();
    cluster
        .inject(&Fault::Refuse {
            node: old.clone(),
            peers: followers.clone(),
        })
        .await
        .expect("cut the old leader off");

    let elected = std::sync::atomic::AtomicBool::new(false);
    let writes = async {
        let mut acknowledged = vec!["before".to_string()];
        let mut after_election = 0;
        for i in 0.. {
            if after_election >= 10 {
                break;
            }
            if elected.load(std::sync::atomic::Ordering::SeqCst) {
                after_election += 1;
            }
            let payload = format!("cut-off-{i}");
            if cluster
                .publish_via(&old, STREAM, payload.clone().into_bytes())
                .await
                .is_ok()
            {
                acknowledged.push(payload);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        acknowledged
    };
    let election = async {
        let new = super::raft::leader_among(&cluster, &followers).await;
        elected.store(true, std::sync::atomic::Ordering::SeqCst);
        new
    };
    let (acknowledged, _new) = tokio::join!(writes, election);

    cluster.heal_all().await.expect("heal");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "a leader to take writes",
        || async {
            cluster
                .publish_via_any(STREAM, b"after".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("the group serves once healed");
    let serving = serving_leader(&cluster).await;
    assert_holds(&cluster, &serving, &acknowledged).await;
    cluster.shutdown().await;
}

/// Assert `node` holds every record in `acknowledged`.
async fn assert_holds(cluster: &Cluster, node: &str, acknowledged: &[String]) {
    let held = held_by(cluster, node).await;
    for record in acknowledged {
        assert!(
            held.contains(record),
            "{node} lost {record}, which was acknowledged: it holds {held:?}"
        );
    }
}

/// On Raft: a record held by the leader and one follower is acknowledged,
/// then both die. The follower that lacks it must not lead or acknowledge
/// anything on its own, and once a holder is back the group serves with the
/// record.
async fn raft_majority_down_then_a_holder_back(env: &[(&str, &str)]) {
    let mut cluster = start_with_env(
        3,
        vec![StreamSpec::quorum(STREAM, 1, 3)],
        Duration::from_secs(2),
        env,
    )
    .await;
    let old = serving_leader(&cluster).await;
    cluster
        .publish_via(&old, STREAM, b"before".to_vec())
        .await
        .expect("publish while whole");
    let old = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds it");
    let mut followers = cluster.node_ids().into_iter().filter(|id| *id != old);
    let holder = followers.next().expect("a follower");
    let lagging = followers.next().expect("a second follower");

    cluster
        .inject(&Fault::Refuse {
            node: old.clone(),
            peers: vec![lagging.clone()],
        })
        .await
        .expect("cut the lagging follower off");
    cluster
        .publish_via(&old, STREAM, b"on-two-of-three".to_vec())
        .await
        .expect("held by the old leader and one follower");
    let acknowledged = vec!["before".to_string(), "on-two-of-three".to_string()];
    cluster.kill_node(&old).expect("kill the old leader");
    cluster.kill_node(&holder).expect("kill the other holder");

    // One live member of three: it cannot lead, and a copy without the
    // record must not serve in its place.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    while tokio::time::Instant::now() < deadline {
        cluster
            .publish_via(&lagging, STREAM, b"too-early".to_vec())
            .await
            .expect_err("a member with a majority of its group down served");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    cluster
        .restart_node(&holder)
        .await
        .expect("bring a holder back");
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "the group to serve again",
        || async {
            cluster
                .publish_via_any(STREAM, b"after".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("the group serves once a majority is up");
    let serving = serving_leader(&cluster).await;
    assert_holds(&cluster, &serving, &acknowledged).await;
    cluster.shutdown().await;
}

/// **A promotion waits for a majority of the old replica set.** Three
/// brokers, RF 3: the old leader acknowledges a record held by itself and one
/// follower, then both die. The last follower is promoted from a report that
/// named it level, and there is nobody live to put beside it. It must not
/// serve until one of the two holders is back, and then it serves with the
/// record.
///
/// Fsync on every commit, so the holder's SIGKILL loses nothing and it comes
/// back under the identity the report named on any platform. The `Periodic`
/// twin is `under_periodic_a_promotion_counts_a_holder_back_in_the_same_boot`.
#[serial]
#[tokio::test]
async fn a_promotion_waits_while_a_majority_of_the_old_set_is_down() {
    raft_majority_down_then_a_holder_back(&[("FELIX_DURABLE_FSYNC_MODE", "on_commit")]).await;
}

/// **Under `Periodic`, the default, the same promotion serves once a holder
/// is back in the same boot.** The holder's SIGKILL is the process's alone:
/// its page cache kept the record, and it restarts under the identity the
/// failover's report named (#1367), so the promoted follower counts it
/// (#1335). A machine crash would rotate the identity and the shard would wait
/// for an operator; the harness cannot crash a machine, and
/// `FelixShardFencedCrash.cfg` checks that case.
#[serial]
#[tokio::test]
async fn under_periodic_a_promotion_counts_a_holder_back_in_the_same_boot() {
    raft_majority_down_then_a_holder_back(&[]).await;
}

/// On Raft: the old leader is cut off from both followers, both ways, and
/// one of them wins the next term with the other's vote. That other follower
/// is then wiped, so it forgets the term it voted in, and is reconnected to
/// the old leader alone. The old leader still leads at its old term and now
/// reaches a copy that no longer remembers the newer one. It must
/// acknowledge nothing at that term: the wiped broker holds a new copy id,
/// so it is not the member the old leader's group counts, and a majority
/// counted on it would let the newer term overwrite an acknowledged write.
async fn raft_wiped_follower_loses_nothing_the_deposed_leader_acknowledged() {
    let mut cluster = start(Duration::from_secs(2)).await;
    let old = serving_leader(&cluster).await;
    cluster
        .publish_via(&old, STREAM, b"before".to_vec())
        .await
        .expect("publish while whole");
    let old = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds it");
    let followers: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != old)
        .collect();
    let old_term = term_of(&cluster, &old).await;

    // Refuse is one-way, so each side refuses the other: the old leader must
    // not hear the new term through replication or a leadership transfer.
    let mut cut = vec![Fault::Refuse {
        node: old.clone(),
        peers: followers.clone(),
    }];
    for follower in &followers {
        cut.push(Fault::Refuse {
            node: follower.clone(),
            peers: vec![old.clone()],
        });
    }
    for fault in &cut {
        cluster.inject(fault).await.expect("cut the old leader off");
    }
    let new = super::raft::leader_among(&cluster, &followers).await;
    let other = followers
        .iter()
        .find(|id| **id != new)
        .expect("the other follower")
        .clone();
    let mut acknowledged = vec!["before".to_string()];
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "the new leader to serve",
        || async {
            cluster
                .publish_via(&new, STREAM, b"after-the-fence".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("the new leader serves with the other follower's vote");
    acknowledged.push("after-the-fence".to_string());
    assert!(
        term_of(&cluster, &new).await > old_term,
        "the new leader leads a newer term"
    );

    // The wiped broker meets the old leader before the new one can tell it
    // of the newer term.
    let apart = [
        Fault::Refuse {
            node: other.clone(),
            peers: vec![new.clone()],
        },
        Fault::Refuse {
            node: new.clone(),
            peers: vec![other.clone()],
        },
    ];
    for fault in &apart {
        cluster.inject(fault).await.expect("keep other off new");
    }
    cluster
        .stop_node(&other)
        .await
        .expect("kill the other follower");
    let storage = cluster.node(&other).expect("other").storage_dir();
    std::fs::remove_dir_all(&storage).expect("wipe its storage");
    cluster
        .restart_node(&other)
        .await
        .expect("restart it empty");
    // Healing names `other` only, so old and new stay apart both ways.
    for (node, peer) in [(&old, &other), (&other, &old)] {
        cluster
            .heal(&Fault::Refuse {
                node: node.clone(),
                peers: vec![peer.clone()],
            })
            .await
            .expect("reconnect old and other");
    }
    let raft = cluster
        .raft_member(&old, STREAM)
        .await
        .expect("the old leader reports its member");
    assert_eq!(
        raft.term, old_term,
        "the old leader is still at its old term when it reaches the wiped copy ({raft:?})"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut i = 0;
    while tokio::time::Instant::now() < deadline {
        let record = format!("deposed-{i}");
        if cluster
            .publish_via(&old, STREAM, record.clone().into_bytes())
            .await
            .is_ok()
        {
            // Terms only grow, so a term still at `old_term` after the ack
            // means the ack was at it.
            let term = term_of(&cluster, &old).await;
            assert!(
                term > old_term,
                "ACKED LOSS: the old leader acknowledged {record} at its old term {old_term} \
                 with only the wiped copy reachable"
            );
            acknowledged.push(record);
        }
        i += 1;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    cluster.heal_all().await.expect("heal everything");
    cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(60))
        .await
        .expect("every member converges");
    for node in cluster.node_ids() {
        assert_holds(&cluster, &node, &acknowledged).await;
    }
    cluster.shutdown().await;
}

/// `node`'s Raft term for the stream's shard.
async fn term_of(cluster: &Cluster, node: &str) -> u64 {
    cluster
        .raft_member(node, STREAM)
        .await
        .unwrap_or_else(|| panic!("{node} reports its Raft member"))
        .term
}

/// **A wiped follower's promise still refuses the deposed leader (#1267).**
/// The old leader is cut off from the control plane and from both followers,
/// and one of them is promoted; its fence counts the other, under the
/// identity the report named. That follower is then wiped, losing the promise
/// it gave, and comes back reachable from the deposed leader, which still
/// serves without its lease under `majority_ack`. Answering only what its
/// routing view backs, it refuses the deposed leader's batches, so nothing
/// the deposed leader writes is acknowledged on the two of them.
#[serial]
#[tokio::test]
async fn a_wiped_follower_refuses_the_leader_its_lost_promise_had_fenced_out() {
    raft_wiped_follower_loses_nothing_the_deposed_leader_acknowledged().await;
}

/// On Raft the control plane takes no part, so the split is of the group:
/// {leader, holder} | {lagging}. The pair goes on acknowledging, the lone
/// member never leads, and once healed whoever leads holds every write.
async fn raft_a_minority_does_not_open() {
    let cluster = start(Duration::from_secs(2)).await;
    let old = serving_leader(&cluster).await;
    cluster
        .publish_via(&old, STREAM, b"before".to_vec())
        .await
        .expect("publish while whole");
    let old = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds it");
    let mut followers = cluster.node_ids().into_iter().filter(|id| *id != old);
    let holder = followers.next().expect("a follower");
    let lonely = followers.next().expect("a second follower");
    cluster
        .inject(&Fault::Refuse {
            node: lonely.clone(),
            peers: vec![old.clone(), holder],
        })
        .await
        .expect("cut one member off");

    let mut acknowledged = vec!["before".to_string()];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    let mut i = 0;
    while tokio::time::Instant::now() < deadline {
        let payload = format!("majority-{i}");
        if cluster
            .publish_via(&old, STREAM, payload.clone().into_bytes())
            .await
            .is_ok()
        {
            acknowledged.push(payload);
        }
        cluster
            .publish_via(&lonely, STREAM, b"alone".to_vec())
            .await
            .expect_err("a member cut off from its group acknowledged a write");
        assert!(
            cluster
                .metric(&lonely, "felix_broker_raft_shards_led")
                .await
                .ok()
                .flatten()
                .is_none_or(|led| led < 1.0),
            "the cut-off member leads",
        );
        i += 1;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    assert!(
        acknowledged.len() > 1,
        "the majority side never acknowledged"
    );

    cluster.heal_all().await.expect("heal");
    felix_cluster::wait::until(
        Duration::from_secs(30),
        "a leader to take writes",
        || async {
            cluster
                .publish_via_any(STREAM, b"after".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("the group serves once healed");
    let serving = serving_leader(&cluster).await;
    assert_holds(&cluster, &serving, &acknowledged).await;
    cluster.shutdown().await;
}

/// **A partition with the control plane on the minority of the replica set
/// does not give the shard two leaders.** Four brokers, RF 3, split
/// {old, holder} | {promoted, spare, control plane}. The old leader goes on
/// acknowledging on {old, holder}, since nothing on that path asks the
/// control plane. The control plane promotes `promoted`, which must not open
/// with the spare as its majority. Once healed, whoever leads holds every
/// write acknowledged on either side.
#[serial]
#[tokio::test]
async fn a_partitioned_minority_with_the_control_plane_does_not_open() {
    raft_a_minority_does_not_open().await;
}
