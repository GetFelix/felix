//! Kills inside a seat move's voter change, while the grown voter set is
//! written on the leader and not committed.
//!
//! A seat move changes one voter at a time, so the window is short: the
//! leader writes the set with the destination added, and a majority of it
//! acknowledges. [`Fault::WithholdVoter`] holds that window open by keeping
//! the entry from chosen members until the fault is healed.

use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, Fault};
use felix_wire::AckMode;

use super::{
    STREAM, Sent, allow_follower_reads, assert_holds_acknowledged,
    assert_leader_holds_acknowledged, leader_among, leader_within, membership_changes, metric,
    opted_in, publish_tried, raft_cluster, stored_set, voters_become,
};

/// Which survivor of the kills the leader sent the grown voter set to.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Reached {
    /// Only the destination got it. The survivor still votes under the old
    /// set, where it and the short follower are a majority.
    Destination,
    /// Only the survivor got it. It now needs three votes of four, and only
    /// two brokers are up.
    Survivor,
}

/// The leader's count of appends to `to` it withheld or delivered whole.
async fn sent_to(cluster: &Cluster, leader: &str, series: &str, to: &str) -> f64 {
    metric(cluster, leader, &format!("{series}{{to=\"{to}\"}}")).await
}

/// One publish through `node` while nothing can commit. It is sent once,
/// so it lands in `sent` as acknowledged, refused or in doubt, and is
/// never tried again.
async fn publish_in_window(cluster: &Cluster, node: &str, payload: &[u8], sent: &mut Sent) {
    let Ok(client) = cluster.client_on(node).await else {
        return;
    };
    let Ok(publisher) = client.publisher().await else {
        return;
    };
    let published = tokio::time::timeout(
        Duration::from_secs(3),
        publisher.publish(
            &cluster.tenant_id,
            &cluster.namespace,
            STREAM,
            payload.to_vec(),
            AckMode::PerMessage,
        ),
    )
    .await;
    match published {
        Ok(Ok(offset)) => sent.acked.push((
            offset.expect("a durable stream acknowledges with an offset"),
            payload.to_vec(),
        )),
        Ok(Err(err)) => sent.failed(payload.to_vec(), &err),
        Err(_) => sent.in_doubt.push(payload.to_vec()),
    }
}

/// Every other broker refuses its own requests to `short`, so no append
/// reaches it. Its requests, votes included, still get answers.
async fn cut_off(cluster: &Cluster, short: &str) {
    for node in cluster.node_ids().into_iter().filter(|node| node != short) {
        cluster
            .inject(&Fault::Refuse {
                node,
                peers: vec![short.to_string()],
            })
            .await
            .expect("cut the short follower off");
    }
}

/// Five brokers, one three-copy shard led by `old`. One follower, `short`,
/// gets nothing past the first record, so it lacks records a majority
/// acknowledged; the other, `kept`, holds them all. An operator move to
/// `destination` grows the voters to four, and the leader sends that set to
/// one of `kept` and `destination` only, so it stays uncommitted. A publish
/// goes in while it is, then `old` and `destination` are killed, the
/// withholding and the cut are healed, and the two come back. Under
/// `Survivor`, `short` is cut off again until a leader is named, which must
/// not be `short`.
///
/// Throughout, any broker that leads holds every acknowledged record once,
/// and no group stops. The two killed brokers rejoin and the shard ends at
/// three voters, each holding every acknowledged record.
async fn kill_inside_the_voter_change(reached: Reached) {
    let converged_within = Duration::from_secs(180);
    let mut cluster = Cluster::start(ClusterConfig {
        nodes: 5,
        ..raft_cluster()
    })
    .await
    .expect("start cluster");
    allow_follower_reads(&cluster).await;
    let (old, followers, _) = stored_set(&cluster).await;
    let mut members = followers.clone();
    members.push(old.clone());
    voters_become(&cluster, &members, converged_within).await;
    let (kept, short) = (followers[0].clone(), followers[1].clone());
    let destination = cluster
        .node_ids()
        .into_iter()
        .find(|node| !members.contains(node))
        .expect("a broker outside the set");

    let mut sent = Sent::default();
    publish_tried(&cluster, &old, "before", &mut sent).await;
    cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(60))
        .await
        .expect("every member holds it");
    // No broker reaches `short` from here on. Its own requests still go, so
    // it can stand for election with its short log.
    cut_off(&cluster, &short).await;
    for i in 0..10 {
        publish_tried(&cluster, &old, &format!("acknowledged-{i}"), &mut sent).await;
    }

    let (withheld, delivered) = match reached {
        Reached::Destination => (kept.clone(), destination.clone()),
        Reached::Survivor => (destination.clone(), kept.clone()),
    };
    cluster
        .inject(&Fault::WithholdVoter {
            to: withheld.clone(),
            voter: destination.clone(),
        })
        .await
        .expect("withhold the grown voter set");
    let watched = [old.clone(), kept.clone(), destination.clone()];
    let changed_before = membership_changes(&cluster, &watched).await;
    let step = cluster
        .start_move(STREAM, 0, &destination)
        .await
        .expect("a move outside the set is taken");
    assert_eq!(step, "raft_replace");
    let window = felix_cluster::wait::until(
        Duration::from_secs(120),
        "the leader to write the grown set, deliver it once and withhold it once",
        || async {
            sent_to(
                &cluster,
                &old,
                "felix_broker_raft_fault_withheld_total",
                &withheld,
            )
            .await
                > 0.0
                && sent_to(
                    &cluster,
                    &old,
                    "felix_broker_raft_fault_change_delivered_total",
                    &delivered,
                )
                .await
                    > 0.0
        },
    )
    .await;
    if let Err(err) = window {
        panic!(
            "{err:#}; the stored set is {:?}",
            stored_set(&cluster).await
        );
    }
    publish_in_window(&cluster, &old, b"in-the-window", &mut sent).await;
    assert_eq!(
        membership_changes(&cluster, &watched).await,
        changed_before,
        "the grown set committed, so the window was never open"
    );

    cluster.kill_node(&old).expect("kill the old leader");
    cluster
        .kill_node(&destination)
        .expect("kill the destination");
    cluster.heal_all().await.expect("heal");

    let survivors = [kept.clone(), short.clone()];
    let led = leader_within(&cluster, &survivors, Duration::from_secs(30)).await;
    match reached {
        // Under the old set the two survivors are a majority, and `short`
        // cannot win `kept`'s vote with its shorter log.
        Reached::Destination => {
            assert_eq!(
                led.as_deref(),
                Some(kept.as_str()),
                "the survivor holding the log leads"
            );
            assert_holds_acknowledged(&cluster, &kept, &sent).await;
        }
        // `kept` counts four voters and two are down; `short` still needs
        // `kept`'s vote. A leader here was elected by a minority.
        Reached::Survivor => assert_eq!(led, None, "a survivor led without a majority"),
    }
    // `short` is missing records only until a leader replicates to it. Under
    // `Destination`, `kept` already has, so `short` may now win fairly. Under
    // `Survivor` no one has led since the cut; cutting it off again keeps its
    // Raft log where the cut left it until the leader below is named.
    if reached == Reached::Survivor {
        cut_off(&cluster, &short).await;
    }

    cluster
        .restart_node(&destination)
        .await
        .expect("restart the destination");
    cluster
        .restart_node(&old)
        .await
        .expect("restart the old leader");
    let everyone = [
        kept.clone(),
        short.clone(),
        destination.clone(),
        old.clone(),
    ];
    let first = leader_among(&cluster, &everyone).await;
    // The move goes on once both are back, so `first` can lose its seat
    // before the replay below opens on it.
    let leader = assert_leader_holds_acknowledged(&cluster, &everyone, &sent).await;
    if reached == Reached::Survivor {
        // Still cut off, so neither of them can be `short`.
        for leader in [&first, &leader] {
            assert_ne!(*leader, short, "the follower missing records leads");
        }
    }
    cluster.heal_all().await.expect("heal the cut");

    // The move may finish, or be given up while the destination was down;
    // either way it settles at three voters, both survivors among them.
    let settled = felix_cluster::wait::until_some(
        converged_within,
        "the group to settle at three voters",
        || async {
            let (_, _, voters) = stored_set(&cluster).await;
            (voters.len() == 3 && voters.contains(&kept) && voters.contains(&short))
                .then_some(voters)
        },
    )
    .await;
    let voters = match settled {
        Ok(voters) => voters,
        Err(err) => panic!(
            "{err:#}; the stored set is {:?}",
            stored_set(&cluster).await
        ),
    };
    // Each killed broker serves again: a publish through it is acknowledged.
    publish_tried(&cluster, &old, "after-old", &mut sent).await;
    publish_tried(&cluster, &destination, "after-destination", &mut sent).await;
    for node in &voters {
        assert_holds_acknowledged(&cluster, node, &sent).await;
    }
    for node in cluster.node_ids() {
        let stopped = metric(
            &cluster,
            &node,
            "felix_broker_raft_shards_stopped_on_storage_error",
        )
        .await;
        assert_eq!(stopped, 0.0, "{node} stopped a group");
    }
    cluster.shutdown().await;
}

/// **Killing the old leader and the destination while only the destination
/// holds the grown voter set.** The survivor that holds the log leads under
/// the old set, with every acknowledged record, and both brokers rejoin.
#[tokio::test]
#[serial_test::serial]
async fn kills_inside_a_voter_change_only_the_destination_holds() {
    if !opted_in() {
        return;
    }
    kill_inside_the_voter_change(Reached::Destination).await;
}

/// **Killing the old leader and the destination while a survivor holds the
/// grown voter set.** No one leads until a killed broker is back, the
/// follower missing records never does, and both brokers rejoin.
#[tokio::test]
#[serial_test::serial]
async fn kills_inside_a_voter_change_a_survivor_holds() {
    if !opted_in() {
        return;
    }
    kill_inside_the_voter_change(Reached::Survivor).await;
}
