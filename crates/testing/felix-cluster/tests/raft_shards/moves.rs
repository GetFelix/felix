//! Raft moves whose destination is dead or cut off, at three copies.
//!
//! The Raft half of the hybrid planned-move tests that were never run on
//! Raft: a destination that dies mid-move, and one that is live but
//! unreachable while it is still a learner.

use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, Fault};

use super::{
    STREAM, Sent, copies, four_broker_raft_cluster, opted_in, publish_tried, raft_cluster,
    replay_holding, stored_set, voters_become,
};

/// Every member in `members` holds each acknowledged record once, and no
/// record answered as unproven or refused broke its promise.
async fn assert_each_holds(cluster: &Cluster, members: &[String], acked: &[Vec<u8>], sent: &Sent) {
    for node in members {
        let held = replay_holding(cluster, node, acked).await;
        for payload in acked {
            assert_eq!(
                copies(&held, payload),
                1,
                "{node} must hold {:?} once",
                String::from_utf8_lossy(payload)
            );
        }
        if let Err(wrong) = sent.check(node, &held) {
            panic!("{wrong}");
        }
    }
}

/// **An RF 3 leader move whose destination dies is undone, and nothing
/// acknowledged is lost.** The destination is killed before the move is
/// taken, so it never votes. Writes keep being acknowledged while placement
/// steps, and once the control plane sees the destination down the set is
/// the three original brokers again, each holding every acknowledged record.
/// The RF 1 version is `a_single_copy_raft_move_to_a_dead_broker_returns_to_the_old_one`.
#[tokio::test]
#[serial_test::serial]
async fn a_raft_leader_move_to_a_dead_broker_leaves_the_set_as_it_was() {
    if !opted_in() {
        return;
    }
    let converged_within = Duration::from_secs(180);
    let mut cluster = Cluster::start(four_broker_raft_cluster())
        .await
        .expect("start cluster");
    let (old, followers, _) = stored_set(&cluster).await;
    let mut members = followers.clone();
    members.push(old.clone());
    voters_become(&cluster, &members, converged_within).await;
    let destination = cluster
        .node_ids()
        .into_iter()
        .find(|node| !members.contains(node))
        .expect("a broker outside the set");

    let mut sent = Sent::default();
    let mut acked = Vec::new();
    for n in 0..5 {
        let (_, payload) =
            publish_tried(&cluster, &followers[0], &format!("before-{n}"), &mut sent).await;
        acked.push(payload);
    }
    // Killed first so it cannot vote before it dies. The control plane still
    // counts it live until its heartbeats lapse, so the move is taken.
    cluster
        .kill_node(&destination)
        .expect("kill the destination");
    let step = cluster
        .start_move(STREAM, 0, &destination)
        .await
        .expect("the move is taken before the destination is seen down");
    assert_eq!(step, "raft_replace");

    // The move writes the destination into the stored set (as leader, with
    // the swapped-out member's seat). Seeing it there proves a revert below
    // is placement undoing the move, not a move that never took hold.
    let named = |(leader, replicas, _): &(String, Vec<String>, Vec<String>)| {
        *leader == destination || replicas.contains(&destination)
    };
    let mut placed = named(&stored_set(&cluster).await);

    // Placement steps and writes land throughout, so a set that stalls on a
    // dead learner shows up as a refused or unacknowledged write.
    for n in 0..10 {
        let (_, payload) =
            publish_tried(&cluster, &followers[0], &format!("during-{n}"), &mut sent).await;
        acked.push(payload);
        cluster.place_shards().await;
        placed |= named(&stored_set(&cluster).await);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(
        placed,
        "the move never reached placement: the stored set never named {destination}, \
         so the revert below would prove nothing; stored {:?}",
        stored_set(&cluster).await
    );
    let settled = felix_cluster::wait::until(
        converged_within,
        "the set to be the original three again",
        || async {
            cluster.place_shards().await;
            let (leader, mut replicas, _) = stored_set(&cluster).await;
            replicas.push(leader);
            replicas.sort();
            let mut want = members.clone();
            want.sort();
            replicas == want
        },
    )
    .await;
    if let Err(err) = settled {
        panic!(
            "the set never returned to {members:?}: {err:#}; stored {:?}",
            stored_set(&cluster).await
        );
    }
    voters_become(&cluster, &members, converged_within).await;
    for n in 0..5 {
        let (_, payload) =
            publish_tried(&cluster, &followers[0], &format!("after-{n}"), &mut sent).await;
        acked.push(payload);
    }
    assert_each_holds(&cluster, &members, &acked, &sent).await;
    cluster.shutdown().await;
}

/// **A destination that is live but cut off while still a learner does not
/// hold up writes, and the move finishes once it is reachable.** Every other
/// broker refuses the destination before the move is taken, so it can never
/// catch up. Writes through a follower keep being acknowledged. After the cut
/// is healed the destination becomes a voter, and it holds every record
/// acknowledged meanwhile. Raft has no move timeout, so this does not assert
/// that an unreachable learner is given up on.
#[tokio::test]
#[serial_test::serial]
async fn a_raft_move_to_a_cut_off_learner_does_not_hold_up_writes() {
    if !opted_in() {
        return;
    }
    let converged_within = Duration::from_secs(180);
    let cluster = Cluster::start(four_broker_raft_cluster())
        .await
        .expect("start cluster");
    let (old, followers, _) = stored_set(&cluster).await;
    let mut members = followers.clone();
    members.push(old.clone());
    voters_become(&cluster, &members, converged_within).await;
    let destination = cluster
        .node_ids()
        .into_iter()
        .find(|node| !members.contains(node))
        .expect("a broker outside the set");

    let mut sent = Sent::default();
    let mut acked = Vec::new();
    for n in 0..5 {
        let (_, payload) =
            publish_tried(&cluster, &followers[0], &format!("before-{n}"), &mut sent).await;
        acked.push(payload);
    }
    // Neither side reaches the other, but the destination stays registered
    // and alive, so the control plane takes the move.
    for node in &members {
        cluster
            .inject(&Fault::Refuse {
                node: node.clone(),
                peers: vec![destination.clone()],
            })
            .await
            .expect("cut the destination off");
    }
    cluster
        .inject(&Fault::Refuse {
            node: destination.clone(),
            peers: members.clone(),
        })
        .await
        .expect("cut the destination off from its side");
    let step = cluster
        .start_move(STREAM, 0, &destination)
        .await
        .expect("a move to a live broker is taken");
    assert_eq!(step, "raft_replace");

    for n in 0..10 {
        let (_, payload) =
            publish_tried(&cluster, &followers[0], &format!("cut-off-{n}"), &mut sent).await;
        acked.push(payload);
        cluster.place_shards().await;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    cluster.heal_all().await.expect("heal");
    let mut want = followers.clone();
    want.push(destination.clone());
    let finished = felix_cluster::wait::until(
        converged_within,
        "the move to finish once the destination is reachable",
        || async {
            cluster.place_shards().await;
            stored_set(&cluster).await.2 == {
                let mut sorted = want.clone();
                sorted.sort();
                sorted
            }
        },
    )
    .await;
    if let Err(err) = finished {
        panic!(
            "the move never finished after the heal: {err:#}; stored {:?}",
            stored_set(&cluster).await
        );
    }
    for n in 0..5 {
        let (_, payload) =
            publish_tried(&cluster, &followers[0], &format!("after-{n}"), &mut sent).await;
        acked.push(payload);
    }
    assert_each_holds(&cluster, &want, &acked, &sent).await;
    cluster.shutdown().await;
}

/// **Once a move outside the set finishes, the brokers left outside it send
/// clients to the new leader.** Those are the broker the move took the seat
/// from and one that never held a copy. The voters the move ended on are
/// stored without a change in the assignment feed, so a broker that did not
/// look again would name a voter of the old set for good, up or not (#3992).
#[tokio::test]
#[serial_test::serial]
async fn brokers_outside_the_set_name_the_leader_a_raft_move_brought_in() {
    if !opted_in() {
        return;
    }
    let converged_within = Duration::from_secs(180);
    let cluster = Cluster::start(ClusterConfig {
        nodes: 5,
        ..raft_cluster()
    })
    .await
    .expect("start cluster");
    let (old, followers, _) = stored_set(&cluster).await;
    let mut members = followers.clone();
    members.push(old.clone());
    voters_become(&cluster, &members, converged_within).await;
    let mut outside = cluster
        .node_ids()
        .into_iter()
        .filter(|node| !members.contains(node));
    let destination = outside.next().expect("a broker outside the set");
    let spare = outside.next().expect("a second broker outside the set");

    let step = cluster
        .start_move(STREAM, 0, &destination)
        .await
        .expect("a move outside the set is taken");
    assert_eq!(step, "raft_replace");
    let mut moved = followers.clone();
    moved.push(destination.clone());
    voters_become(&cluster, &moved, converged_within).await;

    // Past the longest wait between two re-reads of the assignments.
    let told_within = Duration::from_secs(60);
    for node in [&old, &spare] {
        let last = std::cell::RefCell::new(None);
        let told = felix_cluster::wait::until(
            told_within,
            "a broker outside the set to name the new leader",
            || async {
                let named = match cluster.replay_on(node, STREAM).await {
                    Ok(_) => Err("served the replay itself".to_string()),
                    Err(err) => err
                        .downcast_ref::<felix_client::NotLeaderError>()
                        .map(|redirect| redirect.node_id.clone())
                        .ok_or_else(|| format!("{err:#}")),
                };
                let right = named.as_ref() == Ok(&destination);
                *last.borrow_mut() = Some(named);
                right
            },
        )
        .await;
        if let Err(err) = told {
            panic!(
                "{node}, outside {moved:?}: {err:#}; it last answered {:?}",
                last.borrow()
            );
        }
    }
    cluster.shutdown().await;
}

/// **A client that enters through a broker outside the set is served after
/// the old voter that broker used to name goes down (#3992).** The refusal
/// for a broker that is down keeps the client where it entered, so before the
/// fix it never reached the shard, which had a leader and a majority all along.
#[tokio::test]
#[serial_test::serial]
async fn a_client_entering_outside_the_moved_set_is_served_with_an_old_voter_down() {
    if !opted_in() {
        return;
    }
    let converged_within = Duration::from_secs(180);
    let mut cluster = Cluster::start(ClusterConfig {
        nodes: 5,
        ..raft_cluster()
    })
    .await
    .expect("start cluster");
    let (old, mut followers, _) = stored_set(&cluster).await;
    let mut members = followers.clone();
    members.push(old.clone());
    voters_become(&cluster, &members, converged_within).await;
    let mut outside = cluster
        .node_ids()
        .into_iter()
        .filter(|node| !members.contains(node));
    let destination = outside.next().expect("a broker outside the set");
    let spare = outside.next().expect("a second broker outside the set");
    let before = b"before the move".to_vec();
    publish_until_acked(&cluster, &old, &before).await;

    let step = cluster
        .start_move(STREAM, 0, &destination)
        .await
        .expect("a move outside the set is taken");
    assert_eq!(step, "raft_replace");
    let mut moved = followers.clone();
    moved.push(destination.clone());
    voters_become(&cluster, &moved, converged_within).await;
    // A repair of the set would be a change in the feed, and would bring the
    // new voters to every broker by itself.
    cluster.pause_placement().await.expect("pause placement");

    // The lowest old voter is the one `old` names from the set it held.
    followers.sort();
    let named = followers[0].clone();
    cluster.stop_node(&named).await.expect("stop an old voter");

    for entry in [&old, &spare] {
        let after = format!("after, through {entry}").into_bytes();
        publish_until_acked(&cluster, entry, &after).await;
        replays_through(&cluster, entry, &[before.clone(), after]).await;
    }
    cluster.shutdown().await;
}

/// Publishes `payload` through `entry` until it is acknowledged.
async fn publish_until_acked(cluster: &Cluster, entry: &str, payload: &[u8]) {
    let last = std::cell::RefCell::new(None);
    let acked = felix_cluster::wait::until(
        Duration::from_secs(60),
        "a publish to be acknowledged",
        || async {
            let sent = cluster.publish_via(entry, STREAM, payload.to_vec()).await;
            let ok = sent.is_ok();
            *last.borrow_mut() = sent.err();
            ok
        },
    )
    .await;
    if let Err(err) = acked {
        panic!("publish through {entry}: {err:#}; last {:?}", last.borrow());
    }
}

/// One cluster client that knows only `entry` replays the stream until it has
/// seen all of `owed`.
async fn replays_through(cluster: &Cluster, entry: &str, owed: &[Vec<u8>]) {
    let addr = cluster.node(entry).expect("entry broker").client_addr;
    let client = felix_cluster::client::connect_cluster(
        &[addr],
        &cluster.tenant_id,
        &cluster.client_token(),
    )
    .await
    .expect("connect through the entry broker");
    let client = std::sync::Arc::new(client);
    let deadline =
        tokio::time::Instant::now() + felix_cluster::wait::budget(Duration::from_secs(60));
    let mut last = String::from("nothing yet");
    while tokio::time::Instant::now() < deadline {
        let mut missing = owed.to_vec();
        match client
            .subscribe_from(
                &cluster.tenant_id,
                &cluster.namespace,
                STREAM,
                Some(felix_client::StartPosition::Earliest),
            )
            .await
        {
            Err(err) => last = format!("{err:#}"),
            Ok(mut subscription) => {
                while !missing.is_empty() {
                    match tokio::time::timeout(Duration::from_secs(5), subscription.next_event())
                        .await
                    {
                        Ok(Ok(Some(event))) => missing.retain(|owed| owed[..] != event.payload[..]),
                        Ok(Ok(None)) => {
                            last = format!("ended with {} records missing", missing.len());
                            break;
                        }
                        Ok(Err(err)) => {
                            last = format!("{} records missing: {err:#}", missing.len());
                            break;
                        }
                        Err(_) => {
                            last = format!("quiet with {} records missing", missing.len());
                            break;
                        }
                    }
                }
                if missing.is_empty() {
                    return;
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    panic!("a client entering at {entry} was never served: {last}");
}
