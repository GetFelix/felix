//! Disk faults on the write path: a broker whose segment writes fail with
//! `ENOSPC` or `EIO`.
//!
//! A failed write is not a failed fsync. The writer rewinds the segment to
//! its last good byte and hands the offsets back, so nothing of the refused
//! batch stays on disk and the log goes on taking appends once the disk
//! does. A failed fsync stops the log for good (see `fsync.rs`), because the
//! kernel may already have dropped the pages.
//!
//! On Raft a refused write does not refuse the entry: openraft already holds
//! it, so the log holds the append until the disk takes it, and the member
//! answers nobody meanwhile. Its proposer is refused with an unknown outcome
//! and the entry may land once the disk is healed. The safety properties are
//! the same: nothing refused is acknowledged, a refusing member is no part of
//! a majority, the log goes on after healing, and no debris stays on disk.
//!
//! Run with `cargo test -p felix-cluster --test failures writes::`.
use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig, Fault, StreamSpec, WriteFault, scenarios};
use felix_wire::{ErrorCode, RetryClass};
use serial_test::serial;

const STREAM: &str = "orders";

/// As in `fsync.rs`: acknowledge only after the commit, or a `Leader`
/// publish is acknowledged before its write is even tried.
fn on_commit(streams: Vec<StreamSpec>) -> ClusterConfig {
    ClusterConfig {
        nodes: 3,
        streams,
        broker_env: vec![
            (
                "FELIX_DURABLE_FSYNC_MODE".to_string(),
                "on_commit".to_string(),
            ),
            ("FELIX_ACK_ON_COMMIT".to_string(), "true".to_string()),
            (
                "FELIX_PUBLISH_QUORUM_TIMEOUT_MS".to_string(),
                "1500".to_string(),
            ),
        ],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    }
}

/// Publish through `node` and expect a refusal typed `code` and `retry`. On
/// Raft any refusal that leaves the outcome unknown or names another leader,
/// since the entry may still land, or a plain retry from a core still held on
/// an earlier append, which proposed nothing.
async fn expect_refused(
    cluster: &Cluster,
    node: &str,
    payload: &str,
    code: ErrorCode,
    retry: RetryClass,
) {
    let err = cluster
        .publish_via(node, STREAM, payload.as_bytes().to_vec())
        .await
        .expect_err("a publish was acknowledged although the write behind it failed");
    // Not formatted: it came over TLS, and the code is what a client acts on.
    let typed = scenarios::broker_error(&err).expect("the refusal had no code");
    if felix_cluster::suite_runs_on_raft() {
        assert!(
            matches!(
                typed.retry,
                RetryClass::OutcomeUnknown | RetryClass::Redirect
            ) || (typed.code == ErrorCode::ShardUnavailable && typed.retry == RetryClass::Retry),
            "refusal of {payload}: {typed:?}"
        );
        return;
    }
    assert_eq!(typed.code, code, "refusal of {payload}");
    assert_eq!(typed.retry, retry, "refusal of {payload}");
}

/// Publish through `node`, retrying for a while: a healed follower may need
/// a moment before it counts again.
async fn publish_eventually(cluster: &Cluster, node: &str, payload: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match cluster
            .publish_via(node, STREAM, payload.as_bytes().to_vec())
            .await
        {
            Ok(()) => return,
            Err(err) if tokio::time::Instant::now() > deadline => {
                panic!("{payload} was never acknowledged after healing: {err:#}")
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
        }
    }
}

/// Check a replay against what was acknowledged: exactly `acked`, in order,
/// once each. On Raft a refused payload may also be there, once at most.
fn assert_holds(held: &[String], acked: &[&str], refused: &[&str]) {
    if !felix_cluster::suite_runs_on_raft() {
        assert_eq!(held, acked);
        return;
    }
    let kept: Vec<&str> = held
        .iter()
        .map(String::as_str)
        .filter(|payload| !refused.contains(payload))
        .collect();
    assert_eq!(kept, acked, "the acknowledged records, in order: {held:?}");
    for payload in refused {
        assert!(
            held.iter().filter(|held| held == payload).count() <= 1,
            "{payload} landed twice: {held:?}"
        );
    }
}

/// The node a publish goes through after healing: on Raft, whoever leads
/// now, since a held append stops the old leader's heartbeats.
async fn leader_after_healing(cluster: &Cluster, before: &str) -> String {
    if !felix_cluster::suite_runs_on_raft() {
        return before.to_string();
    }
    cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("serving leader after healing")
}

/// Every payload `node` replays from the start of the stream, less the
/// probes the harness publishes while it waits for the stream to be served.
async fn replay(cluster: &Cluster, node: &str) -> Vec<String> {
    // Retried: a restarted broker serves the shard only once it is placed
    // back on it.
    let held = cluster
        .whole_replay_on(
            node,
            STREAM,
            Duration::from_secs(2),
            Duration::from_secs(30),
        )
        .await
        .unwrap_or_else(|err| panic!("replay on {node}: {err:#}"));
    let mut held = felix_cluster::replay::payloads(&held);
    held.retain(|payload| payload != "harness-probe");
    held
}

/// **A full disk fails the publish as `overloaded`, and healing it loses
/// nothing and adds nothing.** Half the refused batch reaches the file before `ENOSPC`; the
/// writer cuts it off again, so after healing the log holds exactly what was
/// acknowledged and the next append lands where the refused one would have.
/// The restart makes the replay come from the segment on disk, which
/// recovery would refuse to open with the debris still in it.
#[serial]
#[tokio::test]
async fn a_full_disk_fails_the_publish_and_leaves_no_trace() {
    let mut cluster = Cluster::start(on_commit(vec![StreamSpec::new(STREAM, 1)]))
        .await
        .expect("start");
    let owner = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("serving leader");
    cluster
        .publish_via(&owner, STREAM, b"before".to_vec())
        .await
        .expect("publish with room on the disk");

    let fault = Fault::Write {
        node: owner.clone(),
        fault: WriteFault::NoSpace,
    };
    cluster.inject(&fault).await.expect("inject");
    expect_refused(
        &cluster,
        &owner,
        "disk-full-1",
        ErrorCode::Overloaded,
        RetryClass::RetryAfter,
    )
    .await;
    expect_refused(
        &cluster,
        &owner,
        "disk-full-2",
        ErrorCode::Overloaded,
        RetryClass::RetryAfter,
    )
    .await;

    cluster.heal(&fault).await.expect("heal");
    // On Raft a refused write is held and retried with a backoff, so the
    // first publish after the heal may be told to retry while it lands.
    felix_cluster::wait::until(
        Duration::from_secs(15),
        "a healed disk takes appends again",
        || async {
            cluster
                .publish_via(&owner, STREAM, b"after".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("a failed write does not stop the log, so a healed disk takes appends again");
    let refused = ["disk-full-1", "disk-full-2"];
    let held = replay(&cluster, &owner).await;
    assert_holds(&held, &["before", "after"], &refused);

    cluster.stop_node(&owner).await.expect("stop the owner");
    cluster
        .restart_node(&owner)
        .await
        .expect("restart the owner");
    cluster.place_shards().await;
    // Read from the segment on disk, which recovery refuses to open with
    // debris in it, and the same as before the restart.
    assert_eq!(replay(&cluster, &owner).await, held);
    cluster.shutdown().await;
}

/// **One refused write costs one publish.** Unlike a failed fsync, a failed
/// write proves nothing about records already written, so the log carries
/// on as soon as the disk does.
#[serial]
#[tokio::test]
async fn a_single_failed_write_does_not_stop_the_log() {
    let cluster = Cluster::start(on_commit(vec![StreamSpec::new(STREAM, 1)]))
        .await
        .expect("start");
    let owner = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("serving leader");
    cluster
        .publish_via(&owner, STREAM, b"before".to_vec())
        .await
        .expect("publish on a healthy disk");

    let fault = Fault::Write {
        node: owner.clone(),
        fault: WriteFault::SegmentIoOnce,
    };
    cluster.inject(&fault).await.expect("inject");
    // The only log on `owner` taking writes is this one, so the failure is
    // this publish's. Aimed at segment appends: a mark write taking it
    // instead stops the member, which the next test covers. On Raft the held append is retried and lands, so the
    // publish may be acknowledged, and is then in the log like any other.
    let mut acked = vec!["before"];
    if felix_cluster::suite_runs_on_raft() {
        match cluster
            .publish_via(&owner, STREAM, b"refused".to_vec())
            .await
        {
            Ok(()) => acked.push("refused"),
            Err(err) => {
                let typed = scenarios::broker_error(&err).expect("the refusal had no code");
                assert_eq!(typed.retry, RetryClass::OutcomeUnknown, "{typed:?}");
            }
        }
    } else {
        expect_refused(
            &cluster,
            &owner,
            "refused",
            ErrorCode::Storage,
            RetryClass::OutcomeUnknown,
        )
        .await;
    }
    cluster
        .publish_via(&owner, STREAM, b"after".to_vec())
        .await
        .expect("the write after a one-off failure is acknowledged");
    // An acknowledged "refused" is held like any record, so it must not
    // also be filtered out as a refusal.
    let refused: &[&str] = if acked.contains(&"refused") {
        &[]
    } else {
        &["refused"]
    };
    acked.push("after");
    assert_holds(&replay(&cluster, &owner).await, &acked, refused);
    cluster.shutdown().await;
}

/// **A one-off failed mark write stops the member only until it reopens.**
/// After a failed mark write nothing on disk is trusted, so every member on
/// the root stops. The next feed pass rewrites the mark file from the marks
/// last synced and opens the member again from disk, with no heal, and
/// publishes are acknowledged again within seconds, with nothing
/// acknowledged lost.
#[serial]
#[tokio::test]
async fn a_single_failed_mark_write_stops_the_member_until_it_reopens() {
    if !felix_cluster::suite_runs_on_raft() {
        return;
    }
    const STOPPED: &str = "a Raft member stopped on a storage error";
    let cluster = Cluster::start(on_commit(vec![StreamSpec::new(STREAM, 1)]))
        .await
        .expect("start");
    let owner = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("serving leader");
    cluster
        .publish_via(&owner, STREAM, b"before".to_vec())
        .await
        .expect("publish on a healthy disk");
    let log_path = cluster
        .node(&owner)
        .expect("owner")
        .data_dir
        .join("broker.log");
    let stops = || {
        std::fs::read_to_string(&log_path)
            .unwrap_or_default()
            .matches(STOPPED)
            .count()
    };
    assert_eq!(stops(), 0, "a member stopped before the fault");

    cluster
        .inject(&Fault::Write {
            node: owner.clone(),
            fault: WriteFault::MarkIoOnce,
        })
        .await
        .expect("inject");
    // Each publish moves the log's position, which a later mark write
    // records, and that write takes the failure.
    let mut acked = vec!["before".to_string()];
    let mut unsure = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    for n in 0.. {
        if stops() > 0 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no mark write failed"
        );
        let payload = format!("during-{n}");
        match cluster
            .publish_via(&owner, STREAM, payload.clone().into_bytes())
            .await
        {
            Ok(()) => acked.push(payload),
            Err(err) => {
                let typed = scenarios::broker_error(&err).expect("the refusal had no code");
                assert!(
                    matches!(typed.retry, RetryClass::Retry | RetryClass::OutcomeUnknown),
                    "{typed:?}"
                );
                unsure.push(payload);
            }
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let mut attempt = 0;
    felix_cluster::wait::until(
        Duration::from_secs(20),
        "the member reopens and acknowledges a publish",
        || {
            attempt += 1;
            let payload = format!("after-{attempt}");
            let (cluster, owner) = (&cluster, &owner);
            async move {
                cluster
                    .publish_via(owner, STREAM, payload.into_bytes())
                    .await
                    .is_ok()
            }
        },
    )
    .await
    .expect("a member stopped by one failed mark write opens again and serves");
    assert_eq!(stops(), 1, "the member stopped once");
    // Every attempt before the last was refused, and may still land.
    unsure.extend((1..attempt).map(|n| format!("after-{n}")));
    acked.push(format!("after-{attempt}"));
    let acked: Vec<&str> = acked.iter().map(String::as_str).collect();
    let unsure: Vec<&str> = unsure.iter().map(String::as_str).collect();
    assert_holds(&replay(&cluster, &owner).await, &acked, &unsure);
    cluster.shutdown().await;
}

/// **A `Quorum` leader whose own write fails does not acknowledge.** The
/// batch never reached its log, so there was nothing to replicate, and after
/// healing the refused record appears nowhere.
#[serial]
#[tokio::test]
async fn a_quorum_leader_whose_write_fails_does_not_ack() {
    let cluster = Cluster::start(on_commit(vec![StreamSpec::quorum(STREAM, 1, 3)]))
        .await
        .expect("start");
    let leader = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("serving leader");
    cluster
        .publish_via(&leader, STREAM, b"before".to_vec())
        .await
        .expect("publish on healthy disks");

    let fault = Fault::Write {
        node: leader.clone(),
        fault: WriteFault::Io,
    };
    cluster.inject(&fault).await.expect("inject");
    expect_refused(
        &cluster,
        &leader,
        "leader-disk-bad",
        ErrorCode::Storage,
        RetryClass::OutcomeUnknown,
    )
    .await;

    cluster.heal(&fault).await.expect("heal");
    let leader = leader_after_healing(&cluster, &leader).await;
    publish_eventually(&cluster, &leader, "after").await;
    assert_holds(
        &replay(&cluster, &leader).await,
        &["before", "after"],
        &["leader-disk-bad"],
    );
    cluster.shutdown().await;
}

/// **A follower whose write fails is not part of the majority.** With one
/// follower refusing, the leader and the other follower still make two of
/// three. With both refusing, the leader holds the record alone and must not
/// acknowledge it.
#[serial]
#[tokio::test]
async fn a_follower_whose_write_fails_does_not_count_toward_the_majority() {
    let cluster = Cluster::start(on_commit(vec![StreamSpec::quorum(STREAM, 1, 3)]))
        .await
        .expect("start");
    let leader = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("serving leader");
    let followers: Vec<String> = cluster
        .node_ids()
        .into_iter()
        .filter(|id| *id != leader)
        .collect();
    cluster
        .publish_via(&leader, STREAM, b"before".to_vec())
        .await
        .expect("publish on healthy disks");

    let faults: Vec<Fault> = followers
        .iter()
        .map(|node| Fault::Write {
            node: node.clone(),
            fault: WriteFault::NoSpace,
        })
        .collect();
    cluster.inject(&faults[0]).await.expect("inject");
    cluster
        .publish_via(&leader, STREAM, b"one-follower-full".to_vec())
        .await
        .expect("the leader and the healthy follower are a majority");

    cluster.inject(&faults[1]).await.expect("inject");
    expect_refused(
        &cluster,
        &leader,
        "both-followers-full",
        ErrorCode::QuorumTimeout,
        RetryClass::OutcomeUnknown,
    )
    .await;

    for fault in &faults {
        cluster.heal(fault).await.expect("heal");
    }
    let leader = leader_after_healing(&cluster, &leader).await;
    publish_eventually(&cluster, &leader, "after").await;
    cluster.shutdown().await;
}
