//! No follower is halted: one behind the leader's purged log is sent the
//! leader's purge snapshot and counts again once it holds the log.
//!
//! Run with `cargo test -p felix-cluster --test failures halted::`.
use std::time::Duration;

use felix_client::{CursorErrorReason, SubscribeCursorError};
use felix_cluster::{Cluster, ClusterConfig, StreamSpec};
use serial_test::serial;

const STREAM: &str = "orders";

/// Four brokers and an RF 3 `Quorum` stream, with small segments and a tight
/// size bound so retention trims a leader's log within a few hundred records,
/// and no rebuilds, so a follower that needs one stays halted.
async fn start() -> Cluster {
    let env = |key: &str, value: &str| (key.to_string(), value.to_string());
    Cluster::start(ClusterConfig {
        nodes: 4,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3)],
        broker_env: vec![
            env("FELIX_DURABLE_SEGMENT_BYTES", "4096"),
            env("FELIX_DURABLE_RETENTION_BYTES", "8192"),
            env("FELIX_DURABLE_RETENTION_INTERVAL_SECONDS", "1"),
            env("FELIX_REPLICATION_REBUILD_MAX_CONCURRENT", "0"),
        ],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster")
}

/// Bytes of segment files under `node`'s storage.
fn segment_bytes(cluster: &Cluster, node: &str) -> u64 {
    fn walk(dir: &std::path::Path) -> u64 {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        entries
            .filter_map(Result::ok)
            .map(|entry| {
                let path = entry.path();
                match entry.file_type() {
                    Ok(kind) if kind.is_dir() => walk(&path),
                    Ok(_) if path.extension().is_some_and(|ext| ext == "log") => {
                        entry.metadata().map_or(0, |meta| meta.len())
                    }
                    _ => 0,
                }
            })
            .sum()
    }
    walk(&cluster.node(node).expect("node").storage_dir())
}

/// The oldest offset `node` serves a read from, by the refusal of a read
/// at offset 0. `None` while it still serves offset 0 or cannot be asked.
async fn floor_on(cluster: &Cluster, node: &str) -> Option<u64> {
    let connection = cluster.client_on(node).await.ok()?;
    let read = connection
        .read(
            &cluster.tenant_id,
            &cluster.namespace,
            STREAM,
            0,
            0,
            None,
            1,
        )
        .await;
    let refused = read.err()?;
    let cursor = refused.downcast_ref::<SubscribeCursorError>()?;
    (cursor.reason == CursorErrorReason::TooOld).then_some(cursor.available)
}

/// **A follower behind the leader's purge catches up.** broker-F stops while
/// the leader writes far past the retention bound, and the leader trims and
/// purges its log past what F holds, so F cannot be caught up from entries.
/// When F is back it installs the leader's purge snapshot instead of sitting
/// a copy short: it holds the leader's log, and with the other follower down
/// the leader and F are the majority that acknowledges.
#[serial]
#[tokio::test]
async fn a_follower_behind_the_purge_catches_up() {
    let mut cluster = start().await;
    let leader = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("a serving leader");
    let mut last_early = 0;
    for i in 0..5 {
        last_early = cluster
            .publish_via_at(&leader, STREAM, format!("early-{i}").into_bytes())
            .await
            .expect("publish while whole")
            .expect("a durable publish reports its offset");
    }
    let leader = cluster
        .wait_for_every_member_level(STREAM, Duration::from_secs(30))
        .await
        .expect("every member holds the early records");
    // Four brokers: the spare runs no member of the group.
    let mut followers = Vec::new();
    for id in cluster.node_ids() {
        if id != leader && cluster.raft_member(&id, STREAM).await.is_some() {
            followers.push(id);
        }
    }
    assert_eq!(followers.len(), 2, "two followers: {followers:?}");
    let (behind, kept) = (followers[0].clone(), followers[1].clone());
    let held = cluster
        .raft_member(&behind, STREAM)
        .await
        .and_then(|raft| raft.last_index)
        .expect("the follower's last index");

    cluster.stop_node(&behind).await.expect("stop a follower");
    let filler = "x".repeat(400);
    for i in 0..200 {
        cluster
            .publish_via(&leader, STREAM, format!("{i}-{filler}").into_bytes())
            .await
            .unwrap_or_else(|err| panic!("publish {i} with a follower down: {err:#}"));
    }
    // The hazard: the leader serves nothing at or below what the stopped
    // follower holds, and its purge freed the segments that held it, so the
    // entries the follower needs next are gone from the leader's log.
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "the leader to trim past the stopped follower",
        || async {
            floor_on(&cluster, &leader)
                .await
                .is_some_and(|floor| floor > last_early)
        },
    )
    .await
    .expect("the leader's floor passes the follower's last record");
    // 200 publishes of over 400 bytes; the 8 KiB bound, the segment the purge
    // point falls in, the open one and a margin for the other logs are kept.
    let kept_bytes = 8192 + 4 * 4096 + 16 * 1024;
    felix_cluster::wait::until(Duration::from_secs(60), "the leader's purge", || {
        let bytes = segment_bytes(&cluster, &leader);
        async move { bytes <= kept_bytes }
    })
    .await
    .unwrap_or_else(|err| {
        panic!(
            "{leader} holds {} bytes of segments: {err:#}",
            segment_bytes(&cluster, &leader)
        )
    });

    cluster.restart_node(&behind).await.expect("restart");
    let tail = cluster
        .raft_member(&leader, STREAM)
        .await
        .and_then(|raft| raft.last_index)
        .expect("the leader's last index");
    assert!(tail > held, "the leader wrote past {held}: {tail}");
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "the restarted follower to hold the leader's log",
        || async {
            cluster
                .raft_member(&behind, STREAM)
                .await
                .and_then(|raft| raft.last_index)
                .is_some_and(|index| index >= tail)
        },
    )
    .await
    .expect("the follower catches up past the purge");

    cluster
        .stop_node(&kept)
        .await
        .expect("stop the other follower");
    felix_cluster::wait::until(
        Duration::from_secs(60),
        "an acknowledgement counting the caught-up follower",
        || async {
            let Ok(serving) = cluster.serving_leader(STREAM, Duration::from_secs(5)).await else {
                return false;
            };
            cluster
                .publish_via(&serving, STREAM, b"counted".to_vec())
                .await
                .is_ok()
        },
    )
    .await
    .expect("the caught-up follower counts in a majority");
    cluster.shutdown().await;
}
