//! A durable `Quorum` stream deleted and created again on a new cluster
//! starts empty on every replica, and replicates (#1447).
//!
//! Run with `cargo test -p felix-cluster --test failures recreate::`.
use std::time::Duration;

use felix_cluster::{Cluster, ClusterConfig};
use serial_test::serial;

const STREAM: &str = "recreated";

fn streams_url(cluster: &Cluster) -> String {
    format!(
        "{}/v1/tenants/{}/namespaces/{}/streams",
        cluster.control_plane_url(),
        cluster.tenant_id,
        cluster.namespace
    )
}

/// Create the stream: one shard, three copies, `Quorum`, durable. Answers its
/// incarnation.
async fn create(cluster: &Cluster) -> u64 {
    let response = reqwest::Client::new()
        .post(streams_url(cluster))
        .bearer_auth(cluster.admin_token())
        .json(&serde_json::json!({
            "tenant_id": cluster.tenant_id,
            "namespace": cluster.namespace,
            "stream": STREAM,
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
    let body: serde_json::Value = response.json().await.expect("create answer");
    assert!(status.is_success(), "create: {status} {body}");
    body["incarnation"].as_u64().unwrap_or(0)
}

async fn delete(cluster: &Cluster) {
    let response = reqwest::Client::new()
        .delete(format!("{}/{STREAM}", streams_url(cluster)))
        .bearer_auth(cluster.admin_token())
        .send()
        .await
        .expect("delete");
    assert!(
        response.status().is_success(),
        "delete: {}",
        response.status()
    );
}

/// One acked publish: the value, the offset the broker answered, and the
/// broker the client published through.
type Acks = Vec<(String, Option<u64>, String)>;

/// Publish `values` once the stream serves, stepping placement meanwhile.
/// Each ack is kept in `acks`.
async fn publish(cluster: &Cluster, values: &[&str], acks: &mut Acks) {
    for value in values {
        let acked = felix_cluster::wait::until_some(
            Duration::from_secs(30),
            &format!("{value} accepted"),
            || async {
                cluster.place_shards().await;
                for node in cluster.node_ids() {
                    if let Ok(offset) = cluster
                        .publish_acked_via(&node, STREAM, value.as_bytes().to_vec())
                        .await
                    {
                        return Some((offset, node));
                    }
                }
                None
            },
        )
        .await
        .expect("publish");
        acks.push((value.to_string(), acked.0, acked.1));
    }
}

/// A failure message's evidence for #3378: what every member says about the
/// new shard, and what each member's own replay holds. A record missing from
/// the serving leader's replay but held by another member is a replay race; one
/// held by none was lost after its ack.
async fn diagnose(cluster: &Cluster, acks: &Acks) -> String {
    let mut out = format!("acks (value, offset, entry broker): {acks:?}\n");
    for node in cluster.node_ids() {
        let addr = cluster.node(&node).expect("node").client_addr;
        let view = match felix_cluster::client::connect(
            addr,
            &cluster.tenant_id,
            &cluster.inspector_token(),
        )
        .await
        {
            Ok(client) => client
                .inspect_shard(
                    felix_client::ShardKind::Stream,
                    &cluster.tenant_id,
                    &cluster.namespace,
                    STREAM,
                    0,
                )
                .await
                .map(|v| {
                    format!(
                        "role={} phase={} serving={} generation={:?} tail={:?} committed={:?} accepted_generation={:?} raft={:?}",
                        v.role, v.phase, v.serving, v.generation, v.tail, v.committed,
                        v.accepted_generation, v.raft
                    )
                })
                .unwrap_or_else(|err| format!("inspect failed: {err:#}")),
            Err(err) => format!("connect failed: {err:#}"),
        };
        let replay = match cluster
            .whole_replay_on(
                &node,
                STREAM,
                Duration::from_secs(2),
                Duration::from_secs(10),
            )
            .await
        {
            Ok(events) => events
                .iter()
                .map(|e| {
                    format!(
                        "{:?}:{}(skip {})",
                        e.offset,
                        String::from_utf8_lossy(&e.payload),
                        e.skipped_before
                    )
                })
                .collect::<Vec<_>>()
                .join(", "),
            Err(err) => format!("replay failed: {err:#}"),
        };
        out.push_str(&format!("{node}: {view}\n    log: [{replay}]\n"));
    }
    out
}

/// Every follower holds the leader's tail, and none halted.
async fn every_copy_level(cluster: &Cluster) {
    // A Raft group reports nothing to the control plane; a leader with a
    // caught-up majority is the same state.
    cluster
        .wait_for_replication(STREAM, Duration::from_secs(30))
        .await
        .unwrap_or_else(|err| panic!("{err:#}"));
}

/// **A stream created again on a new cluster replicates from empty.** The
/// brokers register before any stream exists, so the cluster finalizes its
/// features, incarnations among them. A durable `Quorum` stream is written, deleted and created
/// again under its name. The new stream has an incarnation of its own, so
/// each broker opens new logs: every copy takes the new records, and none
/// halts on the deleted stream's.
#[serial]
#[tokio::test]
async fn a_recreated_quorum_stream_replicates_on_a_new_cluster() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: Vec::new(),
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster");
    let store = &cluster.control_plane.as_ref().expect("control plane").store;
    // A new cluster starts with every feature but the opt-in
    // `publisher_principal`; `majority_ack` keeps the
    // control plane's replica report off a `Quorum` write's path.
    let enabled = store.enabled_fleet_features().await.expect("features");
    for feature in felix_common::fleet::IMPLEMENTED {
        let name = feature.name();
        assert_eq!(
            enabled.contains(name),
            *feature != felix_common::fleet::PUBLISHER_PRINCIPAL,
            "{name}: {enabled:?}"
        );
    }

    let first = create(&cluster).await;
    assert_ne!(first, 0, "a new cluster's stream has an incarnation");
    let mut acks = Acks::new();
    publish(&cluster, &["old-a", "old-b", "old-c", "old-d"], &mut acks).await;
    every_copy_level(&cluster).await;

    delete(&cluster).await;
    // Once the delete has answered, no member of the deleted group acks a
    // write (#3433).
    for node in cluster.node_ids() {
        let acked = tokio::time::timeout(
            Duration::from_secs(10),
            cluster.publish_acked_via(&node, STREAM, b"after-delete".to_vec()),
        )
        .await;
        assert!(
            !matches!(acked, Ok(Ok(_))),
            "{node} acked a write after the delete: {acked:?}"
        );
    }
    let second = create(&cluster).await;
    assert!(second > first, "{second} after {first}");
    acks.clear();
    publish(&cluster, &["new-a", "new-b"], &mut acks).await;
    every_copy_level(&cluster).await;

    // The leader holds the new stream's two records and none of the
    // deleted stream's four.
    let leader = cluster
        .serving_leader(STREAM, Duration::from_secs(30))
        .await
        .expect("leader");
    let served_by = leader.clone();
    let held = felix_cluster::wait::until_some(
        Duration::from_secs(30),
        "the new records to replay",
        || async {
            let (_client, mut replay) = cluster.replay_on(&leader, STREAM).await.ok()?;
            let mut held = Vec::new();
            while let Ok(Ok(Some(event))) =
                tokio::time::timeout(Duration::from_secs(2), replay.next_event()).await
            {
                held.push((
                    event.offset,
                    String::from_utf8_lossy(&event.payload).to_string(),
                ));
            }
            held.iter().any(|(_, v)| v == "new-b").then_some(held)
        },
    )
    .await;
    let held = match held {
        Ok(held) => held,
        Err(err) => panic!(
            "no replay held new-b ({err:#}); serving leader {served_by}\n{}",
            diagnose(&cluster, &acks).await
        ),
    };
    let missing_new_a = !held.iter().any(|(_, v)| v == "new-a");
    let has_old = held.iter().any(|(_, v)| v.starts_with("old-"));
    if missing_new_a || has_old {
        let problem = match (missing_new_a, has_old) {
            (true, true) => {
                "new-a is missing from the replay and the deleted stream's records are present"
            }
            (true, false) => "new-a is missing from the replay",
            _ => "the deleted stream's records are present in the replay",
        };
        panic!(
            "{problem}: {served_by} replayed (offset, value) {held:?}\n{}",
            diagnose(&cluster, &acks).await
        );
    }
    cluster.shutdown().await;
}

/// **No write to a deleted stream is acknowledged once its delete answered
/// success** (#3433). Two of the three brokers lose the control plane
/// before the delete, so they never apply it and their members stay open:
/// together they are a majority of the old group, which could otherwise
/// elect a leader and commit once the third broker closes its member.
/// Publishes through them race the delete. While they are cut off the
/// delete cannot finish, and any ack it lets through comes before it
/// answers. Once they reconnect and stop their members the delete answers,
/// and nothing is acknowledged after.
#[serial]
#[tokio::test]
async fn no_publish_is_acked_after_its_stream_delete_answered() {
    use felix_cluster::{Endpoint, Fault};

    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: Vec::new(),
        proxy_links: true,
        // Long enough that the cut-off brokers keep their leases, and keep
        // serving, for the whole race.
        node_expiry: Duration::from_secs(60),
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster");
    create(&cluster).await;
    let mut acks = Acks::new();
    publish(&cluster, &["before"], &mut acks).await;
    every_copy_level(&cluster).await;

    let nodes = cluster.node_ids();
    let cut: Vec<Fault> = nodes[1..]
        .iter()
        .map(|node| Fault::Drop {
            from: Endpoint::node(node.clone()),
            to: Endpoint::ControlPlane,
        })
        .collect();
    for fault in &cut {
        cluster.inject(fault).await.expect("cut off");
    }

    let answered: std::sync::Arc<std::sync::Mutex<Option<std::time::Instant>>> = Default::default();
    let deleting = {
        let (url, token, answered) = (
            format!("{}/{STREAM}", streams_url(&cluster)),
            cluster.admin_token(),
            std::sync::Arc::clone(&answered),
        );
        tokio::spawn(async move {
            let response = reqwest::Client::new()
                .delete(url)
                .bearer_auth(token)
                .send()
                .await
                .expect("delete");
            if response.status().is_success() {
                *answered.lock().expect("lock") = Some(std::time::Instant::now());
            }
            response.status()
        })
    };
    // Publishes through the cut-off brokers while the delete runs.
    let racing_until = std::time::Instant::now() + Duration::from_secs(5);
    let mut n = 0;
    while std::time::Instant::now() < racing_until {
        for node in &nodes[1..] {
            n += 1;
            let sent = std::time::Instant::now();
            let acked = tokio::time::timeout(
                Duration::from_secs(2),
                cluster.publish_acked_via(node, STREAM, format!("racing-{n}").into_bytes()),
            )
            .await;
            if matches!(acked, Ok(Ok(_)))
                && let Some(at) = *answered.lock().expect("lock")
            {
                assert!(
                    sent < at,
                    "{node} acked a write sent {:?} after the delete answered",
                    sent - at
                );
            }
        }
    }

    for fault in &cut {
        cluster.heal(fault).await.expect("reconnect");
    }
    let first = deleting.await.expect("delete task");
    if !first.is_success() {
        // It could not fence while a majority was cut off; the retry waits
        // on the same fence.
        assert_eq!(first, reqwest::StatusCode::SERVICE_UNAVAILABLE);
        delete(&cluster).await;
    }
    for node in cluster.node_ids() {
        let acked = tokio::time::timeout(
            Duration::from_secs(10),
            cluster.publish_acked_via(&node, STREAM, b"after-delete".to_vec()),
        )
        .await;
        assert!(
            !matches!(acked, Ok(Ok(_))),
            "{node} acked a write after the delete: {acked:?}"
        );
    }
}

/// **On a slow catalog sync interval, a write sent right after delete and
/// re-create is either kept by the new cache or stream, or refused as
/// retryable, never acknowledged by the deleted incarnation and lost (#4021).**
#[serial]
#[tokio::test]
async fn a_write_after_delete_and_recreate_on_a_slow_sync_interval_is_never_lost() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: Vec::new(),
        sync_interval_ms: 15_000,
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start cluster");

    let http = reqwest::Client::new();
    let caches_url = format!(
        "{}/v1/tenants/{}/namespaces/{}/caches",
        cluster.control_plane_url(),
        cluster.tenant_id,
        cluster.namespace
    );

    // 1. Durable cache: create, write "old", delete, recreate, write immediately.
    let cache_name = "slow-sync-cache";
    let cache_body = serde_json::json!({
        "cache": cache_name,
        "display_name": cache_name,
        "shards": 1,
        "replication_factor": 3,
        "consistency": "Quorum",
    });
    let resp = http
        .post(&caches_url)
        .bearer_auth(cluster.admin_token())
        .json(&cache_body)
        .send()
        .await
        .expect("create cache");
    assert!(
        resp.status().is_success(),
        "create cache: {}",
        resp.status()
    );

    let client = felix_cluster::client::connect(
        cluster.node(&cluster.node_ids()[0]).unwrap().client_addr,
        &cluster.tenant_id,
        &cluster.client_token(),
    )
    .await
    .expect("connect");

    felix_cluster::wait::until(Duration::from_secs(15), "initial cache put", || async {
        cluster.place_shards().await;
        client
            .cache_put(
                &cluster.tenant_id,
                &cluster.namespace,
                cache_name,
                "k",
                bytes::Bytes::from_static(b"old"),
                None,
            )
            .await
            .is_ok()
    })
    .await
    .expect("old cache put");

    let del = http
        .delete(format!("{caches_url}/{cache_name}"))
        .bearer_auth(cluster.admin_token())
        .send()
        .await
        .expect("delete cache");
    assert!(del.status().is_success(), "delete cache: {}", del.status());

    let recreate = http
        .post(&caches_url)
        .bearer_auth(cluster.admin_token())
        .json(&cache_body)
        .send()
        .await
        .expect("recreate cache");
    assert!(
        recreate.status().is_success(),
        "recreate cache: {}",
        recreate.status()
    );
    cluster.place_shards().await;

    // Immediately write through every broker while sync_interval_ms is 15s.
    let mut acked_cache = None;
    for node in cluster.node_ids() {
        let c = felix_cluster::client::connect(
            cluster.node(&node).unwrap().client_addr,
            &cluster.tenant_id,
            &cluster.client_token(),
        )
        .await
        .expect("connect node");
        let val = format!("new-from-{node}");
        if c.cache_put(
            &cluster.tenant_id,
            &cluster.namespace,
            cache_name,
            "k",
            bytes::Bytes::from(val.clone()),
            None,
        )
        .await
        .is_ok()
        {
            acked_cache = Some(val);
        }
    }
    let got = felix_cluster::wait::until_some(Duration::from_secs(20), "cache read", || async {
        cluster.place_shards().await;
        client
            .cache_get(&cluster.tenant_id, &cluster.namespace, cache_name, "k")
            .await
            .ok()
    })
    .await
    .expect("cache get after recreate");
    if let Some(expected) = acked_cache {
        assert_eq!(
            got.as_deref(),
            Some(expected.as_bytes()),
            "acknowledged cache write after recreate was lost"
        );
    } else {
        assert_ne!(
            got.as_deref(),
            Some(&b"old"[..]),
            "recreated cache read back deleted value"
        );
    }

    // 2. Durable stream: create, write "old", delete, recreate, write immediately.
    let first = create(&cluster).await;
    assert_ne!(first, 0);
    let mut acks = Acks::new();
    publish(&cluster, &["old-0"], &mut acks).await;
    every_copy_level(&cluster).await;

    delete(&cluster).await;
    let second = create(&cluster).await;
    assert!(second > first);
    cluster.place_shards().await;

    let mut acked_stream = Vec::new();
    for node in cluster.node_ids() {
        let payload = format!("new-stream-{node}");
        if cluster
            .publish_acked_via(&node, STREAM, payload.as_bytes().to_vec())
            .await
            .is_ok()
        {
            acked_stream.push(payload);
        }
    }
    publish(&cluster, &["after-recreate"], &mut acks).await;
    every_copy_level(&cluster).await;
    let replay = cluster
        .whole_replay_on(
            &cluster.node_ids()[0],
            STREAM,
            Duration::from_secs(2),
            Duration::from_secs(10),
        )
        .await
        .expect("replay");
    let payloads: Vec<String> = replay
        .iter()
        .map(|e| String::from_utf8_lossy(&e.payload).into_owned())
        .collect();
    assert!(
        !payloads.iter().any(|p| p == "old-0"),
        "deleted stream record survived recreate: {payloads:?}"
    );
    for expected in &acked_stream {
        assert!(
            payloads.contains(expected),
            "acknowledged publish {expected} after recreate was lost: {payloads:?}"
        );
    }

    // 3. In-memory stream: delete must fence its placed owner even with a 15s sync interval.
    let mem_name = "slow-sync-mem";
    let mem_body = serde_json::json!({
        "tenant_id": cluster.tenant_id,
        "namespace": cluster.namespace,
        "stream": mem_name,
        "kind": "Stream",
        "shards": 1,
        "replication_factor": 1,
        "retention": { "max_age_seconds": null, "max_size_bytes": null },
        "consistency": "Leader",
        "delivery": "AtMostOnce",
        "durable": false,
    });
    let resp = http
        .post(streams_url(&cluster))
        .bearer_auth(cluster.admin_token())
        .json(&mem_body)
        .send()
        .await
        .expect("create mem stream");
    assert!(resp.status().is_success(), "create mem: {}", resp.status());

    felix_cluster::wait::until(Duration::from_secs(15), "old mem publish", || async {
        cluster.place_shards().await;
        for node in cluster.node_ids() {
            if cluster
                .publish_acked_via(&node, mem_name, b"old-mem".to_vec())
                .await
                .is_ok()
            {
                return true;
            }
        }
        false
    })
    .await
    .expect("old mem publish");

    let del_start = std::time::Instant::now();
    let del = http
        .delete(format!("{}/{mem_name}", streams_url(&cluster)))
        .bearer_auth(cluster.admin_token())
        .send()
        .await
        .expect("delete mem stream");
    assert!(del.status().is_success(), "delete mem: {}", del.status());
    assert!(
        del_start.elapsed() < Duration::from_secs(10),
        "in-memory delete waited for full 15s sync interval instead of waking catalog sync: {:?}",
        del_start.elapsed()
    );
    for node in cluster.node_ids() {
        let acked = tokio::time::timeout(
            Duration::from_secs(5),
            cluster.publish_acked_via(&node, mem_name, b"after-delete-mem".to_vec()),
        )
        .await;
        assert!(
            !matches!(acked, Ok(Ok(_))),
            "{node} acked a write to deleted in-memory stream: {acked:?}"
        );
    }

    let recreate = http
        .post(streams_url(&cluster))
        .bearer_auth(cluster.admin_token())
        .json(&mem_body)
        .send()
        .await
        .expect("recreate mem stream");
    assert!(
        recreate.status().is_success(),
        "recreate mem: {}",
        recreate.status()
    );
    cluster.place_shards().await;

    felix_cluster::wait::until(Duration::from_secs(15), "new mem publish", || async {
        cluster.place_shards().await;
        for node in cluster.node_ids() {
            if cluster
                .publish_acked_via(&node, mem_name, b"new-mem".to_vec())
                .await
                .is_ok()
            {
                return true;
            }
        }
        false
    })
    .await
    .expect("new mem publish after recreate");
}
