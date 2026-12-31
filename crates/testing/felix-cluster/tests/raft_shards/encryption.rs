//! A tenant with an encryption key has every member's copy of its shards
//! sealed on disk, and each member reads its copy back, also after a restart.
use std::path::{Path, PathBuf};

use super::*;

/// Every file under `dir`.
fn files(dir: &Path) -> Vec<PathBuf> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_owned()];
    while let Some(dir) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                found.push(path);
            }
        }
    }
    found
}

/// What `node` holds of the stream on disk: its keyrings, the bytes of its
/// frame segments, and every file that has `marker` in it.
fn on_disk(cluster: &Cluster, node: &str, marker: &[u8]) -> (usize, u64, Vec<PathBuf>) {
    let dir = cluster.node(node).expect("node").storage_dir();
    let mut keyrings = 0;
    let mut frame_bytes = 0;
    let mut plaintext = Vec::new();
    for path in files(&dir) {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        if name == "keyring" {
            keyrings += 1;
        }
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        if name.ends_with(".frames") {
            frame_bytes += bytes.len() as u64;
        }
        if bytes.windows(marker.len()).any(|window| window == marker) {
            plaintext.push(path);
        }
    }
    (keyrings, frame_bytes, plaintext)
}

#[tokio::test]
#[serial]
async fn an_encrypted_tenants_records_are_sealed_on_every_member_and_read_back() {
    if !opted_in() {
        return;
    }
    let mut cluster = Cluster::start(ClusterConfig {
        encrypted: true,
        ..raft_cluster()
    })
    .await
    .expect("start cluster");
    allow_follower_reads(&cluster).await;
    let nodes = cluster.node_ids();
    let leader = leader_among(&cluster, &nodes).await;

    const MARKER: &[u8] = b"sealed-at-rest-";
    let owed: Vec<Vec<u8>> = (0..32)
        .map(|index| [MARKER, format!("{index:04}").as_bytes()].concat())
        .collect();
    for payload in &owed {
        publish_acked(&cluster, &leader, payload).await;
    }
    for node in &nodes {
        let held = replay_holding(&cluster, node, &owed).await;
        for payload in &owed {
            assert_eq!(copies(&held, payload), 1, "{node}");
        }
        let (keyrings, frame_bytes, plaintext) = on_disk(&cluster, node, MARKER);
        assert!(keyrings >= 1, "{node} made no keyring");
        let root = cluster.node(node).expect("node").storage_dir();
        assert!(
            files(&root).iter().any(|path| path
                .file_name()
                .is_some_and(|name| name == "encrypted-storage")),
            "{node} did not mark its storage as encrypted"
        );
        assert!(frame_bytes > 0, "{node} wrote no frames to look in");
        assert!(
            plaintext.is_empty(),
            "{node} holds records in the clear: {plaintext:?}"
        );
    }

    // A restarted member opens its keyring with the tenant key it reads
    // again, and serves its own copy.
    let follower = nodes
        .iter()
        .find(|node| **node != leader)
        .expect("follower")
        .clone();
    cluster.stop_node(&follower).await.expect("stop follower");
    cluster
        .restart_node(&follower)
        .await
        .expect("restart follower");
    let held = replay_holding(&cluster, &follower, &owed).await;
    for payload in &owed {
        assert_eq!(copies(&held, payload), 1, "{follower} after a restart");
    }
}

/// Publish `payload` to `stream` through `node` until it is acknowledged,
/// stepping placement as it waits: the harness runs none by itself for a
/// stream made after the start.
async fn takes_a_publish(cluster: &Cluster, node: &str, stream: &str, payload: &[u8]) {
    let last = std::sync::Mutex::new(None);
    let attempt = || async {
        let client = cluster.client_on(node).await?;
        let publisher = client.publisher().await?;
        publisher
            .publish(
                &cluster.tenant_id,
                &cluster.namespace,
                stream,
                payload.to_vec(),
                AckMode::PerMessage,
            )
            .await?;
        anyhow::Ok(())
    };
    let what = format!("{stream} to take a publish");
    let taken = felix_cluster::wait::until_some(ELECTED_WITHIN, &what, || async {
        cluster.place_shards().await;
        match attempt().await {
            Ok(()) => Some(()),
            Err(err) => {
                *last.lock().expect("last error") = Some(format!("{err:#}"));
                None
            }
        }
    })
    .await;
    if let Err(err) = taken {
        let last = last.into_inner().expect("last error");
        panic!(
            "{err}\nlast publish error: {:?}\nplacement: {:?}\nassignments: {:?}",
            last,
            cluster.placement_waits().await,
            cluster.shard_assignments().await,
        );
    }
}

/// **A broker without the root key is given no shard of a tenant that
/// encrypts.** Three brokers with the key serve every stream. The fourth
/// stays up, is in no replica set, writes nothing of the tenant, and says in
/// its metrics that it refuses it.
#[tokio::test]
#[serial]
async fn a_broker_without_the_root_key_holds_nothing_of_an_encrypting_tenant() {
    if !opted_in() {
        return;
    }
    let cluster = Cluster::start(ClusterConfig {
        nodes: 4,
        encrypted: true,
        streams: Vec::new(),
        node_env: vec![
            Vec::new(),
            Vec::new(),
            Vec::new(),
            vec![("FELIX_ENCRYPTION_ROOT_KEY_FILE".to_string(), String::new())],
        ],
        ..raft_cluster()
    })
    .await
    .expect("start cluster");
    let nodes = cluster.node_ids();
    let (keyed, rootless) = (&nodes[..3], nodes[3].clone());

    // A group forms only once every member has opened its copy, so a stream
    // with the fourth broker in its set would never take a publish. With six
    // streams on four brokers, balance alone would put some there.
    const MARKER: &[u8] = b"never-in-the-clear-";
    let streams: Vec<String> = (0..6).map(|index| format!("orders-{index}")).collect();
    for stream in &streams {
        cluster
            .create_stream(&StreamSpec::quorum(stream, 1, 3))
            .await
            .expect("create stream");
    }
    for stream in &streams {
        takes_a_publish(&cluster, &keyed[0], stream, MARKER).await;
    }
    let placed = cluster.shard_assignments().await.expect("assignments");
    assert_eq!(placed.len(), streams.len(), "{placed:?}");
    for (shard, assignment) in &placed {
        assert!(
            assignment.leader != rootless && !assignment.replicas.contains(&rootless),
            "{shard} was placed on the broker without the root key: {assignment:?}"
        );
    }

    felix_cluster::wait::until_some(ELECTED_WITHIN, "the refusal to be reported", || async {
        let refused = cluster
            .metric(&rootless, "felix_tenant_keys_tenants_without_root_key")
            .await
            .ok()
            .flatten();
        refused.filter(|refused| *refused == 1.0)
    })
    .await
    .expect("the gauge");

    for node in keyed {
        let (keyrings, _, plaintext) = on_disk(&cluster, node, MARKER);
        assert!(keyrings > 0, "{node} sealed no shard");
        assert_eq!(plaintext, Vec::<PathBuf>::new(), "{node}");
    }
    let (keyrings, _, plaintext) = on_disk(&cluster, &rootless, MARKER);
    assert_eq!((keyrings, plaintext), (0, Vec::new()), "{rootless}");
    assert_eq!(
        metric(&cluster, &rootless, "felix_broker_raft_shards_led").await,
        0.0
    );
    cluster.shutdown().await;
}

/// **An open plaintext shard seals new segments once its tenant gets a key.**
/// Pre-key records remain readable in the clear until retention removes them,
/// and post-key records never appear in the clear on disk on any replica, even
/// without closing or restarting the shard.
#[tokio::test]
#[serial]
async fn open_plaintext_shard_seals_new_segments_when_tenant_gets_first_key() {
    if !opted_in() {
        return;
    }
    let mut cluster = Cluster::start(ClusterConfig {
        encrypted: true,
        streams: Vec::new(),
        ..raft_cluster()
    })
    .await
    .expect("start cluster");
    let nodes = cluster.node_ids();

    let tenant = "t2";
    let namespace = "ns";
    let stream = "live-seal";
    let token = cluster
        .seed_tenant_stream(tenant, namespace, &StreamSpec::quorum(stream, 1, 3))
        .await
        .expect("seed plaintext tenant stream");

    // Wait until the stream is placed and accepts a publish.
    const PRE_MARKER: &[u8] = b"pre-key-clear-";
    const POST_MARKER: &[u8] = b"post-key-sealed-";
    let pre: Vec<Vec<u8>> = (0..16)
        .map(|index| [PRE_MARKER, format!("{index:04}").as_bytes()].concat())
        .collect();
    let post: Vec<Vec<u8>> = (0..16)
        .map(|index| [POST_MARKER, format!("{index:04}").as_bytes()].concat())
        .collect();

    async fn publish_retry(
        cluster: &Cluster,
        addr: std::net::SocketAddr,
        tenant: &str,
        namespace: &str,
        stream: &str,
        token: &str,
        payload: Vec<u8>,
    ) {
        felix_cluster::wait::until_some(ELECTED_WITHIN, "publish to be acked", || {
            let payload = payload.clone();
            async move {
                cluster.place_shards().await;
                let client = felix_cluster::client::connect(addr, tenant, token)
                    .await
                    .ok()?;
                let publisher = client.publisher().await.ok()?;
                publisher
                    .publish(tenant, namespace, stream, payload, AckMode::PerMessage)
                    .await
                    .ok()
            }
        })
        .await
        .expect("publish acked");
    }

    let addr0 = cluster.node(&nodes[0]).expect("node 0").client_addr;
    for payload in &pre {
        publish_retry(
            &cluster,
            addr0,
            tenant,
            namespace,
            stream,
            &token,
            payload.clone(),
        )
        .await;
    }

    let t2_keyrings = |node: &str| {
        let dir = cluster.node(node).expect("node").storage_dir();
        files(&dir)
            .into_iter()
            .filter(|path| {
                path.file_name().is_some_and(|name| name == "keyring")
                    && path.to_string_lossy().contains(stream)
            })
            .count()
    };
    let t2_plaintext = |node: &str, marker: &[u8]| {
        let dir = cluster.node(node).expect("node").storage_dir();
        files(&dir)
            .into_iter()
            .filter(|path| path.to_string_lossy().contains(stream))
            .filter(|path| {
                std::fs::read(path)
                    .ok()
                    .is_some_and(|bytes| bytes.windows(marker.len()).any(|w| w == marker))
            })
            .collect::<Vec<_>>()
    };

    felix_cluster::wait::until_some(
        ELECTED_WITHIN,
        "all replicas to persist pre-key records in the clear",
        || async {
            nodes
                .iter()
                .all(|node| !t2_plaintext(node, PRE_MARKER).is_empty())
                .then_some(())
        },
    )
    .await
    .expect("pre-key records on disk");
    for node in &nodes {
        assert_eq!(t2_keyrings(node), 0, "{node} should start plaintext");
    }

    // Give t2 its first key while the shard stays open and serving.
    cluster
        .enable_tenant_encryption(tenant)
        .await
        .expect("enable encryption for t2");

    felix_cluster::wait::until_some(
        ELECTED_WITHIN,
        "all replicas to install keyring",
        || async {
            nodes
                .iter()
                .all(|node| t2_keyrings(node) >= 1)
                .then_some(())
        },
    )
    .await
    .expect("keyrings installed live");

    for payload in &post {
        publish_retry(
            &cluster,
            addr0,
            tenant,
            namespace,
            stream,
            &token,
            payload.clone(),
        )
        .await;
    }

    let mut owed = pre.clone();
    owed.extend(post.iter().cloned());
    let read_all = |cluster: &Cluster, node_id: &str| {
        let addr = cluster.node(node_id).expect("node").client_addr;
        let token = token.clone();
        let expected = owed.len();
        let what = format!("full replay on {node_id}");
        async move {
            felix_cluster::wait::until_some(ELECTED_WITHIN, &what, || {
                let token = token.clone();
                async move {
                    let client = felix_cluster::client::connect(addr, tenant, &token)
                        .await
                        .ok()?;
                    let mut sub = client
                        .subscribe_from(
                            tenant,
                            namespace,
                            stream,
                            Some(felix_client::StartPosition::Earliest),
                        )
                        .await
                        .ok()?;
                    let mut got = Vec::new();
                    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(3);
                    while got.len() < expected && tokio::time::Instant::now() < deadline {
                        let remaining =
                            deadline.saturating_duration_since(tokio::time::Instant::now());
                        match tokio::time::timeout(remaining, sub.next_event()).await {
                            Ok(Ok(Some(item))) => got.push(item.payload.to_vec()),
                            _ => return None,
                        }
                    }
                    (got.len() == expected).then_some(got)
                }
            })
            .await
            .expect("replay owed records")
        }
    };

    // Wait for every replica to flush post-key records to disk, then check disk
    // and full replay across all replicas.
    allow_follower_reads(&cluster).await;
    for node in &nodes {
        let got = read_all(&cluster, node).await;
        assert_eq!(got, owed, "{node} replay mismatch");
        assert!(
            t2_plaintext(node, POST_MARKER).is_empty(),
            "{node} wrote post-key records in the clear: {:?}",
            t2_plaintext(node, POST_MARKER)
        );
    }

    // Restart one replica and confirm it replays both plaintext and sealed segments.
    let restart = nodes[2].clone();
    cluster.stop_node(&restart).await.expect("stop replica");
    cluster
        .restart_node(&restart)
        .await
        .expect("restart replica");
    let got = read_all(&cluster, &restart).await;
    assert_eq!(got, owed, "{restart} replay mismatch after restart");
    cluster.shutdown().await;
}

/// Deleting a tenant that encrypts removes its active and retired keys on
/// every broker once its shard directories are gone and a census finishes,
/// without counting the disappearance as an unexpected snapshot drop, while
/// neighboring encrypting tenants keep serving.
#[tokio::test]
#[serial]
async fn deleting_an_encrypting_tenant_drops_its_keys_on_every_broker_without_warning() {
    if !opted_in() {
        return;
    }
    let cluster = Cluster::start(ClusterConfig {
        encrypted: true,
        ..raft_cluster()
    })
    .await
    .expect("start cluster");
    let nodes = cluster.node_ids();
    let leader = leader_among(&cluster, &nodes).await;

    publish_acked(&cluster, &leader, b"t1-before").await;

    let t2_creds = cluster
        .seed_encrypted_tenant("t2", "default", &StreamSpec::quorum("orders", 1, 3))
        .await
        .expect("seed t2");

    const MARKER: &[u8] = b"delete-tenant-keys-";
    for index in 0..8 {
        let payload = [MARKER, format!("{index:04}").as_bytes()].concat();
        let last = std::sync::Mutex::new(None);
        let addr = cluster.node(&nodes[0]).expect("node").client_addr;
        let token = t2_creds.client_token();
        felix_cluster::wait::until_some(ELECTED_WITHIN, "t2/orders to take a publish", || async {
            cluster.place_shards().await;
            let result = async {
                let client = felix_cluster::client::connect(addr, "t2", &token).await?;
                let publisher = client.publisher().await?;
                publisher
                    .publish(
                        "t2",
                        "default",
                        "orders",
                        payload.clone(),
                        AckMode::PerMessage,
                    )
                    .await?;
                anyhow::Ok(())
            }
            .await;
            match result {
                Ok(()) => Some(()),
                Err(err) => {
                    *last.lock().expect("last error") = Some(format!("{err:#}"));
                    None
                }
            }
        })
        .await
        .unwrap_or_else(|err| {
            let last = last.into_inner().expect("last error");
            panic!("{err}\nlast t2 publish error: {last:?}");
        });
    }

    let copy_contains = |node: &str, tenant: &str| {
        let path = cluster
            .node(node)
            .expect("node")
            .storage_dir()
            .join("tenant_keys");
        let Ok(bytes) = std::fs::read(&path) else {
            return None;
        };
        let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
            return None;
        };
        let tenants = value.get("tenants")?.as_object()?;
        Some(tenants.contains_key(tenant))
    };

    let t2_active_dirs = |node: &str| {
        let dir = cluster.node(node).expect("node").storage_dir();
        let Ok(entries) = std::fs::read_dir(&dir) else {
            return Vec::new();
        };
        entries
            .flatten()
            .filter_map(|entry| {
                let name = entry.file_name().to_string_lossy().into_owned();
                if entry.path().is_dir() && name.starts_with("t2_") {
                    Some(entry.path())
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    };

    felix_cluster::wait::until_some(ELECTED_WITHIN, "every broker to seal t2", || async {
        for node in &nodes {
            let dirs = t2_active_dirs(node);
            if dirs.is_empty() {
                return None;
            }
            if !dirs.iter().any(|dir| dir.join("keyring").exists()) {
                return None;
            }
            if copy_contains(node, &cluster.tenant_id) != Some(true)
                || copy_contains(node, "t2") != Some(true)
            {
                return None;
            }
        }
        Some(())
    })
    .await
    .expect("every broker sealed t2");

    for node in &nodes {
        let (_, _, plaintext) = on_disk(&cluster, node, MARKER);
        assert!(
            plaintext.is_empty(),
            "{node} wrote plaintext: {plaintext:?}"
        );
    }

    cluster.delete_tenant("t2").await.expect("delete t2");

    felix_cluster::wait::until_some(ELECTED_WITHIN, "every broker to drop t2's keys", || async {
        for node in &nodes {
            if !t2_active_dirs(node).is_empty() {
                return None;
            }
            if copy_contains(node, "t2") != Some(false)
                || copy_contains(node, &cluster.tenant_id) != Some(true)
            {
                return None;
            }
        }
        Some(())
    })
    .await
    .expect("every broker dropped t2's keys");

    for node in &nodes {
        assert_eq!(
            cluster
                .metric(node, "felix_tenant_keys_dropped_by_snapshot_total")
                .await
                .expect("metric")
                .unwrap_or(0.0),
            0.0,
            "{node} warned about an unexpected snapshot drop"
        );
        assert_eq!(
            cluster
                .metric(node, "felix_tenant_keys_retired_still_held")
                .await
                .expect("metric")
                .unwrap_or(0.0),
            0.0,
            "{node} reported retired keys still held"
        );
    }

    publish_acked(&cluster, &leader, b"t1-after").await;
    cluster.shutdown().await;
}
