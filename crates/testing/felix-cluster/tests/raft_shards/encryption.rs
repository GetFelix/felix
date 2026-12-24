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
