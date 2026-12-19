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
