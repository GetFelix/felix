//! A cache whose members snapshot many times a second while it is backed up.

use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, broker_binary};
use felix_storage::disk_log::layout::incarnation_dir;
use felix_storage::log::{AppendOnlyLog, ShardKey};
use serial_test::serial;

use super::{copy_live_shard, open_copy};
use crate::{point_shard, take_point};

const CACHE: &str = "sessions";
/// Entries between two snapshots: far fewer than are written while the copy
/// is taken.
const SNAPSHOT_EVERY: u64 = 32;

/// `felix-broker restore-point` over `copy`: `--check` when `check`.
fn restore_point(copy: &Path, manifest: &Path, leader: &str, check: bool) -> Output {
    let mut command = Command::new(broker_binary().expect("felix-broker"));
    command.arg("restore-point");
    if check {
        command.arg("--check").arg(copy);
    }
    command
        .arg("--point")
        .arg(manifest)
        .args(["--node", leader])
        .env("FELIX_DURABLE_STORAGE_DIR", copy)
        .output()
        .expect("run restore-point")
}

/// **The runbook works on a cache under steady writes.** Its leader would
/// snapshot past the point within milliseconds, but holds that back for the
/// copy. The copy passes the check, which a damaged one does not, and the
/// restore cuts it to the point.
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn a_live_copy_of_a_busy_cache_can_be_restored() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: Vec::new(),
        caches: vec![CacheSpec::quorum(CACHE, 1, 3)],
        broker_env: vec![
            (
                "FELIX_SHARD_RAFT_CACHE_SNAPSHOT_EVERY".to_string(),
                SNAPSHOT_EVERY.to_string(),
            ),
            (
                "FELIX_SHARD_RAFT_CACHE_LOG_KEEP".to_string(),
                "8".to_string(),
            ),
        ],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start");

    let stop = Arc::new(AtomicBool::new(false));
    let written = Arc::new(AtomicU64::new(0));
    let mut writers = Vec::new();
    for node in cluster.node_ids() {
        let client = cluster.client_on(&node).await.expect("connect");
        let (tenant, namespace) = (cluster.tenant_id.clone(), cluster.namespace.clone());
        let (stop, written) = (Arc::clone(&stop), Arc::clone(&written));
        writers.push(tokio::spawn(async move {
            for n in 0u64.. {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                let key = format!("{node}-{}", n % 100);
                let value = bytes::Bytes::from(n.to_string());
                let put = client.cache_put(&tenant, &namespace, CACHE, &key, value, None);
                match put.await {
                    Ok(_) => drop(written.fetch_add(1, Ordering::Relaxed)),
                    Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
                }
            }
        }));
    }
    let reach = |more: u64| {
        let written = Arc::clone(&written);
        let from = written.load(Ordering::Relaxed);
        async move {
            let wrote = || async { written.load(Ordering::Relaxed) >= from + more };
            felix_cluster::wait::until(Duration::from_secs(60), "the cache writes", wrote)
                .await
                .expect("the writers keep going");
        }
    };
    reach(10 * SNAPSHOT_EVERY).await;
    let point = take_point(&cluster, "busy-cache").await;
    reach(10 * SNAPSHOT_EVERY).await;

    let entry = point_shard(&point, CACHE, 0);
    let backups = tempfile::tempdir().expect("tempdir");
    let manifest = backups.path().join("busy-cache.backup-point.json");
    let text = serde_json::to_string_pretty(&point).expect("manifest");
    std::fs::write(&manifest, text).expect("write the manifest");
    let key = ShardKey {
        tenant: cluster.tenant_id.clone(),
        namespace: cluster.namespace.clone(),
        stream: CACHE.to_string(),
        shard: 0,
    };
    let live = cluster.node(&entry.leader).expect("leader").storage_dir();
    let copy = backups.path().join(&entry.leader);
    let dir = incarnation_dir(&copy.join("caches"), &key, entry.incarnation);
    copy_live_shard(
        &incarnation_dir(&live.join("caches"), &key, entry.incarnation),
        &dir,
    );
    stop.store(true, Ordering::Relaxed);
    for writer in writers {
        writer.await.expect("writer");
    }

    let checked = restore_point(&copy, &manifest, &entry.leader, true);
    assert!(checked.status.success(), "{checked:?}");

    // One flipped bit in the copy is found by the check, then put back.
    let oldest = std::fs::read_dir(&dir)
        .expect("list the copy")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .filter(|path| !path.to_string_lossy().contains("pending-"))
        .min()
        .expect("a segment");
    let sound = std::fs::read(&oldest).expect("read");
    let mut damaged = sound.clone();
    damaged[felix_storage::segment::frame::FRAME_SEGMENT_HEADER_LEN as usize + 10] ^= 1;
    std::fs::write(&oldest, damaged).expect("damage the copy");
    let checked = restore_point(&copy, &manifest, &entry.leader, true);
    assert_eq!(checked.status.code(), Some(1), "{checked:?}");
    std::fs::write(&oldest, sound).expect("repair the copy");

    let restored = restore_point(&copy, &manifest, &entry.leader, false);
    assert!(restored.status.success(), "{restored:?}");
    let log = open_copy(&dir, CACHE).expect("open the restored copy");
    let tail = log.tail_offset().await.expect("tail");
    assert_eq!(tail, entry.logs.records, "restored past or short of it");
    log.close().await.expect("close");
    cluster.shutdown().await;
}
