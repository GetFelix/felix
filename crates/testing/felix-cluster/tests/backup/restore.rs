//! Restoring a live copy of a leader's shards to a backup point.
//!
//! Run with `cargo test -p felix-cluster --test backup restore::`.
use std::collections::HashSet;
use std::path::Path;

use felix_cluster::{Cluster, ClusterConfig, StreamSpec, broker_binary};
use felix_storage::disk_log::layout::shard_dir;
use felix_storage::log::{AppendOnlyLog, FsyncMode, LogConfig, ReadRange, ShardKey};
use felix_storage::raft_log::{FrameStore, FrameStoreConfig};
use serial_test::serial;

use super::{LOAD_WARMUP, Load, point_shard, take_point};

const STREAM: &str = "orders";
const SHARDS: u32 = 2;

/// **A restore keeps everything acknowledged before the barrier and nothing
/// past the point.** Each leader's shard directories are copied while the
/// publishers keep going, so the copy runs past the point; `restore-point`
/// cuts it back, below the copy's own commit offset.
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn a_live_copy_restored_to_the_point_keeps_every_ack_before_it_and_nothing_after() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        streams: vec![StreamSpec::quorum(STREAM, SHARDS, 3)],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start");

    let load = Load::start(&cluster, &[STREAM]).await;
    tokio::time::sleep(LOAD_WARMUP).await;
    let point = take_point(&cluster, "live-copy").await;
    // Let the copy run well past the point.
    tokio::time::sleep(LOAD_WARMUP / 2).await;

    let backups = tempfile::tempdir().expect("tempdir");
    let manifest_path = backups.path().join("live-copy.backup-point.json");
    std::fs::write(
        &manifest_path,
        serde_json::to_string_pretty(&point).expect("manifest"),
    )
    .expect("write the manifest");
    for shard in 0..SHARDS {
        let entry = point_shard(&point, STREAM, shard);
        let live = cluster.node(&entry.leader).expect("leader").storage_dir();
        let key = shard_key(&cluster, shard);
        copy_live_shard(
            &shard_dir(&live, &key),
            &shard_dir(&backups.path().join(&entry.leader), &key),
        );
    }
    let acked = load.stop().await;

    // Opening the copy is what the restore does first too, torn tail and all.
    let mut copied_past_the_point = false;
    for shard in 0..SHARDS {
        let entry = point_shard(&point, STREAM, shard);
        let dir = shard_dir(
            &backups.path().join(&entry.leader),
            &shard_key(&cluster, shard),
        );
        let log = open_copy(&dir, &format!("{STREAM}/{shard}")).expect("open the copy");
        copied_past_the_point |= log.tail_offset().await.expect("tail") > entry.logs.records;
        log.close().await.expect("close the copy");
    }
    assert!(
        copied_past_the_point,
        "the copy never ran past the point, so the restore had nothing to cut"
    );

    let leaders: HashSet<&str> = point.shards.iter().map(|s| s.leader.as_str()).collect();
    for leader in leaders {
        let status = std::process::Command::new(broker_binary().expect("felix-broker"))
            .arg("restore-point")
            .arg("--point")
            .arg(&manifest_path)
            .arg("--node")
            .arg(leader)
            .env("FELIX_DURABLE_STORAGE_DIR", backups.path().join(leader))
            .status()
            .expect("run restore-point");
        assert!(status.success(), "restore-point for {leader}: {status}");
    }

    let mut restored = HashSet::new();
    for shard in 0..SHARDS {
        let entry = point_shard(&point, STREAM, shard);
        let dir = shard_dir(
            &backups.path().join(&entry.leader),
            &shard_key(&cluster, shard),
        );
        let log = open_copy(&dir, &format!("{STREAM}/{shard}")).expect("open the restored copy");
        let tail = log.tail_offset().await.expect("tail");
        assert_eq!(
            tail, entry.logs.records,
            "{STREAM}/{shard} restored to {tail}, not to the point"
        );
        assert!(
            log.committed_offset() <= entry.logs.records,
            "{STREAM}/{shard} still claims {} committed, past the point at {}",
            log.committed_offset(),
            entry.logs.records
        );
        let records = log
            .read_range(ReadRange {
                start: log.base_offset(),
                max_bytes: usize::MAX,
            })
            .await
            .expect("read the restored copy")
            .records;
        assert!(records.iter().all(|r| r.offset < entry.logs.records));
        // A Raft log also holds blank and membership entries; no publish
        // is one of them.
        restored.extend(
            records
                .into_iter()
                .filter(|r| r.mark.is_data())
                .map(|r| String::from_utf8(r.payload.to_vec()).expect("utf8")),
        );
    }
    let before: Vec<_> = acked
        .iter()
        .filter(|ack| ack.at_millis < point.taken_at_millis)
        .collect();
    assert!(
        before.len() > 50,
        "too few acknowledgements: {}",
        before.len()
    );
    for ack in before {
        assert!(
            restored.contains(&ack.payload),
            "{} was acknowledged before the barrier and is not in the restored copy",
            ack.payload
        );
    }
    cluster.shutdown().await;
}

fn shard_key(cluster: &Cluster, shard: u32) -> ShardKey {
    ShardKey {
        tenant: cluster.tenant_id.clone(),
        namespace: cluster.namespace.clone(),
        stream: STREAM.to_string(),
        shard,
    }
}

/// The runbook, whose copy function these tests run.
const RUNBOOK: &str =
    include_str!("../../../../../docs-site/src/content/docs/deployment/backup-and-restore.md");

/// Run the runbook's `copy_shard` on a shard directory; whether it succeeded.
fn documented_copy(from: &Path, to: &Path) -> bool {
    documented_copy_after("", from, to)
}

/// [`documented_copy`] with `prelude` run first, to stand in for a broker.
fn documented_copy_after(prelude: &str, from: &Path, to: &Path) -> bool {
    let start = RUNBOOK.find("copy_shard() (").expect("the copy function");
    let end = start + RUNBOOK[start..].find("\n   )\n").expect("its end") + "\n   )\n".len();
    let script = format!(
        "{prelude}\n{}\ncopy_shard \"$1\" \"$2\"\n",
        &RUNBOOK[start..end]
    );
    std::process::Command::new("sh")
        .args(["-c", &script, "sh"])
        .args([from, to])
        .status()
        .expect("run the documented copy")
        .success()
}

/// Copy a shard directory a broker is writing to, the way the runbook says.
/// It asks for another try when a file went away under the copy.
fn copy_live_shard(from: &Path, to: &Path) {
    assert!(
        (0..5).any(|_| documented_copy(from, to)),
        "the documented copy of {} never succeeded",
        from.display()
    );
}

/// **The documented copy takes a whole Raft shard directory**, and refuses
/// one with no frame segments rather than leave a backup with no records.
#[test]
fn the_documented_copy_takes_a_whole_raft_shard_directory() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (live, copy) = (dir.path().join("live"), dir.path().join("backup/live"));
    std::fs::create_dir_all(&live).expect("live dir");
    let write = |name: &str| std::fs::write(live.join(name), name).expect("write");
    write("frames.mark");
    write("00000000000000000000.log");
    assert!(
        !documented_copy(&live, &copy),
        "a directory without frame segments is no Raft shard"
    );
    assert!(!copy.exists(), "a refused copy must not look like a backup");

    let kept = [
        "00000000000000000001.frames",
        "00000000000000000900.frames",
        "ballot",
        "frames.mark",
        "pending-00000000000000000003.frames",
        "raft-purged",
        "raft-snapshot",
    ];
    kept.iter().for_each(|name| write(name));
    write("00000000000000000001.fidx");
    std::fs::remove_file(live.join("00000000000000000000.log")).expect("remove");
    // The second run replaces the first copy.
    for _ in 0..2 {
        assert!(documented_copy(&live, &copy));
        let mut copied: Vec<_> = std::fs::read_dir(&copy)
            .expect("list the copy")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .into_string()
                    .expect("name")
            })
            .collect();
        copied.sort();
        assert_eq!(copied, kept);
    }
}

/// **The documented copy fails when the broker drops the log's head or
/// changes the shard's data keys under it.** The small files were copied first,
/// so they would not match the segments that followed.
#[test]
fn the_documented_copy_fails_when_the_log_changes_under_it() {
    for changed in ["raft-purged", "keyring"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (live, copy) = (dir.path().join("live"), dir.path().join("backup"));
        std::fs::create_dir_all(&live).expect("live dir");
        for name in ["00000000000000000001.frames", changed] {
            std::fs::write(live.join(name), name).expect("write");
        }
        let broker = format!(
            "cp() {{ command cp \"$@\"; case $2 in *.frames) echo new > '{}' ;; esac; }}",
            live.join(changed).display()
        );
        assert!(!documented_copy_after(&broker, &live, &copy), "{changed}");
        assert!(
            !copy.exists(),
            "{changed}: a failed copy looks like a backup"
        );
        assert!(documented_copy(&live, &copy), "{changed}: the next try");
    }
}

/// Open a copied shard directory as `felix-broker restore-point` does: a
/// Raft member's log is a frame log, whose offsets are entry indexes, like
/// the point's for that shard.
fn open_copy(dir: &Path, label: &str) -> felix_storage::Result<FrameStore> {
    let config = LogConfig {
        fsync_mode: FsyncMode::OnCommit,
        ..LogConfig::default()
    };
    FrameStore::open(dir, label, FrameStoreConfig::from(&config))
}
