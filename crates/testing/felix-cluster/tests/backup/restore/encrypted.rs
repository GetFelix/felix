//! Checking and restoring encrypted Raft stream and cache copies to a backup point.

use std::path::Path;
use std::process::{Command, Output};

use felix_cluster::{CacheSpec, Cluster, ClusterConfig, StreamSpec, broker_binary};
use felix_keys::LocalCustody;
use felix_storage::disk_log::layout::incarnation_dir;
use felix_storage::log::ShardKey;
use serial_test::serial;

use super::copy_live_shard;
use crate::{point_shard, take_point};

const STREAM: &str = "orders";
const CACHE: &str = "sessions";

/// Run `felix-broker restore-point` against `copy` with an optional root key file.
fn restore_point(
    copy: &Path,
    manifest: &Path,
    leader: &str,
    check: bool,
    root_key: Option<&Path>,
) -> Output {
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
        .env_remove("FELIX_CONTROLPLANE_URL")
        .env_remove("FELIX_NODE_ID")
        .env_remove("FELIX_ENCRYPTION_ROOT_KEY_FILE")
        .env_remove("FELIX_ENCRYPTION_TRANSIT_ADDR")
        .env_remove("FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES");
    if let Some(root_key) = root_key {
        command.env("FELIX_ENCRYPTION_ROOT_KEY_FILE", root_key);
    }
    command.output().expect("run restore-point")
}

/// Copy `tenant_keys` and the control-plane group marker file from `live` to `copy`.
fn copy_root_metadata(live: &Path, copy: &Path) {
    for name in [
        "tenant_keys",
        "controlplane_group",
        "controlplane_group_none",
    ] {
        let src = live.join(name);
        if src.exists() {
            std::fs::copy(&src, copy.join(name)).expect("copy root metadata");
        }
    }
}

/// **Encrypted Raft stream and cache copies are verified and restored with the
/// broker's root key, and refused cleanly when the key is missing or wrong.**
#[serial]
#[tokio::test(flavor = "multi_thread")]
async fn encrypted_stream_and_cache_copies_can_be_checked_and_restored() {
    let cluster = Cluster::start(ClusterConfig {
        nodes: 3,
        encrypted: true,
        streams: vec![StreamSpec::quorum(STREAM, 1, 3)],
        caches: vec![CacheSpec::quorum(CACHE, 1, 3)],
        inherit_output: std::env::var("FELIX_TEST_BROKER_OUTPUT").is_ok(),
        ..Default::default()
    })
    .await
    .expect("start encrypted cluster");

    let node = cluster.node_ids()[0].clone();
    let client = cluster.client_on(&node).await.expect("connect");
    let publisher = client.publisher().await.expect("publisher");
    for index in 0..8u32 {
        publisher
            .publish_keyed(
                &cluster.tenant_id,
                &cluster.namespace,
                STREAM,
                bytes::Bytes::from(index.to_be_bytes().to_vec()),
                format!("before-{index}").into_bytes(),
                felix_wire::AckMode::PerMessage,
            )
            .await
            .expect("publish before point");
        client
            .cache_put(
                &cluster.tenant_id,
                &cluster.namespace,
                CACHE,
                &format!("k-{index}"),
                format!("v-{index}").into(),
                None,
            )
            .await
            .expect("cache put before point");
    }

    let point = take_point(&cluster, "encrypted").await;

    // Advance both stream and cache past the backup point.
    for index in 8..16u32 {
        publisher
            .publish_keyed(
                &cluster.tenant_id,
                &cluster.namespace,
                STREAM,
                bytes::Bytes::from(index.to_be_bytes().to_vec()),
                format!("after-{index}").into_bytes(),
                felix_wire::AckMode::PerMessage,
            )
            .await
            .expect("publish after point");
        client
            .cache_put(
                &cluster.tenant_id,
                &cluster.namespace,
                CACHE,
                &format!("k-{index}"),
                format!("v-{index}").into(),
                None,
            )
            .await
            .expect("cache put after point");
    }

    let backups = tempfile::tempdir().expect("tempdir");
    let manifest = backups.path().join("encrypted.backup-point.json");
    std::fs::write(
        &manifest,
        serde_json::to_string_pretty(&point).expect("manifest"),
    )
    .expect("write manifest");

    let stream_entry = point_shard(&point, STREAM, 0);
    let cache_entry = point_shard(&point, CACHE, 0);
    let stream_live = cluster
        .node(&stream_entry.leader)
        .expect("stream leader")
        .storage_dir();
    let cache_live = cluster
        .node(&cache_entry.leader)
        .expect("cache leader")
        .storage_dir();
    let root_key = stream_live
        .parent()
        .and_then(Path::parent)
        .expect("cluster data root")
        .join("encryption-root.key");
    assert!(root_key.exists(), "missing {}", root_key.display());

    let wrong_key = backups.path().join("wrong-root.key");
    LocalCustody::generate()
        .expect("generate wrong root key")
        .save(&wrong_key)
        .expect("save wrong root key");

    let stream_copy = backups.path().join(&stream_entry.leader);
    let cache_copy = backups.path().join(&cache_entry.leader);
    std::fs::create_dir_all(&stream_copy).expect("mkdir stream copy");
    std::fs::create_dir_all(&cache_copy).expect("mkdir cache copy");
    copy_root_metadata(&stream_live, &stream_copy);
    copy_root_metadata(&cache_live, &cache_copy);

    let stream_key = ShardKey {
        tenant: cluster.tenant_id.clone(),
        namespace: cluster.namespace.clone(),
        stream: STREAM.to_string(),
        shard: 0,
    };
    let cache_key = ShardKey {
        tenant: cluster.tenant_id.clone(),
        namespace: cluster.namespace.clone(),
        stream: CACHE.to_string(),
        shard: 0,
    };
    let stream_copy_dir = incarnation_dir(&stream_copy, &stream_key, stream_entry.incarnation);
    let cache_copy_dir = incarnation_dir(
        &cache_copy.join("caches"),
        &cache_key,
        cache_entry.incarnation,
    );
    copy_live_shard(
        &incarnation_dir(&stream_live, &stream_key, stream_entry.incarnation),
        &stream_copy_dir,
    );
    copy_live_shard(
        &incarnation_dir(
            &cache_live.join("caches"),
            &cache_key,
            cache_entry.incarnation,
        ),
        &cache_copy_dir,
    );

    // 1. Missing root key fails cleanly with guidance.
    let missing = restore_point(&stream_copy, &manifest, &stream_entry.leader, true, None);
    assert_eq!(missing.status.code(), Some(1), "{missing:?}");
    let missing_text = format!(
        "{}{}",
        String::from_utf8_lossy(&missing.stdout),
        String::from_utf8_lossy(&missing.stderr)
    );
    assert!(
        missing_text.contains("FELIX_ENCRYPTION_ROOT_KEY_FILE"),
        "{missing_text}"
    );

    // 2. Wrong root key fails cleanly naming the tenant key.
    let wrong = restore_point(
        &stream_copy,
        &manifest,
        &stream_entry.leader,
        true,
        Some(&wrong_key),
    );
    assert_eq!(wrong.status.code(), Some(1), "{wrong:?}");
    let wrong_text = format!(
        "{}{}",
        String::from_utf8_lossy(&wrong.stdout),
        String::from_utf8_lossy(&wrong.stderr)
    );
    assert!(wrong_text.contains(&cluster.tenant_id), "{wrong_text}");

    // 3. One flipped ciphertext bit is detected with the right root key.
    let oldest = std::fs::read_dir(&stream_copy_dir)
        .expect("list stream copy")
        .map(|entry| entry.expect("entry").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "frames"))
        .filter(|path| !path.to_string_lossy().contains("pending-"))
        .min()
        .expect("stream segment");
    let sound = std::fs::read(&oldest).expect("read segment");
    let mut damaged = sound.clone();
    damaged[felix_storage::segment::frame::FRAME_SEGMENT_HEADER_LEN as usize + 10] ^= 1;
    std::fs::write(&oldest, damaged).expect("damage segment");
    let bad_bit = restore_point(
        &stream_copy,
        &manifest,
        &stream_entry.leader,
        true,
        Some(&root_key),
    );
    assert_eq!(bad_bit.status.code(), Some(1), "{bad_bit:?}");
    std::fs::write(&oldest, sound).expect("restore segment");

    // 4. Right root key passes `--check` for both stream and cache copies.
    let checked_stream = restore_point(
        &stream_copy,
        &manifest,
        &stream_entry.leader,
        true,
        Some(&root_key),
    );
    assert!(checked_stream.status.success(), "{checked_stream:?}");
    let checked_cache = restore_point(
        &cache_copy,
        &manifest,
        &cache_entry.leader,
        true,
        Some(&root_key),
    );
    assert!(checked_cache.status.success(), "{checked_cache:?}");

    // 5. Right root key restores both copies cleanly.
    let restored_stream = restore_point(
        &stream_copy,
        &manifest,
        &stream_entry.leader,
        false,
        Some(&root_key),
    );
    assert!(restored_stream.status.success(), "{restored_stream:?}");
    if cache_entry.leader != stream_entry.leader {
        let restored_cache = restore_point(
            &cache_copy,
            &manifest,
            &cache_entry.leader,
            false,
            Some(&root_key),
        );
        assert!(restored_cache.status.success(), "{restored_cache:?}");
    }

    // 6. Restored copies still pass `--check` at the exact point.
    let rechecked_stream = restore_point(
        &stream_copy,
        &manifest,
        &stream_entry.leader,
        true,
        Some(&root_key),
    );
    assert!(rechecked_stream.status.success(), "{rechecked_stream:?}");
    if cache_entry.leader != stream_entry.leader {
        let rechecked_cache = restore_point(
            &cache_copy,
            &manifest,
            &cache_entry.leader,
            true,
            Some(&root_key),
        );
        assert!(rechecked_cache.status.success(), "{rechecked_cache:?}");
    }

    cluster.shutdown().await;
}
