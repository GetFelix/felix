//! Which logs a restore cuts, before any log is touched.

use super::*;

fn manifest() -> Manifest {
    serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "name": "nightly",
        "taken_at_millis": 1,
        "metadata_version": 7,
        "shards": [
            {
                "tenant_id": "t", "namespace": "ns", "name": "orders", "shard": 0,
                "kind": "stream", "leader": "broker-0", "generation": 3,
                "logs": { "records": 10, "group_cursors": 0, "group_dead_letters": 0 }
            },
            {
                "tenant_id": "t", "namespace": "ns", "name": "orders", "shard": 1,
                "kind": "stream", "leader": "broker-1", "generation": 2,
                "logs": { "records": 4 }
            },
            {
                "tenant_id": "t", "namespace": "ns", "name": "prices", "shard": 0,
                "kind": "cache", "leader": "broker-0", "generation": 1,
                "logs": { "records": 6, "counters": 2 }
            }
        ]
    }))
    .expect("manifest")
}

fn place(root: &Path, kind: LogKind, manifest: &Manifest, index: usize) {
    std::fs::create_dir_all(log_dir(root, kind, &manifest.shards[index])).expect("mkdir");
}

/// An empty directory a Raft member claimed.
fn claim(root: &Path, kind: LogKind, manifest: &Manifest, index: usize) {
    let dir = log_dir(root, kind, &manifest.shards[index]);
    engine_marker::claim_for_raft(&dir, "claimed").expect("claim");
}

fn cuts(plan: &[Cut]) -> Vec<(String, LogKind, u64)> {
    plan.iter()
        .map(|cut| (cut.shard.label(), cut.kind, cut.offset))
        .collect()
}

#[test]
fn a_node_restores_the_shards_it_led_and_skips_empty_sidecars_it_never_had() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest = manifest();
    place(root.path(), LogKind::Stream, &manifest, 0);
    place(root.path(), LogKind::Cache, &manifest, 2);
    place(root.path(), LogKind::Counters, &manifest, 2);

    let plan = manifest.plan(Some("broker-0"), root.path()).expect("plan");
    assert_eq!(
        cuts(&plan),
        vec![
            ("t/ns/orders/0".to_string(), LogKind::Stream, 10),
            ("t/ns/prices/0".to_string(), LogKind::Cache, 6),
            ("t/ns/prices/0".to_string(), LogKind::Counters, 2),
        ]
    );
}

#[test]
fn a_log_the_point_says_has_records_must_be_in_the_copy() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest = manifest();
    place(root.path(), LogKind::Stream, &manifest, 0);
    // The cache's counters are missing from the copy.
    place(root.path(), LogKind::Cache, &manifest, 2);

    let err = manifest
        .plan(Some("broker-0"), root.path())
        .expect_err("incomplete copy");
    assert!(err.to_string().contains("Counters"), "{err}");
}

#[test]
fn without_a_node_only_the_shards_present_are_restored() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest = manifest();
    place(root.path(), LogKind::Stream, &manifest, 1);

    let plan = manifest.plan(None, root.path()).expect("plan");
    assert_eq!(
        cuts(&plan),
        vec![("t/ns/orders/1".to_string(), LogKind::Stream, 4)]
    );
}

/// **A point naming group logs restores the records alone**: its
/// `group_cursors` and `group_dead_letters` are ignored, so no copy of them
/// is required.
#[test]
fn a_point_naming_group_logs_cuts_only_the_records() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest: Manifest = serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "name": "older",
        "shards": [{
            "tenant_id": "t", "namespace": "ns", "name": "orders", "shard": 0,
            "kind": "stream", "leader": "broker-0", "generation": 3,
            "logs": { "records": 10, "group_cursors": 5, "group_dead_letters": 2 }
        }]
    }))
    .expect("manifest");
    place(root.path(), LogKind::Stream, &manifest, 0);

    let plan = manifest.plan(Some("broker-0"), root.path()).expect("plan");
    assert_eq!(
        cuts(&plan),
        vec![("t/ns/orders/0".to_string(), LogKind::Stream, 10)]
    );
}

#[test]
fn a_manifest_of_another_format_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("point.json");
    std::fs::write(&path, r#"{"format_version": 2, "name": "x", "shards": []}"#).expect("write");
    let err = Manifest::read(&path).expect_err("unknown format");
    assert!(err.to_string().contains("format version 2"), "{err}");
}

#[test]
fn a_stream_with_an_incarnation_is_found_in_that_incarnations_directory() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest: Manifest = serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "name": "nightly",
        "shards": [{
            "tenant_id": "t", "namespace": "ns", "name": "orders", "shard": 0,
            "kind": "stream", "leader": "broker-0", "generation": 3,
            "incarnation": 42, "logs": { "records": 10 }
        }]
    }))
    .expect("manifest");
    let key = felix_storage::log::ShardKey {
        tenant: "t".into(),
        namespace: "ns".into(),
        stream: "orders".into(),
        shard: 0,
    };
    // Only the deleted stream's directory: not the one the point describes.
    std::fs::create_dir_all(felix_storage::disk_log::layout::shard_dir(
        root.path(),
        &key,
    ))
    .expect("mkdir");
    assert!(manifest.plan(None, root.path()).expect("plan").is_empty());

    std::fs::create_dir_all(incarnation_dir(root.path(), &key, 42)).expect("mkdir");
    let plan = manifest.plan(None, root.path()).expect("plan");
    assert_eq!(
        cuts(&plan),
        vec![("t/ns/orders/0".to_string(), LogKind::Stream, 10)]
    );
}

fn durable_broker(root: &Path) -> (felix_broker::Broker, felix_broker::DurableStorage) {
    let storage =
        felix_broker::DurableStorage::open(root, felix_storage::log::LogConfig::default())
            .expect("open storage");
    let broker = felix_broker::Broker::new(Box::new(felix_storage::EphemeralCache::new()))
        .with_durable_storage(storage.clone());
    (broker, storage)
}

#[tokio::test]
async fn a_restore_gives_the_data_directory_a_new_storage_id() {
    // The restored logs are older than what peers last saw under the old id.
    let root = tempfile::tempdir().expect("tempdir");
    let before = crate::node::storage::storage_id(Some(root.path())).expect("create");
    let (broker, storage) = durable_broker(root.path());
    let restored = restore(
        &manifest(),
        Some("nobody"),
        root.path(),
        &broker,
        Some(storage),
    )
    .await
    .expect("restore");
    assert_eq!(restored, 0);
    let after = crate::node::storage::storage_id(Some(root.path())).expect("load");
    assert_ne!(after, before);
    // A finished restore is a clean stop, so the next start keeps the new id.
    assert_eq!(
        felix_storage::run_state::read(root.path(), after).expect("run state"),
        felix_storage::run_state::LastRun::Clean
    );
}

#[tokio::test]
async fn a_restore_that_fails_part_way_has_already_rotated_the_storage_id() {
    // The Raft copy here holds no entries, so cutting it to 10 records fails
    // after the plan; some logs may already have been cut by then.
    let root = tempfile::tempdir().expect("tempdir");
    let before = crate::node::storage::storage_id(Some(root.path())).expect("create");
    let manifest = manifest();
    claim(root.path(), LogKind::Stream, &manifest, 0);
    let (broker, storage) = durable_broker(root.path());
    restore(&manifest, None, root.path(), &broker, Some(storage))
        .await
        .expect_err("an empty copy is outside the point");
    let after = crate::node::storage::storage_id(Some(root.path())).expect("load");
    assert_ne!(after, before);
    assert_ne!(
        felix_storage::run_state::read(root.path(), after).expect("run state"),
        felix_storage::run_state::LastRun::Clean,
        "a failed restore is not a clean stop"
    );
}

fn incarnated_cache(records: u64) -> Manifest {
    serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "name": "nightly",
        "shards": [{
            "tenant_id": "t", "namespace": "ns", "name": "prices", "shard": 0,
            "kind": "cache", "leader": "broker-0", "generation": 3,
            "incarnation": 42, "logs": { "records": records, "counters": 0 }
        }]
    }))
    .expect("manifest")
}

#[test]
fn a_cache_with_an_incarnation_is_found_in_that_incarnations_directories() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest = incarnated_cache(10);
    let key = felix_storage::log::ShardKey {
        tenant: "t".into(),
        namespace: "ns".into(),
        stream: "prices".into(),
        shard: 0,
    };
    // Only the deleted cache's directories: not the ones the point describes.
    for store in ["caches", "counters"] {
        std::fs::create_dir_all(incarnation_dir(&root.path().join(store), &key, 0)).expect("mkdir");
    }
    assert!(manifest.plan(None, root.path()).expect("plan").is_empty());

    for store in ["caches", "counters"] {
        std::fs::create_dir_all(incarnation_dir(&root.path().join(store), &key, 42))
            .expect("mkdir");
    }
    let plan = manifest.plan(None, root.path()).expect("plan");
    assert_eq!(
        cuts(&plan),
        vec![
            ("t/ns/prices/0".to_string(), LogKind::Cache, 10),
            ("t/ns/prices/0".to_string(), LogKind::Counters, 0),
        ]
    );
}

/// Write a shard's log as 0.7 did: plain segments, no `engine` file.
pub(crate) async fn write_plain_log(root: &Path, kind: LogKind, manifest: &Manifest, index: usize) {
    plain_log_in(&log_dir(root, kind, &manifest.shards[index])).await;
}

pub(crate) async fn plain_log_in(dir: &Path) {
    use felix_storage::log::{AppendOnlyLog, AppendRecord};
    let log = felix_storage::DiskLog::open(dir, "plain", LogConfig::default()).expect("open");
    let record = AppendRecord {
        payload: bytes::Bytes::from_static(b"record"),
        timestamp_micros: 1,
        mark: Default::default(),
        publisher: None,
        headers: None,
    };
    log.append(&vec![record; 12]).await.expect("append");
    log.shutdown().await.expect("shutdown");
}

/// Every path under `root`, with each file's bytes.
pub(crate) fn tree(root: &Path) -> std::collections::BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut found = std::collections::BTreeMap::new();
    let mut dirs = vec![root.to_path_buf()];
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).expect("list") {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                dirs.push(path.clone());
                found.insert(path, None);
            } else {
                let bytes = std::fs::read(&path).expect("read");
                found.insert(path, Some(bytes));
            }
        }
    }
    found
}

/// Fail naming the paths under `root` that are not as `before` has them.
pub(crate) fn assert_untouched(
    root: &Path,
    before: &std::collections::BTreeMap<PathBuf, Option<Vec<u8>>>,
) {
    let now = tree(root);
    let changed: Vec<_> = before
        .keys()
        .chain(now.keys())
        .filter(|path| before.get(*path) != now.get(*path))
        .collect();
    assert!(changed.is_empty(), "a refused restore changed {changed:?}");
}

/// `restore-point` over `root`, which must refuse it and leave every byte as
/// it was. Returns the refusal.
pub(crate) async fn refused_untouched(
    manifest: &Manifest,
    node: Option<&str>,
    root: &Path,
) -> String {
    let before = tree(root);
    let durable = DurableStorageConfig {
        root: root.to_path_buf(),
        log: LogConfig::default(),
    };
    let err = restore_root(manifest, node, &BrokerConfig::default(), durable)
        .await
        .expect_err("refused");
    assert_untouched(root, &before);
    format!("{err:#}")
}

/// **A log 0.7 wrote is refused and the directory stays byte for byte as it
/// was**, storage id included, for a stream's, a cache's and a counter log.
/// Storage is not even opened, which would record a run.
#[tokio::test]
async fn a_log_that_is_not_a_raft_copy_is_refused_and_nothing_changes() {
    let manifest = manifest();
    for (kind, index) in [
        (LogKind::Stream, 0),
        (LogKind::Cache, 2),
        (LogKind::Counters, 2),
    ] {
        let root = tempfile::tempdir().expect("tempdir");
        crate::node::storage::storage_id(Some(root.path())).expect("create");
        // The cache's other log, so the copy is whole.
        match kind {
            LogKind::Cache => claim(root.path(), LogKind::Counters, &manifest, index),
            LogKind::Counters => claim(root.path(), LogKind::Cache, &manifest, index),
            LogKind::Stream => {}
        }
        write_plain_log(root.path(), kind, &manifest, index).await;
        let refused = refused_untouched(&manifest, None, root.path()).await;
        let dir = log_dir(root.path(), kind, &manifest.shards[index]);
        assert!(
            refused.contains(&dir.display().to_string()) && refused.contains("written by 0.7"),
            "{kind:?}: {refused}"
        );
        // `--check` says the same of the copy.
        check_copies(&manifest, None, root.path(), &LogConfig::default()).expect_err("checked");
    }
}

/// **Every log that is not a Raft copy is named**, not only the first, and
/// an empty directory is called empty.
#[tokio::test]
async fn every_refused_log_is_named() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest = manifest();
    write_plain_log(root.path(), LogKind::Stream, &manifest, 0).await;
    place(root.path(), LogKind::Stream, &manifest, 1);
    let refused = refused_untouched(&manifest, None, root.path()).await;
    let dir = |index: usize| {
        log_dir(root.path(), LogKind::Stream, &manifest.shards[index])
            .display()
            .to_string()
    };
    assert!(
        refused.contains(&format!("{} is not a Raft copy", dir(0))),
        "{refused}"
    );
    assert!(
        refused.contains(&format!("{} is empty", dir(1))),
        "{refused}"
    );
}

/// **Every 0.7 log the restore would not cut is refused and named too**: the
/// broker would not start with one there. Here the point has no shard for
/// the node, so there is nothing to cut at all.
#[tokio::test]
async fn plain_logs_outside_the_plan_are_refused() {
    let root = tempfile::tempdir().expect("tempdir");
    let manifest = manifest();
    let logs = [
        (LogKind::Stream, 0),
        (LogKind::Stream, 1),
        (LogKind::Cache, 2),
    ];
    for (kind, index) in logs {
        write_plain_log(root.path(), kind, &manifest, index).await;
    }
    let refused = refused_untouched(&manifest, Some("nobody"), root.path()).await;
    for (kind, index) in logs {
        let dir = log_dir(root.path(), kind, &manifest.shards[index]);
        let named = format!("{} is not a Raft copy", dir.display());
        assert!(refused.contains(&named), "{refused}");
    }
}

/// **An incomplete copy is refused before storage opens**, so it can be
/// completed and restored as if the first try never ran.
#[tokio::test]
async fn a_copy_missing_a_log_is_left_as_it_was() {
    let root = tempfile::tempdir().expect("tempdir");
    let refused = refused_untouched(&manifest(), Some("broker-1"), root.path()).await;
    assert!(refused.contains("there is no copy of it"), "{refused}");
}

async fn run_args(args: &[&str]) -> Result<()> {
    run(args.iter().map(|arg| arg.to_string()).collect()).await
}

/// **`restore-point` refuses bad arguments and an unreadable point before it
/// opens any storage**, and says what it wanted.
#[tokio::test]
async fn restore_point_checks_its_arguments_and_the_point_first() {
    run_args(&["--help"]).await.expect("help");
    let err = run_args(&["--bogus"]).await.expect_err("unknown flag");
    assert!(
        format!("{err:#}").contains("unknown argument --bogus"),
        "{err:#}"
    );
    assert!(format!("{err:#}").contains("usage:"), "{err:#}");
    let err = run_args(&["--point"]).await.expect_err("no file");
    assert!(
        format!("{err:#}").contains("--point needs a file"),
        "{err:#}"
    );
    let err = run_args(&["--point", "p.json", "--node"])
        .await
        .expect_err("no node");
    assert!(
        format!("{err:#}").contains("--node needs a node id"),
        "{err:#}"
    );
    let err = run_args(&[]).await.expect_err("no point");
    assert!(format!("{err:#}").contains("usage:"), "{err:#}");

    let dir = tempfile::tempdir().expect("tempdir");
    let missing = dir.path().join("missing.json");
    let err = run_args(&["--point", missing.to_str().expect("utf-8")])
        .await
        .expect_err("no such point");
    assert!(
        format!("{err:#}").contains("read the backup point"),
        "{err:#}"
    );

    let wrong = dir.path().join("wrong.json");
    let point = serde_json::json!({
        "format_version": 999, "name": "nightly", "taken_at_millis": 1,
        "metadata_version": 7, "shards": [],
    });
    std::fs::write(&wrong, point.to_string()).expect("write");
    let err = run_args(&["--point", wrong.to_str().expect("utf-8")])
        .await
        .expect_err("another format");
    assert!(format!("{err:#}").contains("format version 999"), "{err:#}");
}

/// **A cache copy's snapshot says where it ends in its own layout.** A log
/// that holds a batch of writes has a snapshot whose next offset is not one
/// past its index, and the cut must read it or take the snapshot to end
/// below the point it covers.
#[test]
fn a_cache_copys_snapshot_end_is_read_from_its_data() {
    // Version 3: the version byte, then the offset after the last entry.
    let mut data = vec![3u8];
    data.extend_from_slice(&41u64.to_le_bytes());
    data.extend_from_slice(&[0; 16]);
    let end = snapshot_end_reader(PointKind::Cache)(&data).map(|carried| carried.end);
    assert_eq!(end, Some(41));
    // Version 2, as before batches of writes, carries none.
    assert_eq!(snapshot_end_reader(PointKind::Cache)(&[2u8; 24]), None);
}

/// Copying again never helps an encrypted copy, so the advice does not say to.
#[test]
fn an_encrypted_copy_is_not_said_to_need_another() {
    assert!(advice(2, 0).contains("copy them again"));
    assert!(!advice(2, 2).contains("again"));
    assert!(advice(2, 1).contains("copy the others again"));
}

fn open_copy_root(root: &Path) -> felix_storage::raft_copy::CopyRoot {
    let storage_id = crate::node::storage::storage_id(Some(root)).expect("storage id");
    let gate = felix_storage::raft_copy::check(
        root,
        felix_storage::raft_copy::Evidence {
            witness_dir: None,
            control_plane: Some(felix_storage::raft_copy::ControlPlaneCopy {
                storage_id,
                sequence: 0,
            }),
            restored: false,
        },
    )
    .expect("gate");
    let felix_storage::raft_copy::Gate::Passed(passed) = gate else {
        panic!("the root did not pass the gate: {gate:?}");
    };
    let next_id = std::sync::atomic::AtomicU64::new(1);
    felix_storage::raft_copy::CopyRoot::open(root, passed, move || {
        next_id.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    })
}

/// Write a Raft copy with `records` entries, encrypted when `config.keyrings`
/// names a key for `tenant`.
async fn write_raft_copy(
    copies: &felix_storage::raft_copy::CopyRoot,
    dir: &Path,
    shard_name: &str,
    tenant: &str,
    config: LogConfig,
    records: usize,
) {
    use felix_storage::log::{AppendRecord, FsyncMode, Index};
    engine_marker::claim_for_raft(dir, shard_name).expect("claim");
    let config = LogConfig {
        raft_log: true,
        fsync_mode: FsyncMode::None,
        tenant: Some(Arc::from(tenant)),
        ..config
    };
    let opened = copies
        .open_copy(shard_name, dir, shard_name, config)
        .await
        .expect("open copy");
    let generation = felix_storage::raft_log::generation_of(1).expect("generation");
    for i in 0..records {
        opened
            .log
            .append_for_tests(
                Index::new(i as u64),
                vec![AppendRecord {
                    payload: bytes::Bytes::from(format!("r-{i}")),
                    timestamp_micros: 1,
                    mark: Default::default(),
                    publisher: None,
                    headers: None,
                }],
                generation,
            )
            .await
            .expect("append");
    }
    opened
        .log
        .save_committed_for_tests(Index::new(records as u64 - 1), generation)
        .await
        .expect("commit");
    opened.log.sync().await.expect("sync");
    opened.log.close().await.expect("close");
}

fn setup_tenant_keys(root: &Path, tenant: &str) -> (PathBuf, BrokerConfig, Keyrings) {
    use base64::Engine as _;
    let key_path = root.join("root.key");
    let custody = felix_keys::LocalCustody::generate().expect("generate root");
    custody.save(&key_path).expect("save root");
    crate::cluster::controlplane_group::write(root, "group-a").expect("write group");
    let private = felix_keys::HybridPrivateKey::generate().expect("generate tenant key");
    let sealed = felix_keys::SealedTenantKey::seal(
        &private,
        &custody,
        &felix_keys::SealedTenantKey::context("group-a", tenant),
    )
    .expect("seal tenant key");
    let kid = sealed.id().to_string();
    crate::cluster::tenant_keys::write(
        root,
        &crate::cluster::tenant_keys::Snapshot {
            tenants: [(
                tenant.to_string(),
                crate::cluster::tenant_keys::Tenant {
                    current: kid.clone(),
                    keys: vec![crate::cluster::tenant_keys::Sealed {
                        kid,
                        sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
                    }],
                    retired: Vec::new(),
                },
            )]
            .into(),
        },
    )
    .expect("write tenant_keys");
    let config = BrokerConfig {
        encryption_root_key_file: Some(key_path.clone()),
        ..BrokerConfig::default()
    };
    let store = crate::node::encryption::offline_keys(&config, root)
        .expect("load keys")
        .expect("some keys")
        .store;
    // Mark answered so the test fixture can mint the shard's keyring.
    store
        .apply(
            &crate::cluster::tenant_keys::read(root)
                .expect("read")
                .expect("some"),
        )
        .expect("apply");
    let keyrings = Keyrings::new(KeyringSource::new("group-a", store as _));
    (key_path, config, keyrings)
}

/// **An encrypted backup is checked read-only and restored with the right root
/// key, and refused cleanly without touching a single byte when the key is
/// missing, wrong, or metadata is absent.**
#[tokio::test]
async fn encrypted_and_mixed_backups_are_refused_atomically_or_restored() {
    let manifest: Manifest = serde_json::from_value(serde_json::json!({
        "format_version": 1,
        "name": "nightly",
        "shards": [
            {
                "tenant_id": "plain", "namespace": "ns", "name": "a", "shard": 0,
                "kind": "stream", "leader": "broker-0", "generation": 1, "end_term": 1,
                "logs": { "records": 2 }
            },
            {
                "tenant_id": "enc", "namespace": "ns", "name": "b", "shard": 0,
                "kind": "stream", "leader": "broker-0", "generation": 1, "end_term": 1,
                "logs": { "records": 2 }
            }
        ]
    }))
    .expect("manifest");

    let root = tempfile::tempdir().expect("tempdir");
    let copies = open_copy_root(root.path());
    let (key_path, right_config, keyrings) = setup_tenant_keys(root.path(), "enc");
    let plain_dir = log_dir(root.path(), LogKind::Stream, &manifest.shards[0]);
    let enc_dir = log_dir(root.path(), LogKind::Stream, &manifest.shards[1]);

    // Write both shards past offset 2 so any partial restore would cut shard A.
    write_raft_copy(
        &copies,
        &plain_dir,
        "plain/ns/a/0/Stream",
        "plain",
        LogConfig::default(),
        5,
    )
    .await;
    write_raft_copy(
        &copies,
        &enc_dir,
        "enc/ns/b/0/Stream",
        "enc",
        LogConfig {
            keyrings: Some(keyrings),
            ..LogConfig::default()
        },
        5,
    )
    .await;
    drop(copies);

    let wrong_path = root.path().join("wrong.key");
    felix_keys::LocalCustody::generate()
        .expect("wrong key")
        .save(&wrong_path)
        .expect("save wrong");
    let wrong_config = BrokerConfig {
        encryption_root_key_file: Some(wrong_path),
        ..BrokerConfig::default()
    };

    let before = tree(root.path());

    // 1. Missing root key refuses before rotating storage_id or cutting plain shard A.
    let err = restore_root(
        &manifest,
        Some("broker-0"),
        &BrokerConfig::default(),
        DurableStorageConfig {
            root: root.path().to_path_buf(),
            log: LogConfig::default(),
        },
    )
    .await
    .expect_err("missing key");
    assert!(
        format!("{err:#}").contains("FELIX_ENCRYPTION_ROOT_KEY_FILE"),
        "{err:#}"
    );
    assert_untouched(root.path(), &before);

    // 2. Wrong root key refuses before rotating storage_id or cutting plain shard A.
    let err = restore_root(
        &manifest,
        Some("broker-0"),
        &wrong_config,
        DurableStorageConfig {
            root: root.path().to_path_buf(),
            log: LogConfig::default(),
        },
    )
    .await
    .expect_err("wrong key");
    assert!(format!("{err:#}").contains("enc"), "{err:#}");
    assert_untouched(root.path(), &before);

    // 3. Missing tenant_keys refuses atomically.
    let tk_path = root.path().join(crate::cluster::tenant_keys::FILE_NAME);
    let tk_bytes = std::fs::read(&tk_path).expect("read tenant_keys");
    std::fs::remove_file(&tk_path).expect("remove tenant_keys");
    let without_tk = tree(root.path());
    let err = restore_root(
        &manifest,
        Some("broker-0"),
        &right_config,
        DurableStorageConfig {
            root: root.path().to_path_buf(),
            log: LogConfig::default(),
        },
    )
    .await
    .expect_err("missing tenant_keys");
    assert!(format!("{err:#}").contains("tenant_keys"), "{err:#}");
    assert_untouched(root.path(), &without_tk);
    std::fs::write(&tk_path, tk_bytes).expect("restore tenant_keys");

    // 4. Missing controlplane_group refuses atomically.
    let cg_path = root
        .path()
        .join(crate::cluster::controlplane_group::FILE_NAME);
    let cg_bytes = std::fs::read(&cg_path).expect("read group");
    std::fs::remove_file(&cg_path).expect("remove group");
    let without_cg = tree(root.path());
    let err = restore_root(
        &manifest,
        Some("broker-0"),
        &right_config,
        DurableStorageConfig {
            root: root.path().to_path_buf(),
            log: LogConfig::default(),
        },
    )
    .await
    .expect_err("missing group");
    assert!(format!("{err:#}").contains("controlplane_group"), "{err:#}");
    assert_untouched(root.path(), &without_cg);
    std::fs::write(&cg_path, cg_bytes).expect("restore group");

    // 5. `--check` with the right root key succeeds and changes nothing.
    let right_keys = RestoreKeys::load(&right_config, root.path()).expect("load right keys");
    let checked = check_copies_with_keys(
        &manifest,
        Some("broker-0"),
        root.path(),
        &LogConfig::default(),
        &right_keys,
    )
    .expect("check ok");
    assert_eq!(checked, 2);
    assert_untouched(root.path(), &before);

    // 6. `restore_root` with the right root key cuts both shards back to offset 2.
    let restored = restore_root(
        &manifest,
        Some("broker-0"),
        &right_config,
        DurableStorageConfig {
            root: root.path().to_path_buf(),
            log: LogConfig::default(),
        },
    )
    .await
    .expect("restore ok");
    assert_eq!(restored, 2);
    assert!(key_path.exists());
}
