use super::*;

#[test]
fn the_cluster_is_the_recorded_group_or_empty_without_one() {
    let dir = tempfile::tempdir().unwrap();
    let err = cluster(dir.path()).unwrap_err();
    assert!(
        format!("{err:#}").contains("records no control-plane group"),
        "{err:#}"
    );

    std::fs::write(dir.path().join(controlplane_group::NO_GROUP_FILE), b"").unwrap();
    assert_eq!(cluster(dir.path()).unwrap(), "");

    controlplane_group::write(dir.path(), "group-a").unwrap();
    assert_eq!(cluster(dir.path()).unwrap(), "group-a");
}

#[tokio::test]
async fn without_durable_storage_there_are_no_keyrings() {
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    let without_a_key = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        ..BrokerConfig::default()
    };
    let with_a_key = BrokerConfig {
        encryption_root_key_file: Some(dir.path().join("root.key")),
        ..without_a_key.clone()
    };
    for config in [&without_a_key, &with_a_key] {
        assert!(
            keyrings(config, None, &None, &shutdown, &Default::default())
                .await
                .unwrap()
                .is_none(),
            "nothing on disk to encrypt"
        );
    }

    let alone = BrokerConfig::default();
    let root = Some(dir.path());
    assert!(
        keyrings(&alone, root, &None, &shutdown, &Default::default())
            .await
            .unwrap()
            .is_none(),
        "no control plane to hear of a key from"
    );
}

/// Without a root key a start asks for nothing and cannot fail for it, not
/// even with the control plane down and no group recorded.
#[tokio::test]
async fn without_a_root_key_a_start_waits_for_nothing() {
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    let config = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        ..BrokerConfig::default()
    };
    let status = Arc::default();
    let encryption = keyrings(&config, Some(dir.path()), &None, &shutdown, &status)
        .await
        .unwrap()
        .expect("a source that refuses tenants with keys");
    shutdown.cancel();
    assert!(encryption.keys.is_none());
    let shard = dir.path().join("shard");
    let source = &encryption.keyrings.0;
    assert!(source.open(&shard, "t1").unwrap().is_none(), "plaintext");
    status.tenant_encrypts("t1", None);
    let err = source.open(&shard, "t1").map(|_| ()).unwrap_err();
    assert!(err.to_string().contains("no encryption root key"), "{err}");
    assert!(source.open(&shard, "t2").unwrap().is_none());
    assert!(!shard.exists());
}

#[tokio::test]
async fn a_root_key_that_does_not_load_stops_the_start() {
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    let config = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_root_key_file: Some(dir.path().join("missing.key")),
        ..BrokerConfig::default()
    };
    let err = keyrings(
        &config,
        Some(dir.path()),
        &None,
        &shutdown,
        &Default::default(),
    )
    .await
    .unwrap_err();
    assert!(
        format!("{err:#}").contains("load the encryption root key"),
        "{err:#}"
    );
}

#[tokio::test]
async fn a_loaded_root_key_opens_the_copys_keys_for_the_recorded_group() {
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    let key_path = dir.path().join("root.key");
    let root = LocalCustody::generate().unwrap();
    root.save(&key_path).unwrap();
    controlplane_group::write(dir.path(), "group-a").unwrap();
    let private = felix_keys::HybridPrivateKey::generate().unwrap();
    let sealed = felix_keys::SealedTenantKey::seal(
        &private,
        &root,
        &felix_keys::SealedTenantKey::context("group-a", "t1"),
    )
    .unwrap();
    let kid = sealed.id().to_string();
    use base64::Engine as _;
    tenant_keys::write(
        dir.path(),
        &tenant_keys::Snapshot {
            tenants: [(
                "t1".to_string(),
                tenant_keys::Tenant {
                    current: kid.clone(),
                    keys: vec![tenant_keys::Sealed {
                        kid,
                        sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
                    }],
                    retired: Vec::new(),
                },
            )]
            .into(),
        },
    )
    .unwrap();
    // Nothing listens there, so the copy is used.
    let config = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_root_key_file: Some(key_path),
        controlplane_sync_interval_ms: 60_000,
        ..BrokerConfig::default()
    };
    let encryption = keyrings(
        &config,
        Some(dir.path()),
        &None,
        &shutdown,
        &Default::default(),
    )
    .await
    .unwrap()
    .expect("keyrings");
    shutdown.cancel();
    let source = &encryption.keyrings.0;
    assert!(!source.encrypts("t1"), "nothing is sealed before the gate");

    // A restart that adds encryption: storage opens before the fleet is
    // known. A shard that opens then is refused and leaves nothing behind,
    // for a tenant with a key and for one the broker has not heard of.
    let storage_dir = tempfile::tempdir().unwrap();
    let storage = felix_broker::DurableStorage::open(
        storage_dir.path(),
        felix_storage::log::LogConfig {
            keyrings: Some(encryption.keyrings.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    for tenant in ["t1", "t2"] {
        let Err(err) = storage.open_stream(tenant, "ns", "s", 0) else {
            panic!("{tenant}: opened before the gate was set");
        };
        assert!(
            matches!(err, felix_broker::BrokerError::TenantKeyUnavailable(_)),
            "{tenant}: {err}"
        );
    }
    assert_eq!(
        files_under(storage_dir.path()),
        0,
        "a refused open writes nothing"
    );

    let keys = encryption.keys.as_ref().expect("a root key");
    keys.seal_when(|| true);
    assert!(source.encrypts("t1"));
    assert!(!source.encrypts("t2"));
    // Still no keyring: the copy may name a retired key as current, so one
    // is made only once the control plane has answered for the tenant.
    let Err(err) = storage.open_stream("t1", "ns", "s", 0) else {
        panic!("a keyring made from the copy alone");
    };
    assert!(
        matches!(err, felix_broker::BrokerError::TenantKeyUnavailable(_)),
        "{err}"
    );
    assert_eq!(files_under(storage_dir.path()), 0);

    let copy = tenant_keys::read(dir.path()).unwrap().unwrap();
    keys.apply(&copy).unwrap();
    storage.open_stream("t1", "ns", "s", 0).unwrap();
    assert!(
        has_file(storage_dir.path(), felix_storage::encryption::KEYRING_FILE),
        "the shard is sealed once the gate is set"
    );
}

fn files_under(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .map(|entries| {
            entries
                .flatten()
                .map(|entry| match entry.path() {
                    path if path.is_dir() => files_under(&path),
                    _ => 1,
                })
                .sum()
        })
        .unwrap_or(0)
}

fn has_file(dir: &Path, name: &str) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            let path = entry.path();
            if path.is_dir() {
                has_file(&path, name)
            } else {
                path.file_name().is_some_and(|file| file == name)
            }
        })
    })
}

#[tokio::test]
async fn a_transit_root_that_cannot_be_reached_stops_the_start() {
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("token"), "s.token").unwrap();
    let config = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_transit: Some(felix_keys::TransitSettings {
            address: "http://bao.example:8200".to_string(),
            mount: "transit".to_string(),
            key: "felix-root".to_string(),
            token_file: dir.path().join("token"),
            ca_file: None,
            allow_classical_tls: false,
            proxy_url: None,
        }),
        ..BrokerConfig::default()
    };
    let err = keyrings(
        &config,
        Some(dir.path()),
        &None,
        &shutdown,
        &Default::default(),
    )
    .await
    .unwrap_err();
    let message = format!("{err:#}");
    assert!(message.contains("must be https"), "{message}");
}

/// A copy holding `t1` sealed under `t1_root` and `t2` under `t2_root`, for
/// group-a. Answers both tenant key ids.
fn copy_with_two_roots(
    dir: &Path,
    t1_root: &LocalCustody,
    t2_root: &LocalCustody,
) -> (felix_keys::KeyId, felix_keys::KeyId) {
    use base64::Engine as _;
    let mut tenants = std::collections::BTreeMap::new();
    let mut ids = Vec::new();
    for (tenant, root) in [("t1", t1_root), ("t2", t2_root)] {
        let private = felix_keys::HybridPrivateKey::generate().unwrap();
        let sealed = felix_keys::SealedTenantKey::seal(
            &private,
            root,
            &felix_keys::SealedTenantKey::context("group-a", tenant),
        )
        .unwrap();
        let kid = sealed.id().to_string();
        ids.push(sealed.id());
        tenants.insert(
            tenant.to_string(),
            tenant_keys::Tenant {
                current: kid.clone(),
                keys: vec![tenant_keys::Sealed {
                    kid,
                    sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
                }],
                retired: Vec::new(),
            },
        );
    }
    tenant_keys::write(dir, &tenant_keys::Snapshot { tenants }).unwrap();
    (ids[0], ids[1])
}

#[tokio::test]
async fn during_a_root_rotation_tenant_keys_open_under_the_old_root_and_the_new() {
    use felix_storage::encryption::TenantKeys as _;
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    old.save(&dir.path().join("old.key")).unwrap();
    new.save(&dir.path().join("new.key")).unwrap();
    controlplane_group::write(dir.path(), "group-a").unwrap();
    let (t1, t2) = copy_with_two_roots(dir.path(), &old, &new);

    // Nothing listens there, so the copy is used.
    let only_new = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_root_key_file: Some(dir.path().join("new.key")),
        controlplane_sync_interval_ms: 60_000,
        ..BrokerConfig::default()
    };
    let err = keyrings(
        &only_new,
        Some(dir.path()),
        &None,
        &shutdown,
        &Default::default(),
    )
    .await
    .expect_err("a key under the old root does not open without it");
    assert!(format!("{err:#}").contains("t1"), "{err:#}");

    let both = BrokerConfig {
        encryption_previous_root_key_files: vec![dir.path().join("old.key")],
        ..only_new
    };
    let encryption = keyrings(
        &both,
        Some(dir.path()),
        &None,
        &shutdown,
        &Default::default(),
    )
    .await
    .unwrap()
    .expect("keyrings");
    shutdown.cancel();
    let keys = encryption.keys.expect("a root key");
    assert!(keys.by_id("t1", t1).is_some(), "under the old root");
    assert!(keys.by_id("t2", t2).is_some(), "under the new root");
}

#[tokio::test]
async fn a_previous_root_key_that_does_not_load_stops_the_start() {
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    LocalCustody::generate()
        .unwrap()
        .save(&dir.path().join("root.key"))
        .unwrap();
    let config = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_root_key_file: Some(dir.path().join("root.key")),
        encryption_previous_root_key_files: vec![dir.path().join("missing.key")],
        ..BrokerConfig::default()
    };
    let err = keyrings(
        &config,
        Some(dir.path()),
        &None,
        &shutdown,
        &Default::default(),
    )
    .await
    .expect_err("refused");
    assert!(
        format!("{err:#}").contains("load the previous encryption root key"),
        "{err:#}"
    );
}
