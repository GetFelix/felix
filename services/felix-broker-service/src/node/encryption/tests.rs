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
async fn without_a_root_key_or_durable_storage_there_are_no_keyrings() {
    let shutdown = CancellationToken::new();
    let dir = tempfile::tempdir().unwrap();
    let config = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        ..BrokerConfig::default()
    };
    assert!(
        keyrings(
            &config,
            Some(dir.path()),
            &None,
            &shutdown,
            &Default::default()
        )
        .await
        .unwrap()
        .is_none()
    );

    let config = BrokerConfig {
        encryption_root_key_file: Some(dir.path().join("root.key")),
        ..config
    };
    assert!(
        keyrings(&config, None, &None, &shutdown, &Default::default())
            .await
            .unwrap()
            .is_none(),
        "nothing on disk to encrypt"
    );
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
    let keyrings = keyrings(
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
    assert!(keyrings.0.encrypts("t1"));
    assert!(!keyrings.0.encrypts("t2"));
}
