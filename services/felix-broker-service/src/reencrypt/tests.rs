use base64::Engine as _;
use felix_keys::LocalCustody;
use felix_storage::encryption::{Keyrings, Named, TenantKeys, Wait, WrapKey, named_keys};
use felix_storage::log::{AppendOnlyLog as _, AppendRecord, LogConfig, ReadRange, ShardKey};

use super::*;
use crate::cluster::{controlplane_group, tenant_keys};
use crate::config::BrokerConfig;

/// A stopped broker's data directory under `dir`: a root key, the copy of
/// tenant `t1`'s key, and one sealed shard of `t1` whose data keys rotated
/// as it was written. Answers its config and the shard's directory.
///
/// The keys rotate by hand under a policy that never falls due, so no
/// rotation runs in the background to change the keyring after this returns.
async fn data_dir(dir: &Path) -> (BrokerConfig, PathBuf, Vec<String>) {
    let root = LocalCustody::generate().unwrap();
    root.save(&dir.join("root.key")).unwrap();
    controlplane_group::write(dir, "group-a").unwrap();
    let private = felix_keys::HybridPrivateKey::generate().unwrap();
    let sealed = felix_keys::SealedTenantKey::seal(
        &private,
        &root,
        &felix_keys::SealedTenantKey::context("group-a", "t1"),
    )
    .unwrap();
    let kid = sealed.id().to_string();
    tenant_keys::write(
        dir,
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
    let config = BrokerConfig {
        encryption_root_key_file: Some(dir.join("root.key")),
        ..BrokerConfig::default()
    };
    let store = crate::node::encryption::offline_keys(&config, dir)
        .unwrap()
        .unwrap()
        .store;
    // As a running broker would, with the control plane's answer.
    store
        .apply(&tenant_keys::read(dir).unwrap().unwrap())
        .unwrap();
    let source = KeyringSource::new("group-a", store as _).with_rotation(
        felix_storage::encryption::RotationPolicy {
            max_age: std::time::Duration::from_secs(1 << 40),
            max_bytes: u64::MAX,
        },
    );
    let provider = felix_storage::disk_log::DiskLogProvider::new(
        dir.join("shards"),
        LogConfig {
            segment_size_bytes: 4096,
            keyrings: Some(Keyrings::new(source)),
            ..LogConfig::default()
        },
    )
    .unwrap();
    let log = provider
        .open_shard(&ShardKey {
            tenant: "t1".into(),
            namespace: "ns".into(),
            stream: "s".into(),
            shard: 0,
        })
        .unwrap();
    let payloads: Vec<String> = (0..30)
        .map(|n| format!("payload-{n:03}-{}", "p".repeat(300)))
        .collect();
    let keys = log.config().keys.clone().expect("a sealed shard");
    for (n, payload) in payloads.iter().enumerate() {
        if n % 5 == 4 {
            keys.rotate().unwrap();
        }
        log.append(&[AppendRecord {
            payload: bytes::Bytes::copy_from_slice(payload.as_bytes()),
            timestamp_micros: 1,
            mark: Default::default(),
            publisher: None,
            headers: None,
        }])
        .await
        .unwrap();
    }
    let shard_dir = log.dir().to_path_buf();
    drop(log);
    provider.shutdown().await.unwrap();
    (config, shard_dir, payloads)
}

#[tokio::test]
async fn a_stopped_brokers_shards_are_sealed_again_under_one_new_key() {
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, payloads) = data_dir(dir.path()).await;
    let before = Keyring::load(&shard_dir)
        .unwrap()
        .unwrap()
        .key_ids()
        .count();
    assert!(before > 2, "the shard's keys rotated");

    let err = reencrypt(&config, dir.path(), &["nobody".to_string()]).unwrap_err();
    assert!(format!("{err:#}").contains("nobody"), "{err:#}");

    let ran = reencrypt(&config, dir.path(), &[]).unwrap();
    assert_eq!(
        ran,
        Ran {
            done: 1,
            ..Ran::default()
        }
    );
    let keyring = Keyring::load(&shard_dir).unwrap().unwrap();
    let ids: Vec<_> = keyring.key_ids().collect();
    assert_eq!(ids.len(), 1, "only the new key is left");
    assert_eq!(
        named_keys(&shard_dir).unwrap(),
        Named::Exactly([ids[0]].into())
    );

    // The broker opens it and reads every record back.
    let store = crate::node::encryption::offline_keys(&config, dir.path())
        .unwrap()
        .unwrap()
        .store;
    let provider = felix_storage::disk_log::DiskLogProvider::new(
        dir.path().join("shards"),
        LogConfig {
            keyrings: Some(Keyrings::new(KeyringSource::new("group-a", store as _))),
            ..LogConfig::default()
        },
    )
    .unwrap();
    let log = provider
        .open_shard(&ShardKey {
            tenant: "t1".into(),
            namespace: "ns".into(),
            stream: "s".into(),
            shard: 0,
        })
        .unwrap();
    let mut read = Vec::new();
    while read.len() < payloads.len() {
        let batch = log
            .read_range(ReadRange {
                start: read.len() as u64,
                max_bytes: 1 << 20,
            })
            .await
            .unwrap()
            .records;
        assert!(!batch.is_empty(), "read stalled at {}", read.len());
        read.extend(batch);
    }
    for (record, payload) in read.iter().zip(&payloads) {
        assert_eq!(&record.payload[..], payload.as_bytes());
    }
    drop(log);
    provider.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_running_broker_holds_the_lock_and_nothing_is_rewritten() {
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, _) = data_dir(dir.path()).await;
    let before = std::fs::read(shard_dir.join(felix_storage::encryption::KEYRING_FILE)).unwrap();
    let _running = crate::node::storage::lock_root(dir.path()).unwrap();
    assert!(reencrypt(&config, dir.path(), &[]).is_err());
    assert_eq!(
        std::fs::read(shard_dir.join(felix_storage::encryption::KEYRING_FILE)).unwrap(),
        before
    );
}

#[test]
fn without_a_root_key_there_is_nothing_to_reencrypt() {
    let dir = tempfile::tempdir().unwrap();
    let err = reencrypt(&BrokerConfig::default(), dir.path(), &[]).unwrap_err();
    assert!(format!("{err:#}").contains("no root key"), "{err:#}");
}

/// A shard directory beside `t1`'s whose keyring is wrapped to a tenant key
/// this data directory does not hold.
fn foreign_shard(root: &Path) -> PathBuf {
    let dir = root
        .join("shards")
        .join("gone")
        .join("ns")
        .join("s")
        .join("0");
    std::fs::create_dir_all(&dir).unwrap();
    let other = felix_keys::HybridPrivateKey::generate().unwrap();
    let (keyring, _) = Keyring::create(b"scope", other.public_key(), 0).unwrap();
    keyring.store(&dir).unwrap();
    dir
}

#[tokio::test]
async fn a_shard_of_an_unknown_tenant_fails_the_run_but_not_the_others() {
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, _) = data_dir(dir.path()).await;
    foreign_shard(dir.path());
    // An unreadable keyring is reported too, and the run goes on past it.
    let broken = dir.path().join("shards").join("broken");
    std::fs::create_dir_all(&broken).unwrap();
    std::fs::write(
        broken.join(felix_storage::encryption::KEYRING_FILE),
        b"junk",
    )
    .unwrap();

    let ran = reencrypt(&config, dir.path(), &[]).unwrap();
    assert_eq!(
        ran,
        Ran {
            done: 1,
            failed: 2,
            skipped: 0
        }
    );
    let keyring = Keyring::load(&shard_dir).unwrap().unwrap();
    assert_eq!(keyring.key_ids().count(), 1, "t1's shard was still done");
}

#[tokio::test]
async fn with_tenants_named_a_shard_of_an_unknown_tenant_is_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, _) = data_dir(dir.path()).await;
    foreign_shard(dir.path());

    let ran = reencrypt(&config, dir.path(), &["t1".to_string()]).unwrap();
    assert_eq!(
        ran,
        Ran {
            done: 1,
            failed: 0,
            skipped: 1
        }
    );
    let keyring = Keyring::load(&shard_dir).unwrap().unwrap();
    assert_eq!(keyring.key_ids().count(), 1);
}

#[tokio::test]
async fn with_tenants_named_an_unreadable_keyring_still_fails_the_run() {
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, _) = data_dir(dir.path()).await;
    // It may be t1's own shard, so its key may still be on disk.
    let broken = dir.path().join("shards").join("broken");
    std::fs::create_dir_all(&broken).unwrap();
    std::fs::write(
        broken.join(felix_storage::encryption::KEYRING_FILE),
        b"junk",
    )
    .unwrap();

    let ran = reencrypt(&config, dir.path(), &["t1".to_string()]).unwrap();
    assert_eq!(
        ran,
        Ran {
            done: 1,
            failed: 1,
            skipped: 0
        }
    );
    let keyring = Keyring::load(&shard_dir).unwrap().unwrap();
    assert_eq!(keyring.key_ids().count(), 1, "t1's shard was still done");
}

#[cfg(unix)]
#[tokio::test]
async fn a_directory_that_cannot_be_listed_fails_the_run_but_not_the_others() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, _) = data_dir(dir.path()).await;
    let locked = dir.path().join("shards").join("locked");
    std::fs::create_dir_all(locked.join("inside")).unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::read_dir(&locked).is_ok() {
        // Running as root: permissions do not stop a listing.
        std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
        return;
    }

    let ran = reencrypt(&config, dir.path(), &[]);
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert_eq!(
        ran.unwrap(),
        Ran {
            done: 1,
            failed: 1,
            skipped: 0
        }
    );
    let keyring = Keyring::load(&shard_dir).unwrap().unwrap();
    assert_eq!(keyring.key_ids().count(), 1);
}

/// Adds to the copy under `dir` a tenant `gone` whose key is sealed under a
/// root this broker no longer holds, as a deleted tenant's key is after a
/// root rotation.
fn tenant_under_another_root(dir: &Path) {
    let old_root = LocalCustody::generate().unwrap();
    let private = felix_keys::HybridPrivateKey::generate().unwrap();
    let sealed = felix_keys::SealedTenantKey::seal(
        &private,
        &old_root,
        &felix_keys::SealedTenantKey::context("group-a", "gone"),
    )
    .unwrap();
    let kid = sealed.id().to_string();
    let mut copy = tenant_keys::read(dir).unwrap().unwrap();
    copy.tenants.insert(
        "gone".to_string(),
        tenant_keys::Tenant {
            current: kid.clone(),
            keys: vec![tenant_keys::Sealed {
                kid,
                sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
            }],
            retired: Vec::new(),
        },
    );
    tenant_keys::write(dir, &copy).unwrap();
}

#[tokio::test]
async fn a_key_that_no_longer_opens_does_not_stop_the_other_tenants() {
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, _) = data_dir(dir.path()).await;
    tenant_under_another_root(dir.path());

    let ran = reencrypt(&config, dir.path(), &["t1".to_string()]).unwrap();
    assert_eq!(
        ran,
        Ran {
            done: 1,
            ..Ran::default()
        }
    );
    assert_eq!(
        Keyring::load(&shard_dir)
            .unwrap()
            .unwrap()
            .key_ids()
            .count(),
        1
    );
    let ran = reencrypt(&config, dir.path(), &[]).unwrap();
    assert_eq!(
        ran,
        Ran {
            done: 1,
            ..Ran::default()
        },
        "the tenant has no shards here, so nothing failed"
    );

    // Asked for by name, it cannot be done.
    let err = reencrypt(&config, dir.path(), &["gone".to_string()]).unwrap_err();
    assert!(format!("{err:#}").contains("does not open"), "{err:#}");
}

/// A copy restored from a backup names V2 current while the shard's keyring
/// is on V1. The copy is no answer, so the tool moves the data key only and
/// leaves the keyring on V1, where it still opens.
#[tokio::test]
async fn a_restored_copy_does_not_move_a_keyring_to_its_current_key() {
    let dir = tempfile::tempdir().unwrap();
    let (config, shard_dir, _) = data_dir(dir.path()).await;
    let v1 = Keyring::load(&shard_dir).unwrap().unwrap().tenant_key();
    let root = LocalCustody::load(&dir.path().join("root.key")).unwrap();
    let private = felix_keys::HybridPrivateKey::generate().unwrap();
    let v2 = felix_keys::SealedTenantKey::seal(
        &private,
        &root,
        &felix_keys::SealedTenantKey::context("group-a", "t1"),
    )
    .unwrap();
    let mut copy = tenant_keys::read(dir.path()).unwrap().unwrap();
    let t1 = copy.tenants.get_mut("t1").unwrap();
    t1.current = v2.id().to_string();
    t1.keys.push(tenant_keys::Sealed {
        kid: v2.id().to_string(),
        sealed: base64::engine::general_purpose::STANDARD.encode(v2.encode()),
    });
    tenant_keys::write(dir.path(), &copy).unwrap();

    // The copy is no answer. The hold on rewraps until a copy is written
    // also keeps V1 today, so check the fence itself.
    let offline = crate::node::encryption::offline_keys(&config, dir.path())
        .unwrap()
        .unwrap()
        .store;
    assert!(matches!(
        offline.wrap_key("t1", Some(v1)),
        WrapKey::NotYet(Wait::Answer)
    ));

    let ran = reencrypt(&config, dir.path(), &[]).unwrap();
    assert_eq!(ran.done, 1, "{ran:?}");
    let keyring = Keyring::load(&shard_dir).unwrap().unwrap();
    assert_eq!(keyring.tenant_key(), v1, "the keyring stays on V1");
    assert_eq!(keyring.key_ids().count(), 1);
    let store = crate::node::encryption::offline_keys(&config, dir.path())
        .unwrap()
        .unwrap()
        .store;
    KeyringSource::new("group-a", store as _)
        .open(&shard_dir, "t1")
        .unwrap()
        .expect("opens under V1");
}
