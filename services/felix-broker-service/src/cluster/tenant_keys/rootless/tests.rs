use felix_keys::LocalCustody;
use felix_storage::encryption::{KEYRING_FILE, KeyringSource, Keyrings};

use super::super::tests::{
    CLUSTER, answer, answer_at, parsed, sealed, serve, snapshot, source, store, tenant,
};
use super::super::write;
use super::*;

fn open(dir: &Path) -> Arc<RootlessTenants> {
    Arc::new(RootlessTenants::open(dir, Arc::default()).unwrap())
}

/// An answer that lists `tenants`, each with a key.
fn listing(tenants: &[&str], seq: u64) -> Answer {
    let root = LocalCustody::generate().unwrap();
    let tenants = tenants
        .iter()
        .map(|id| {
            let (key, _) = sealed(&root, CLUSTER, id);
            (*id, tenant(&[&key], &key))
        })
        .collect();
    parsed(&answer_at(&snapshot(tenants), seq))
}

fn refuses(tenants: &RootlessTenants, tenant: &str) -> bool {
    match tenants.status(tenant) {
        TenantStatus::NoRootKey => true,
        TenantStatus::Plaintext => false,
        other => panic!("{tenant}: {other:?}"),
    }
}

fn storage(root: &Path, tenants: &Arc<RootlessTenants>) -> felix_broker::DurableStorage {
    felix_broker::DurableStorage::open(root, log_config(Arc::clone(tenants) as _)).unwrap()
}

fn log_config(tenants: Arc<dyn TenantKeys>) -> felix_storage::log::LogConfig {
    felix_storage::log::LogConfig {
        keyrings: Some(Keyrings::new(KeyringSource::new(CLUSTER, tenants))),
        preallocate_segments: false,
        ..Default::default()
    }
}

/// Every file under `dir` with its bytes.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut out = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.extend(files(&path));
        } else {
            out.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    out
}

/// A tenant is refused from the moment a feed or an answer names it, and no
/// other tenant is.
#[test]
fn only_a_tenant_named_as_encrypting_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let status = Arc::new(Status::default());
    let tenants = Arc::new(RootlessTenants::open(dir.path(), Arc::clone(&status)).unwrap());
    status.attach(&tenants);
    assert_eq!(status.report().tenants_without_root_key, Some(0));
    assert!(!refuses(&tenants, "t1"));
    assert!(!dir.path().join(FILE_NAME).exists(), "nothing to keep");

    status.tenant_encrypts("t1", Some(2));
    tenants.take(&listing(&["t2"], 3));
    let refused = ["t1", "t2", "t3"].map(|id| refuses(&tenants, id));
    assert_eq!(refused, [true, true, false]);
    assert!(matches!(
        tenants.wrap_key("t1", None),
        WrapKey::NotYet(Wait::Status)
    ));
    assert_eq!(status.report().tenants_without_root_key, Some(2));
}

/// **An encrypting tenant's shards are refused, and what is on disk stays as
/// it is.** A plaintext shard made before the tenant had a key and a sealed
/// one made under a root key since removed are both left alone, and another
/// tenant is served.
#[tokio::test]
async fn a_refused_shard_on_disk_is_left_as_it_is() {
    let dir = tempfile::tempdir().unwrap();
    let tenants = open(dir.path());
    let data = tempfile::tempdir().unwrap();
    drop(
        storage(data.path(), &tenants)
            .open_stream("t1", "ns", "plain", 0)
            .unwrap(),
    );
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    let keyed = store(root);
    keyed
        .apply(&snapshot(vec![("t1", tenant(&[&key], &key))]))
        .unwrap();
    drop(
        felix_broker::DurableStorage::open(data.path(), log_config(keyed))
            .unwrap()
            .open_stream("t1", "ns", "sealed", 0)
            .unwrap(),
    );
    let before = files(data.path());
    assert!(before.keys().any(|path| path.ends_with(KEYRING_FILE)));

    tenants.encrypts("t1", Some(2));
    let storage = storage(data.path(), &tenants);
    for stream in ["plain", "sealed", "new"] {
        let Err(err) = storage.open_stream("t1", "ns", stream, 0) else {
            panic!("{stream}: opened without a root key");
        };
        assert!(
            matches!(err, felix_broker::BrokerError::TenantKeyUnavailable(_)),
            "{stream}: {err}"
        );
        if stream != "sealed" {
            assert!(err.to_string().contains("no encryption root key"), "{err}");
        }
    }
    assert_eq!(files(data.path()), before);
    storage.open_stream("t2", "ns", "plain", 0).unwrap();
}

/// A restart refuses the same tenants before the control plane has said
/// anything, and so does one that follows a start with a root key.
#[test]
fn a_restart_refuses_the_tenants_it_knew() {
    let dir = tempfile::tempdir().unwrap();
    open(dir.path()).encrypts("t1", Some(2));
    let (key, _) = sealed(&LocalCustody::generate().unwrap(), CLUSTER, "t2");
    write(dir.path(), &snapshot(vec![("t2", tenant(&[&key], &key))])).unwrap();
    let restarted = open(dir.path());
    assert!(refuses(&restarted, "t1"));
    assert!(refuses(&restarted, "t2"));
    assert!(!refuses(&restarted, "t3"));

    std::fs::write(dir.path().join(FILE_NAME), b"{").unwrap();
    let err = RootlessTenants::open(dir.path(), Arc::default())
        .map(|_| ())
        .unwrap_err();
    assert!(format!("{err:#}").contains(FILE_NAME), "{err:#}");
}

/// An answer that leaves a tenant out does not end its refusal; a deletion
/// does, on disk too.
#[test]
fn a_tenant_is_refused_until_it_is_deleted() {
    let dir = tempfile::tempdir().unwrap();
    let tenants = open(dir.path());
    tenants.take(&listing(&["t1"], 2));
    tenants.take(&listing(&[], 9));
    assert!(refuses(&tenants, "t1"), "an older export put back");
    tenants.deleted("t1");
    assert!(!refuses(&tenants, "t1"));
    assert!(!refuses(&open(dir.path()), "t1"));
}

/// A member that lags names a tenant that was deleted and made again without
/// a key. A later answer takes the name back, also after a restart.
#[test]
fn a_stale_name_after_a_deletion_is_taken_back() {
    let dir = tempfile::tempdir().unwrap();
    let mut tenants = open(dir.path());
    tenants.encrypts("t1", Some(5));
    tenants.deleted("t1");
    tenants.encrypts("t1", Some(5));
    for restart in [false, true] {
        if restart {
            tenants = open(dir.path());
        }
        tenants.take(&listing(&[], 4));
        tenants.take(&parsed(&answer(&snapshot(vec![]))));
        assert!(refuses(&tenants, "t1"), "taken back by an older answer");
    }
    tenants.take(&listing(&[], 5));
    assert!(!refuses(&tenants, "t1"));

    // Made again with a key: named at a later count, so it stays.
    tenants.encrypts("t1", Some(6));
    tenants.take(&listing(&[], 5));
    assert!(refuses(&tenants, "t1"));
}

/// Names that cannot be written hold in memory and are written with the next
/// answer.
#[test]
fn names_that_were_not_written_are_written_again() {
    let dir = tempfile::tempdir().unwrap();
    let tenants = open(dir.path());
    let in_the_way = dir.path().join(FILE_NAME).with_extension("tmp");
    std::fs::create_dir(&in_the_way).unwrap();
    tenants.take(&listing(&["t1"], 2));
    assert!(refuses(&tenants, "t1"));
    assert!(!dir.path().join(FILE_NAME).exists());
    std::fs::remove_dir(&in_the_way).unwrap();
    tenants.take(&listing(&["t1"], 2));
    assert!(refuses(&open(dir.path()), "t1"));
}

/// The key route is asked at the interval, so a tenant whose first key comes
/// with nothing new for a feed to list is heard of too. The status says
/// whether the control plane answers.
#[tokio::test]
async fn the_key_route_is_followed() {
    let dir = tempfile::tempdir().unwrap();
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![]))));
    let (base_url, _server) = serve(Arc::clone(&body)).await;
    let status = Arc::new(Status::default());
    let tenants = Arc::new(RootlessTenants::open(dir.path(), Arc::clone(&status)).unwrap());
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(follow(
        Arc::clone(&tenants),
        source(base_url, dir.path()),
        Duration::from_millis(10),
        shutdown.clone(),
    ));
    let (key, _) = sealed(&LocalCustody::generate().unwrap(), CLUSTER, "t1");
    *body.write() = answer(&snapshot(vec![("t1", tenant(&[&key], &key))]));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !refuses(&tenants, "t1") {
        assert!(tokio::time::Instant::now() < deadline, "never heard of");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(status.report().control_plane_reachable);
    shutdown.cancel();
    task.await.unwrap();
}
