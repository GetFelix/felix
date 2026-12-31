use std::path::Path;

use axum::extract::State;
use axum::{Json, Router, routing::get};
use felix_keys::LocalCustody;
use tokio::net::TcpListener;

use super::answers::FILE_NAME;
use super::*;
use crate::test_support::{spawn_axum_with_shutdown, wait_for_listen};

mod registered_root_key;
mod retire;

pub(super) const CLUSTER: &str = "group-a";

/// A key for `tenant`, sealed as the control plane seals it.
pub(super) fn sealed(root: &LocalCustody, cluster: &str, tenant: &str) -> (Sealed, KeyId) {
    let private = HybridPrivateKey::generate().unwrap();
    let key =
        SealedTenantKey::seal(&private, root, &SealedTenantKey::context(cluster, tenant)).unwrap();
    let id = key.id();
    (
        Sealed {
            kid: id.to_string(),
            sealed: base64::engine::general_purpose::STANDARD.encode(key.encode()),
        },
        id,
    )
}

pub(super) fn tenant(keys: &[&Sealed], current: &Sealed) -> Tenant {
    Tenant {
        current: current.kid.clone(),
        keys: keys.iter().map(|key| (*key).clone()).collect(),
        retired: Vec::new(),
    }
}

pub(super) fn snapshot(tenants: Vec<(&str, Tenant)>) -> Snapshot {
    Snapshot {
        tenants: tenants
            .into_iter()
            .map(|(id, tenant)| (id.to_string(), tenant))
            .collect(),
    }
}

/// What `store` says of a keyring of `tenant` on some other version than the
/// current one.
pub(super) fn older_keyring(store: &TenantKeyStore, tenant: &str) -> WrapKey {
    let other = HybridPrivateKey::generate().unwrap().public_key().id();
    store.wrap_key(tenant, Some(other))
}

pub(super) fn store(root: LocalCustody) -> Arc<TenantKeyStore> {
    let store = TenantKeyStore::new(Arc::new(root), CLUSTER);
    store.seal_when(|| true);
    Arc::new(store)
}

#[test]
fn no_new_keyring_is_made_until_sealing_is_allowed_but_old_ones_open() {
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "t1");
    let store = TenantKeyStore::new(Arc::new(root), CLUSTER);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&key], &key))]))
        .unwrap();
    assert!(store.current("t1").is_none(), "no gate yet");
    assert!(store.by_id("t1", id).is_some(), "a keyring on disk opens");

    let allowed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = Arc::clone(&allowed);
    store.seal_when(move || gate.load(std::sync::atomic::Ordering::Acquire));
    assert!(store.current("t1").is_none(), "fleet has not finalized");
    allowed.store(true, std::sync::atomic::Ordering::Release);
    assert_eq!(store.current("t1").unwrap().public_key().id(), id);

    store.seal_when(|| false);
    assert!(store.current("t1").is_some(), "the first gate stays");
}

#[test]
fn a_rotation_adds_a_current_key_and_keeps_the_old_one() {
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    assert!(store.current("t1").is_none(), "no key before any snapshot");

    store
        .apply(&snapshot(vec![("t1", tenant(&[&first], &first))]))
        .unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), first_id);

    store
        .apply(&snapshot(vec![("t1", tenant(&[&first, &second], &second))]))
        .unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), second_id);
    assert_eq!(
        store.by_id("t1", first_id).unwrap().public_key().id(),
        first_id,
        "a keyring wrapped before the rotation still opens"
    );
    assert!(store.current("t2").is_none());
    assert!(store.by_id("t2", first_id).is_none(), "keys are per tenant");
}

#[test]
fn a_rewrap_pass_after_a_rotation_rewraps_open_keyrings_and_reports_none_left_behind() {
    use felix_storage::encryption::KeyringSource;
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let status = store.status_handle();
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first], &first))]))
        .unwrap();

    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    let keys = source
        .open(&dir.path().join("shard"), "t1")
        .unwrap()
        .unwrap();
    assert_eq!(keys.wrapped_to(), Some(first_id));
    let data_keys = keys.current().key_ids().collect::<Vec<_>>();

    store.rewrap(Arc::clone(&source));
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        store
            .apply(&snapshot(vec![("t1", tenant(&[&first, &second], &second))]))
            .unwrap();
        store.rewrap_open_shards();
    });
    assert_eq!(
        keys.wrapped_to(),
        Some(second_id),
        "rewrapped by the refresh"
    );
    assert_eq!(
        keys.current().key_ids().collect::<Vec<_>>(),
        data_keys,
        "a rewrap keeps the data keys"
    );
    assert_eq!(status.report().keyrings_on_older_keys, 0);
    assert!(
        handle
            .render()
            .contains("felix_tenant_keys_keyrings_on_older_keys 0"),
        "{}",
        handle.render()
    );
}

/// A census that counts a closed shard on an older key asks for a pass at
/// rest, and that pass rewraps it to the current key.
#[tokio::test]
async fn a_closed_shard_on_an_older_key_is_rewrapped_at_rest() {
    use felix_storage::encryption::KeyringSource;
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first], &first))]))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let shard = dir.path().join("shard");
    let source = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    drop(source.open(&shard, "t1").unwrap().unwrap());
    store.rewrap(Arc::clone(&source));
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first, &second], &second))]))
        .unwrap();
    assert_eq!(store.tenant_of(first_id).as_deref(), Some("t1"));

    // Nothing open: the pass over open shards has nothing to do.
    store.rewrap_open_shards();
    take_census(&store, &[dir.path().to_path_buf()]).await;
    assert!(store.at_rest_wanted.load(Ordering::Acquire));
    store.rewrap_at_rest(&[dir.path().to_path_buf()], &|| false);

    let fresh = KeyringSource::new(CLUSTER, Arc::clone(&store) as _);
    let keys = fresh.open(&shard, "t1").unwrap().unwrap();
    assert_eq!(keys.wrapped_to(), Some(second_id));
}

/// No keyring is rewrapped to a new current key until the copy in the data
/// directory holds it: after a crash in between, a start with the control
/// plane down could not open a keyring wrapped to a key the copy lacks.
#[tokio::test]
async fn no_keyring_moves_to_a_new_key_before_the_copy_holds_it() {
    use felix_storage::encryption::{Keyring, KeyringSource};
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first], &first))]))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    let open = source
        .open(&dir.path().join("open"), "t1")
        .unwrap()
        .unwrap();
    let closed = dir.path().join("closed");
    drop(source.open(&closed, "t1").unwrap().unwrap());
    store.rewrap(Arc::clone(&source));
    let shutdown = CancellationToken::new();
    let task = tokio::spawn(rewraps(
        Arc::clone(&store),
        vec![dir.path().to_path_buf()],
        shutdown.clone(),
    ));
    let closed_on = || Keyring::load(&closed).unwrap().unwrap().tenant_key();

    let rotated = snapshot(vec![("t1", tenant(&[&first, &second], &second))]);
    let (opened, errors) = store.open_keys(&rotated, &Kept::default());
    assert!(errors.is_empty());
    // A wake from elsewhere, such as an open that could not rewrap.
    store.rewrap_wanted.notify_one();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(open.wrapped_to(), Some(first_id));
    assert_eq!(closed_on(), first_id);

    store.use_keys(opened, None, true);
    let deadline = Instant::now() + Duration::from_secs(10);
    while (open.wrapped_to(), closed_on()) != (Some(second_id), second_id) {
        assert!(Instant::now() < deadline, "not rewrapped once written");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    shutdown.cancel();
    task.await.unwrap();
}

/// A census that counts only keyrings no pass can rewrap asks for no walk.
#[cfg(unix)]
#[tokio::test]
async fn a_census_asks_for_no_walk_it_cannot_help() {
    use felix_storage::encryption::KeyringSource;
    let root = LocalCustody::generate().unwrap();
    let (first, _) = sealed(&root, CLUSTER, "t1");
    let (second, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first], &first))]))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    drop(
        source
            .open(&dir.path().join("orders"), "t1")
            .unwrap()
            .unwrap(),
    );
    store.rewrap(Arc::clone(&source));
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first, &second], &second))]))
        .unwrap();
    // A link the pass does not follow: the keyring behind it stays.
    std::fs::rename(dir.path().join("orders"), dir.path().join("elsewhere")).unwrap();
    let roots = vec![dir.path().join("root")];
    std::fs::create_dir_all(&roots[0]).unwrap();
    std::os::unix::fs::symlink(dir.path().join("elsewhere"), roots[0].join("orders")).unwrap();

    take_census(&store, &roots).await;
    assert!(store.at_rest_wanted.swap(false, Ordering::AcqRel));
    store.rewrap_at_rest(&roots, &|| false);
    take_census(&store, &roots).await;
    assert!(
        !store.at_rest_wanted.load(Ordering::Acquire),
        "a walk was asked for a keyring no walk reaches"
    );
}

/// Another tenant's newest key does not open here: the copy names it current
/// all the same, that tenant keeps the key it had, and this one's new key is
/// used.
#[tokio::test]
async fn a_tenant_whose_newest_key_did_not_open_holds_back_no_rewraps() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let other_root = LocalCustody::generate().unwrap();
    let (k1, _) = sealed(&root, CLUSTER, "t1");
    let (k2, k2_id) = sealed(&root, CLUSTER, "t1");
    let (j1, j1_id) = sealed(&root, CLUSTER, "t2");
    let (j2, _) = sealed(&other_root, CLUSTER, "t2");
    let store = store(root);
    let first = answer(&snapshot(vec![
        ("t1", tenant(&[&k1], &k1)),
        ("t2", tenant(&[&j1], &j1)),
    ]));
    let mut answers = started(&store, dir.path(), first).await;
    let next = answer(&snapshot(vec![
        ("t1", tenant(&[&k1, &k2], &k2)),
        ("t2", tenant(&[&j1, &j2], &j2)),
    ]));
    answers.take(parsed(&next)).await.unwrap_err();
    assert_eq!(
        read(dir.path()).unwrap().unwrap().tenants["t2"].current,
        j2.kid
    );
    assert_eq!(store.current("t2").unwrap().public_key().id(), j1_id);
    match older_keyring(&store, "t1") {
        WrapKey::This(key) => assert_eq!(key.public_key().id(), k2_id),
        _ => panic!("one tenant's unopened key held back every rewrap"),
    }
}

/// A shard that opens while a new current key is not yet in the copy opens
/// on its keyring as it is, and is rewrapped once the copy holds the key.
#[test]
fn an_open_does_not_rewrap_before_the_copy_holds_the_key() {
    use felix_storage::encryption::KeyringSource;
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first], &first))]))
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let shard = dir.path().join("shard");
    drop(
        KeyringSource::new(CLUSTER, Arc::clone(&store) as _)
            .open(&shard, "t1")
            .unwrap()
            .unwrap(),
    );
    let rotated = snapshot(vec![("t1", tenant(&[&first, &second], &second))]);
    let (opened, errors) = store.open_keys(&rotated, &Kept::default());
    assert!(errors.is_empty());
    let keys = KeyringSource::new(CLUSTER, Arc::clone(&store) as _)
        .open(&shard, "t1")
        .unwrap()
        .unwrap();
    assert_eq!(keys.wrapped_to(), Some(first_id));
    drop(keys);

    store.use_keys(opened, None, true);
    let keys = KeyringSource::new(CLUSTER, Arc::clone(&store) as _)
        .open(&shard, "t1")
        .unwrap()
        .unwrap();
    assert_eq!(keys.wrapped_to(), Some(second_id));
}

/// The walk is asked for by version: a keyring that newly needs a walk is
/// not hidden by one on another version that no longer does.
#[cfg(unix)]
#[tokio::test]
async fn a_census_compares_what_a_walk_left_by_version() {
    use felix_storage::encryption::KeyringSource;
    let root = LocalCustody::generate().unwrap();
    let (k1, _) = sealed(&root, CLUSTER, "t1");
    let (k2, _) = sealed(&root, CLUSTER, "t1");
    let (j1, _) = sealed(&root, CLUSTER, "t2");
    let (j2, _) = sealed(&root, CLUSTER, "t2");
    let store = store(root);
    let before = snapshot(vec![
        ("t1", tenant(&[&k1], &k1)),
        ("t2", tenant(&[&j1], &j1)),
    ]);
    store.apply(&before).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let source = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    drop(
        source
            .open(&dir.path().join("t1-orders"), "t1")
            .unwrap()
            .unwrap(),
    );
    drop(
        source
            .open(&dir.path().join("t2-orders"), "t2")
            .unwrap()
            .unwrap(),
    );
    store.rewrap(Arc::clone(&source));
    let after = snapshot(vec![
        ("t1", tenant(&[&k1, &k2], &k2)),
        ("t2", tenant(&[&j1, &j2], &j2)),
    ]);
    store.apply(&after).unwrap();
    let roots = vec![dir.path().join("root")];
    std::fs::create_dir_all(&roots[0]).unwrap();
    // t1's shard is reached only through a link, which no walk follows.
    std::os::unix::fs::symlink(dir.path().join("t1-orders"), roots[0].join("t1-orders")).unwrap();
    take_census(&store, &roots).await;
    assert!(store.at_rest_wanted.swap(false, Ordering::AcqRel));
    store.rewrap_at_rest(&roots, &|| false);

    // The link goes, and a closed t2 shard on its older key arrives: as
    // many keyrings as the walk left, on another version.
    std::fs::remove_file(roots[0].join("t1-orders")).unwrap();
    std::fs::rename(dir.path().join("t2-orders"), roots[0].join("t2-orders")).unwrap();
    take_census(&store, &roots).await;
    assert!(
        store.at_rest_wanted.load(Ordering::Acquire),
        "a closed shard on an older key waits for the next key change"
    );
}

#[test]
fn a_tenant_no_longer_listed_keeps_encrypting() {
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&key], &key))]))
        .unwrap();
    store.apply(&Snapshot::default()).unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), id);
    assert!(
        matches!(store.status("t1"), TenantStatus::Encrypts),
        "an empty answer must not turn a new shard of the tenant into plaintext"
    );
    assert!(store.by_id("t1", id).is_some());
}

#[test]
fn a_tenant_the_store_has_not_heard_of_is_unknown_until_the_control_plane_says() {
    let store = store(LocalCustody::generate().unwrap());
    assert!(matches!(store.status("new"), TenantStatus::Unknown));
    assert!(store.unresolved.lock().contains("new"), "asked about");
    store.mark_plaintext("new", store.generation());
    assert!(matches!(store.status("new"), TenantStatus::Plaintext));
}

#[test]
fn a_key_sealed_for_another_cluster_or_tenant_is_refused_and_the_tenant_keeps_its_keys() {
    let root = LocalCustody::generate().unwrap();
    let (good, good_id) = sealed(&root, CLUSTER, "t1");
    let (other_cluster, _) = sealed(&root, "group-b", "t1");
    let (other_tenant, _) = sealed(&root, CLUSTER, "t2");
    let (fine, fine_id) = sealed(&root, CLUSTER, "t3");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&good], &good))]))
        .unwrap();

    for bad in [&other_cluster, &other_tenant] {
        let errors = store
            .apply(&snapshot(vec![
                ("t1", tenant(&[&good, bad], bad)),
                ("t3", tenant(&[&fine], &fine)),
            ]))
            .unwrap_err();
        assert_eq!(errors.len(), 1, "{errors:?}");
        assert!(
            format!("{:#}", errors[0]).contains("does not open"),
            "{:#}",
            errors[0]
        );
        assert_eq!(
            store.current("t1").unwrap().public_key().id(),
            good_id,
            "t1 is taken whole or not at all"
        );
        assert_eq!(
            store.current("t3").unwrap().public_key().id(),
            fine_id,
            "other tenants are still taken"
        );
    }
}

#[test]
fn a_listed_tenant_whose_key_does_not_open_is_unknown_until_it_does() {
    let root = LocalCustody::generate().unwrap();
    let (good, good_id) = sealed(&root, CLUSTER, "t1");
    let (other_cluster, _) = sealed(&root, "group-b", "t1");
    let store = store(root);

    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    store.mark_plaintext("t1", store.generation());
    assert!(matches!(store.status("t1"), TenantStatus::Plaintext));
    store
        .apply(&snapshot(vec![(
            "t1",
            tenant(&[&other_cluster], &other_cluster),
        )]))
        .unwrap_err();
    assert!(
        matches!(store.status("t1"), TenantStatus::Unknown),
        "a tenant that encrypts but whose key is not held must not read as plaintext"
    );
    assert!(matches!(store.status("t2"), TenantStatus::Unknown));

    store
        .apply(&snapshot(vec![("t1", tenant(&[&good], &good))]))
        .unwrap();
    assert_eq!(
        store.status("t1"),
        TenantStatus::Encrypts,
        "t1 encrypts once its key opens"
    );
    assert_eq!(store.current("t1").unwrap().public_key().id(), good_id);

    store
        .apply(&snapshot(vec![(
            "t1",
            tenant(&[&good, &other_cluster], &other_cluster),
        )]))
        .unwrap_err();
    assert!(
        matches!(store.status("t1"), TenantStatus::Encrypts),
        "a failed rotation keeps the key it had"
    );

    store.apply(&snapshot(vec![])).unwrap();
    assert!(
        matches!(store.status("t1"), TenantStatus::Encrypts),
        "a tenant left out of an answer keeps encrypting"
    );
}

#[test]
fn a_key_under_another_root_is_refused() {
    let other = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&other, CLUSTER, "t1");
    let store = store(LocalCustody::generate().unwrap());
    assert!(
        store
            .apply(&snapshot(vec![("t1", tenant(&[&key], &key))]))
            .is_err()
    );
    assert!(store.current("t1").is_none());
}

#[test]
fn a_kid_that_is_not_the_sealed_keys_id_is_refused() {
    let root = LocalCustody::generate().unwrap();
    let (mut key, _) = sealed(&root, CLUSTER, "t1");
    let (other, _) = sealed(&root, CLUSTER, "t1");
    key.kid = other.kid.clone();
    let store = store(root);
    let errors = store
        .apply(&snapshot(vec![("t1", tenant(&[&key], &key))]))
        .unwrap_err();
    assert!(
        format!("{:#}", errors[0]).contains("is sealed as"),
        "{:#}",
        errors[0]
    );
    assert!(store.current("t1").is_none());
}

#[test]
fn a_current_key_that_is_not_listed_is_refused() {
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    let (missing, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    assert!(
        store
            .apply(&snapshot(vec![("t1", tenant(&[&key], &missing))]))
            .is_err()
    );
    assert!(store.current("t1").is_none());
}

#[test]
fn the_copy_round_trips_and_a_missing_one_is_none() {
    let dir = tempfile::tempdir().unwrap();
    assert!(read(dir.path()).unwrap().is_none());
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    let snapshot = snapshot(vec![("t1", tenant(&[&key], &key))]);
    write(dir.path(), &snapshot).unwrap();
    assert_eq!(read(dir.path()).unwrap(), Some(snapshot));
    std::fs::write(dir.path().join(FILE_NAME), b"not json").unwrap();
    assert!(
        read(dir.path()).is_err(),
        "a damaged copy is not taken as none"
    );
}

/// The control plane's answer, with the fields the broker ignores.
pub(super) fn answer(snapshot: &Snapshot) -> serde_json::Value {
    let mut value = serde_json::to_value(snapshot).unwrap();
    for tenant in value["tenants"].as_object_mut().unwrap().values_mut() {
        for key in tenant["keys"].as_array_mut().unwrap() {
            key["created_at_secs"] = serde_json::json!(1);
        }
    }
    value
}

/// `body` as the refresher reads it off the wire.
pub(super) fn parsed(body: &serde_json::Value) -> Answer {
    serde_json::from_value(body.clone()).unwrap()
}

/// What takes the answers for `store` and the copy in `dir`, before any.
pub(super) fn answers(store: &Arc<TenantKeyStore>, dir: &Path) -> Answers {
    Answers::open(Arc::clone(store), dir.to_owned()).unwrap()
}

/// [`answers`] after a start that the control plane answered with `body`.
pub(super) async fn started(
    store: &Arc<TenantKeyStore>,
    dir: &Path,
    body: serde_json::Value,
) -> Answers {
    let mut answers = answers(store, dir);
    answers.start(parsed(&body)).await.unwrap();
    answers
}

/// The control plane's address, and what stops it when dropped.
pub(super) async fn serve(
    body: Arc<RwLock<serde_json::Value>>,
) -> (String, tokio::sync::oneshot::Sender<()>) {
    async fn keys(State(body): State<Arc<RwLock<serde_json::Value>>>) -> Json<serde_json::Value> {
        Json(body.read().clone())
    }
    async fn one(
        State(body): State<Arc<RwLock<serde_json::Value>>>,
        axum::extract::Path(tenant): axum::extract::Path<String>,
    ) -> Result<Json<serde_json::Value>, axum::http::StatusCode> {
        let body = body.read();
        body["tenants"]
            .get(&tenant)
            .cloned()
            .map(Json)
            .ok_or(axum::http::StatusCode::NOT_FOUND)
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, _server) = spawn_axum_with_shutdown(
        listener,
        Router::new()
            .route("/v1/encryption-keys", get(keys))
            .route("/v1/tenants/{tenant}/encryption-keys", get(one))
            .with_state(body),
    );
    wait_for_listen(addr).await.unwrap();
    (format!("http://{addr}"), stop)
}

pub(super) fn source(base_url: String, root: &Path) -> Source {
    Source {
        client: crate::cluster::controlplane_client::build().unwrap(),
        base_url,
        credential: None,
        root: root.to_owned(),
    }
}

#[tokio::test]
async fn a_start_takes_the_control_planes_keys_and_keeps_a_copy() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "t1");
    let expected = snapshot(vec![("t1", tenant(&[&key], &key))]);
    let (base_url, _stop) = serve(Arc::new(RwLock::new(answer(&expected)))).await;
    let store = store(root);
    load(&store, &source(base_url, dir.path())).await.unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), id);
    assert_eq!(read(dir.path()).unwrap(), Some(expected));
}

#[tokio::test]
async fn a_start_without_the_control_plane_uses_the_copy() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "t1");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&key], &key))])).unwrap();
    // Nothing listens there.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let store = store(root);
    load(&store, &source(base_url, dir.path())).await.unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), id);
}

#[tokio::test]
async fn a_start_whose_keys_do_not_open_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let other = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&other, CLUSTER, "t1");
    let (base_url, _stop) = serve(Arc::new(RwLock::new(answer(&snapshot(vec![(
        "t1",
        tenant(&[&key], &key),
    )])))))
    .await;
    let store = store(LocalCustody::generate().unwrap());
    let err = load(&store, &source(base_url, dir.path()))
        .await
        .err()
        .unwrap();
    assert!(format!("{err:#}").contains("do not open"), "{err:#}");
}

#[tokio::test]
async fn a_refresh_takes_a_rotation_and_stops_on_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (first, _) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![(
        "t1",
        tenant(&[&first], &first),
    )]))));
    let (base_url, _stop) = serve(Arc::clone(&body)).await;
    let store = store(root);
    let answers = load(&store, &source(base_url.clone(), dir.path()))
        .await
        .unwrap();

    let rotated = snapshot(vec![("t1", tenant(&[&first, &second], &second))]);
    *body.write() = answer(&rotated);
    let shutdown = CancellationToken::new();
    let follower = tokio::spawn(follow(
        Arc::clone(&store),
        answers,
        source(base_url, dir.path()),
        Duration::from_millis(10),
        shutdown.clone(),
    ));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    // The copy is written just after the keys are taken.
    while store.current("t1").unwrap().public_key().id() != second_id
        || read(dir.path()).unwrap().as_ref() != Some(&rotated)
    {
        assert!(tokio::time::Instant::now() < deadline, "rotation not taken");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(1), follower)
        .await
        .expect("stops on shutdown")
        .unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_rewrap_that_failed_is_retried_after_an_unchanged_refresh() {
    use felix_storage::encryption::KeyringSource;
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![(
        "t1",
        tenant(&[&first], &first),
    )]))));
    let (base_url, _stop) = serve(Arc::clone(&body)).await;
    let store = store(root);
    let status = store.status_handle();
    let answers = load(&store, &source(base_url.clone(), dir.path()))
        .await
        .unwrap();
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));
    let shard = dir.path().join("shard");
    let keys = shards.open(&shard, "t1").unwrap().unwrap();
    assert_eq!(keys.wrapped_to(), Some(first_id));

    // The keyring cannot be stored while its directory is read-only, so the
    // rewrap after the rotation fails.
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o555)).unwrap();
    *body.write() = answer(&snapshot(vec![("t1", tenant(&[&first, &second], &second))]));
    let shutdown = CancellationToken::new();
    let follower = tokio::spawn(follow(
        Arc::clone(&store),
        answers,
        source(base_url, dir.path()),
        Duration::from_millis(10),
        shutdown.clone(),
    ));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while status.report().keyrings_on_older_keys != 1 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "rewrap did not fail"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(keys.wrapped_to(), Some(first_id));

    // Every refresh from here on answers the same keys.
    std::fs::set_permissions(&shard, std::fs::Permissions::from_mode(0o755)).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while status.report().keyrings_on_older_keys != 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the failed rewrap was not tried again"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(keys.wrapped_to(), Some(second_id));
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(1), follower)
        .await
        .expect("stops on shutdown")
        .unwrap();
}

#[test]
fn before_the_fleet_seals_every_tenant_is_plaintext() {
    let root = LocalCustody::generate().unwrap();
    let (good, _) = sealed(&root, CLUSTER, "t1");
    let (other_cluster, _) = sealed(&root, "group-b", "t2");
    let store = TenantKeyStore::new(Arc::new(root), CLUSTER);
    store
        .apply(&snapshot(vec![
            ("t1", tenant(&[&good], &good)),
            ("t2", tenant(&[&other_cluster], &other_cluster)),
        ]))
        .unwrap_err();
    let ready = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = Arc::clone(&ready);
    store.seal_when(move || gate.load(std::sync::atomic::Ordering::SeqCst));
    for tenant in ["t1", "t2"] {
        assert!(
            matches!(store.status(tenant), TenantStatus::Plaintext),
            "{tenant}: no keyring is made, so none is needed to open"
        );
    }
    ready.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(store.status("t1"), TenantStatus::Encrypts));
    assert!(matches!(store.status("t2"), TenantStatus::Unknown));
}

#[test]
fn before_the_gate_is_set_every_tenant_is_unknown_and_nothing_opens() {
    use felix_storage::encryption::KeyringSource;
    let root = LocalCustody::generate().unwrap();
    let (good, _) = sealed(&root, CLUSTER, "t1");
    let store = Arc::new(TenantKeyStore::new(Arc::new(root), CLUSTER));
    store
        .apply(&snapshot(vec![("t1", tenant(&[&good], &good))]))
        .unwrap();
    for tenant in ["t1", "never-heard-of"] {
        assert!(
            matches!(store.status(tenant), TenantStatus::Unknown),
            "{tenant}: a log that opens before the gate is set must be refused"
        );
    }
    let dir = tempfile::tempdir().unwrap();
    let shard = dir.path().join("shard");
    let source = KeyringSource::new(CLUSTER, store);
    let err = source.open(&shard, "t1").unwrap_err();
    assert!(
        matches!(
            err,
            felix_storage::encryption::KeyringError::UnknownTenantKey(_)
        ),
        "{err}"
    );
    assert!(!shard.exists(), "a refused open creates nothing");
}

#[tokio::test]
async fn a_start_whose_control_plane_lost_a_tenant_keeps_it_encrypting_and_the_copy_whole() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "t1");
    let before = snapshot(vec![("t1", tenant(&[&key], &key))]);
    write(dir.path(), &before).unwrap();
    let (base_url, _stop) = serve(Arc::new(RwLock::new(answer(&Snapshot::default())))).await;
    let store = store(root);
    load(&store, &source(base_url, dir.path())).await.unwrap();
    assert_eq!(
        store.status("t1"),
        TenantStatus::Encrypts,
        "a tenant that encrypted must still encrypt"
    );
    assert_eq!(store.current("t1").unwrap().public_key().id(), id);
    assert_eq!(read(dir.path()).unwrap(), Some(before), "copy kept whole");
}

#[tokio::test]
async fn a_refresh_that_drops_a_tenant_leaves_it_sealed_and_the_copy_unchanged() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "t1");
    let (other, other_id) = sealed(&root, CLUSTER, "t2");
    let full = snapshot(vec![
        ("t1", tenant(&[&key], &key)),
        ("t2", tenant(&[&other], &other)),
    ]);
    let body = Arc::new(RwLock::new(answer(&full)));
    let (base_url, _stop) = serve(Arc::clone(&body)).await;
    let store = store(root);
    let answers = load(&store, &source(base_url.clone(), dir.path()))
        .await
        .unwrap();

    // The control plane now lists only t2.
    *body.write() = answer(&snapshot(vec![("t2", tenant(&[&other], &other))]));
    let shutdown = CancellationToken::new();
    let follower = tokio::spawn(follow(
        Arc::clone(&store),
        answers,
        source(base_url, dir.path()),
        Duration::from_millis(10),
        shutdown.clone(),
    ));
    tokio::time::sleep(Duration::from_millis(300)).await;
    shutdown.cancel();
    follower.await.unwrap();
    assert_eq!(
        store.status("t1"),
        TenantStatus::Encrypts,
        "a dropped tenant must keep encrypting"
    );
    assert_eq!(store.current("t1").unwrap().public_key().id(), id);
    assert_eq!(store.current("t2").unwrap().public_key().id(), other_id);
    assert_eq!(read(dir.path()).unwrap(), Some(full), "copy unchanged");
}

#[tokio::test]
async fn a_tenant_made_after_the_start_gets_no_plaintext_shard_while_it_is_unknown() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "keyed");
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![]))));
    let (base_url, _stop) = serve(Arc::clone(&body)).await;
    let store = store(root);
    let answers = load(&store, &source(base_url.clone(), dir.path()))
        .await
        .unwrap();
    let shutdown = CancellationToken::new();
    // A long interval: only the wake can resolve the tenant in time.
    let follower = tokio::spawn(follow(
        Arc::clone(&store),
        answers,
        source(base_url, dir.path()),
        Duration::from_secs(3600),
        shutdown.clone(),
    ));

    // Created, and given a key, since the start.
    *body.write() = answer(&snapshot(vec![("keyed", tenant(&[&key], &key))]));
    assert!(
        matches!(store.status("keyed"), TenantStatus::Unknown),
        "refused, not plaintext, in the window"
    );
    assert!(matches!(store.status("bare"), TenantStatus::Unknown));
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match (store.status("keyed"), store.status("bare")) {
            (TenantStatus::Encrypts, TenantStatus::Plaintext) => {
                assert_eq!(store.current("keyed").unwrap().public_key().id(), id);
                break;
            }
            _ => {
                assert!(tokio::time::Instant::now() < deadline, "never resolved");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
    // The copy is written just after the keys are taken.
    while !read(dir.path())
        .unwrap()
        .is_some_and(|copy| copy.tenants.contains_key("keyed"))
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the new key is kept in the copy"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    shutdown.cancel();
    follower.await.unwrap();
}

#[test]
fn a_none_from_before_a_listing_does_not_make_a_tenant_plaintext() {
    let root = LocalCustody::generate().unwrap();
    let (other_cluster, _) = sealed(&root, "group-b", "t1");
    let store = store(root);

    // The per-tenant fetch got 404; then a full snapshot listed the tenant
    // with a key that did not open; then the 404 is acted on.
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    store
        .apply(&snapshot(vec![(
            "t1",
            tenant(&[&other_cluster], &other_cluster),
        )]))
        .unwrap_err();
    store.mark_plaintext("t1", store.generation());
    assert!(
        matches!(store.status("t1"), TenantStatus::Unknown),
        "a listed tenant is never plaintext on a stale answer"
    );
}

#[test]
fn refused_tenants_are_counted_until_the_control_plane_answers_for_them() {
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let status = store.status_handle();
    let recorder = metrics_exporter_prometheus::PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    metrics::with_local_recorder(&recorder, || {
        assert_eq!(status.report().unresolved_tenants, 0);
        assert!(status.report().control_plane_reachable);

        store.status("t1");
        store.status("t1");
        store.status("t2");
        assert_eq!(status.report().unresolved_tenants, 2, "counted once each");
        status.reached(false);
        assert!(!status.report().control_plane_reachable);

        store
            .apply(&snapshot(vec![("t1", tenant(&[&key], &key))]))
            .unwrap();
        store.mark_plaintext("t2", store.generation());
        assert_eq!(status.report().unresolved_tenants, 0);
    });
    assert!(
        handle
            .render()
            .contains("felix_tenant_keys_unresolved_tenants 0"),
        "{}",
        handle.render()
    );
}

#[tokio::test]
async fn one_tenant_that_will_not_resolve_does_not_stop_another_tenants_rotation() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let other_root = LocalCustody::generate().unwrap();
    let (first, _) = sealed(&root, CLUSTER, "t2");
    let (second, second_id) = sealed(&root, CLUSTER, "t2");
    let (broken, _) = sealed(&other_root, CLUSTER, "bad");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t2", tenant(&[&first], &first))]))
        .unwrap();
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![
        ("t2", tenant(&[&first, &second], &second)),
        ("bad", tenant(&[&broken], &broken)),
    ]))));
    let (base_url, _stop) = serve(body).await;
    let answers = answers(&store, dir.path());
    let shutdown = CancellationToken::new();
    let follower = tokio::spawn(follow(
        Arc::clone(&store),
        answers,
        source(base_url, dir.path()),
        Duration::from_millis(20),
        shutdown.clone(),
    ));
    // Shards of the broken tenant keep opening, and keep asking.
    let asking = Arc::clone(&store);
    let asker = tokio::spawn(async move {
        loop {
            asking.status("bad");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let deadline = Instant::now() + Duration::from_secs(5);
    while store
        .current("t2")
        .is_none_or(|key| key.public_key().id() != second_id)
    {
        assert!(Instant::now() < deadline, "t2's rotation was never taken");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    asker.abort();
    shutdown.cancel();
    follower.await.unwrap();
}

#[test]
fn a_deleted_tenant_made_again_starts_unknown_and_can_be_plaintext() {
    let root = LocalCustody::generate().unwrap();
    let (other_cluster, _) = sealed(&root, "group-b", "t1");
    let store = store(root);
    let status = store.status_handle();
    status.attach(&store);
    store.status("t1");
    store
        .apply(&snapshot(vec![(
            "t1",
            tenant(&[&other_cluster], &other_cluster),
        )]))
        .unwrap_err();
    store.status("t1");
    assert_eq!(status.report().unresolved_tenants, 1);
    store.mark_plaintext("t1", store.generation());
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));

    status.tenant_deleted("t1");
    assert_eq!(status.report().unresolved_tenants, 0, "pending cleared");
    store.mark_plaintext("t1", store.generation());
    assert!(
        matches!(store.status("t1"), TenantStatus::Plaintext),
        "a tenant made again as plaintext is plaintext"
    );
}

#[tokio::test]
async fn removing_a_tenant_from_the_broker_clears_what_the_store_learned() {
    let root = LocalCustody::generate().unwrap();
    let store = store(root);
    let status = store.status_handle();
    status.attach(&store);
    let broker = felix_broker::Broker::new(felix_storage::EphemeralCache::new().into());
    broker.on_tenant_removed({
        let status = Arc::clone(&status);
        move |tenant| status.tenant_deleted(tenant)
    });
    broker.register_tenant("t1").await.unwrap();
    store.status("t1");
    assert_eq!(status.report().unresolved_tenants, 1);
    broker.remove_tenant("t1").await.unwrap();
    assert_eq!(status.report().unresolved_tenants, 0);
}

#[test]
fn a_none_answer_from_before_a_tenant_was_deleted_does_not_make_it_plaintext() {
    let store = store(LocalCustody::generate().unwrap());
    let status = store.status_handle();
    status.attach(&store);
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    // The per-tenant fetch is asked; the tenant is deleted and made again
    // with a key; the old fetch then answers "none".
    let asked_at = store.generation();
    status.tenant_deleted("t1");
    store.mark_plaintext("t1", asked_at);
    assert!(
        matches!(store.status("t1"), TenantStatus::Unknown),
        "an answer about the deleted tenant made its successor plaintext"
    );
    // An answer asked after the deletion is taken.
    store.mark_plaintext("t1", store.generation());
    assert!(matches!(store.status("t1"), TenantStatus::Plaintext));
}

#[tokio::test]
async fn a_tenant_found_without_a_key_while_deleted_is_not_plaintext_once_made_again() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let status = store.status_handle();
    status.attach(&store);
    let broker = felix_broker::Broker::new(felix_storage::EphemeralCache::new().into());
    broker.on_tenant_removed({
        let status = Arc::clone(&status);
        move |tenant| status.tenant_deleted(tenant)
    });
    broker.on_tenant_added({
        let status = Arc::clone(&status);
        move |tenant| status.tenant_added(tenant)
    });
    let mut answers = answers(&store, dir.path());

    // Deleted, then asked about while the control plane has no such tenant:
    // the answer is taken, since it is current.
    broker.register_tenant("t1").await.unwrap();
    broker.remove_tenant("t1").await.unwrap();
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
    assert_eq!(answers.due(), ["t1"]);
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(None)).await.unwrap();
    assert!(matches!(store.status("t1"), TenantStatus::Plaintext));

    // Made again with a key: no longer plaintext, and then it resolves.
    broker.register_tenant("t1").await.unwrap();
    assert!(
        !matches!(store.status("t1"), TenantStatus::Plaintext),
        "a recreated tenant stayed plaintext"
    );
    assert_eq!(answers.due(), ["t1"]);
    let ask = answers.ask("t1");
    answers
        .take_one(ask, Ok(Some(tenant(&[&key], &key))))
        .await
        .unwrap();
    assert!(matches!(store.status("t1"), TenantStatus::Encrypts));
}

#[test]
fn a_none_in_flight_while_a_tenant_appears_is_discarded() {
    let store = store(LocalCustody::generate().unwrap());
    let status = store.status_handle();
    status.attach(&store);
    let asked_at = store.generation();
    status.tenant_added("t1");
    store.mark_plaintext("t1", asked_at);
    assert!(matches!(store.status("t1"), TenantStatus::Unknown));
}

pub(super) fn store_under(root: Arc<dyn KeyCustody>) -> Arc<TenantKeyStore> {
    let store = TenantKeyStore::new(root, CLUSTER);
    store.seal_when(|| true);
    Arc::new(store)
}

/// `key` rewrapped from `from` to `to`, as `encryption-root rotate` puts it.
pub(super) fn rewrapped(
    key: &Sealed,
    from: &LocalCustody,
    to: &LocalCustody,
    tenant: &str,
) -> Sealed {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&key.sealed)
        .unwrap();
    let moved = SealedTenantKey::decode(&bytes)
        .unwrap()
        .rewrap(from, to, &SealedTenantKey::context(CLUSTER, tenant))
        .unwrap();
    Sealed {
        kid: key.kid.clone(),
        sealed: base64::engine::general_purpose::STANDARD.encode(moved.encode()),
    }
}

pub(super) fn root_of(key: &Sealed) -> KeyId {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&key.sealed)
        .unwrap();
    SealedTenantKey::decode(&bytes).unwrap().root()
}

/// The documented root rotation with a deleted tenant: the control plane
/// stops listing t2, so `rotate` never moves it, but the broker's copy keeps
/// it. A start under both roots moves the copy's entry, so the start after
/// the old root is gone still opens it.
#[tokio::test]
async fn a_root_rotation_moves_a_deleted_tenants_kept_key_so_the_last_restart_opens() {
    let dir = tempfile::tempdir().unwrap();
    let old = Arc::new(LocalCustody::generate().unwrap());
    let new = Arc::new(LocalCustody::generate().unwrap());
    let (k1, id1) = sealed(&old, CLUSTER, "t1");
    let (k2, id2) = sealed(&old, CLUSTER, "t2");
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![
        ("t1", tenant(&[&k1], &k1)),
        ("t2", tenant(&[&k2], &k2)),
    ]))));
    let (base_url, _stop) = serve(Arc::clone(&body)).await;
    load(
        &store_under(old.clone()),
        &source(base_url.clone(), dir.path()),
    )
    .await
    .unwrap();

    // t2 is deleted; brokers restart holding both roots (step 2).
    *body.write() = answer(&snapshot(vec![("t1", tenant(&[&k1], &k1))]));
    let both: Arc<dyn KeyCustody> = Arc::new(felix_keys::RootSet::new(
        new.clone(),
        vec![old.clone() as Arc<dyn KeyCustody>],
    ));
    load(&store_under(both), &source(base_url.clone(), dir.path()))
        .await
        .unwrap();
    let copy = read(dir.path()).unwrap().unwrap();
    assert_eq!(
        root_of(&copy.tenants["t2"].keys[0]),
        new.root_id(),
        "the dropped tenant's entry is moved to the new root"
    );

    // `rotate` moves t1 (step 4); brokers restart without the old root (step 5).
    let moved = rewrapped(&k1, &old, &new, "t1");
    *body.write() = answer(&snapshot(vec![("t1", tenant(&[&moved], &moved))]));
    let store = store_under(new.clone());
    load(&store, &source(base_url, dir.path())).await.unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), id1);
    assert_eq!(
        store.status("t2"),
        TenantStatus::Encrypts,
        "the deleted tenant's key must still open"
    );
    assert_eq!(store.current("t2").unwrap().public_key().id(), id2);
}

/// A deleted tenant's kept key under a root no longer held does not refuse
/// the start, and its shards stay refused; a listed one still refuses it.
#[tokio::test]
async fn a_dropped_tenants_key_under_a_removed_root_is_left_out_but_a_listed_one_refuses() {
    let dir = tempfile::tempdir().unwrap();
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let new_id = new.root_id();
    let (k1, id1) = sealed(&old, CLUSTER, "t1");
    let (k2, _) = sealed(&old, CLUSTER, "t2");
    // The copy from before the rotation: t2 never moved.
    let before = snapshot(vec![
        ("t1", tenant(&[&k1], &k1)),
        ("t2", tenant(&[&k2], &k2)),
    ]);
    write(dir.path(), &before).unwrap();
    let moved = rewrapped(&k1, &old, &new, "t1");
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![(
        "t1",
        tenant(&[&moved], &moved),
    )]))));
    let (base_url, _stop) = serve(Arc::clone(&body)).await;
    let new: Arc<dyn KeyCustody> = Arc::new(new);
    let store = store_under(Arc::clone(&new));
    load(&store, &source(base_url.clone(), dir.path()))
        .await
        .unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), id1);
    assert!(
        matches!(store.status("t2"), TenantStatus::Unknown),
        "never plaintext"
    );
    let copy = read(dir.path()).unwrap().unwrap();
    assert_eq!(
        copy.tenants["t2"], before.tenants["t2"],
        "the entry is kept"
    );
    assert_eq!(root_of(&copy.tenants["t1"].keys[0]), new_id);

    // The same start while the control plane still lists t2 under the old root.
    let dir = tempfile::tempdir().unwrap();
    *body.write() = answer(&before);
    let err = load(&store_under(new), &source(base_url, dir.path()))
        .await
        .err()
        .unwrap();
    assert!(format!("{err:#}").contains("do not open"), "{err:#}");
}

/// With the control plane down, which tenants it lists is unknown, so every
/// kept key must open, and the error says how to start.
#[tokio::test]
async fn a_start_without_the_control_plane_refuses_a_copy_under_a_removed_root() {
    let dir = tempfile::tempdir().unwrap();
    let old = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&old, CLUSTER, "t1");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&key], &key))])).unwrap();
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let store = store(LocalCustody::generate().unwrap());
    let err = load(&store, &source(base_url, dir.path()))
        .await
        .err()
        .unwrap();
    assert!(
        format!("{err:#}").contains("FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES"),
        "{err:#}"
    );
}

/// A running broker that holds both roots moves a tenant the control plane
/// stops listing to the new root at its next refresh, though nothing else
/// in the answer changed.
#[tokio::test]
async fn a_refresh_under_both_roots_moves_a_newly_dropped_tenants_copy() {
    let dir = tempfile::tempdir().unwrap();
    let old = Arc::new(LocalCustody::generate().unwrap());
    let new = Arc::new(LocalCustody::generate().unwrap());
    let (k1, _) = sealed(&old, CLUSTER, "t1");
    let (k2, id2) = sealed(&old, CLUSTER, "t2");
    let first_answer = answer(&snapshot(vec![
        ("t1", tenant(&[&k1], &k1)),
        ("t2", tenant(&[&k2], &k2)),
    ]));
    let both: Arc<dyn KeyCustody> = Arc::new(felix_keys::RootSet::new(
        new.clone(),
        vec![old.clone() as Arc<dyn KeyCustody>],
    ));
    let store = store_under(both);
    let mut answers = started(&store, dir.path(), first_answer).await;

    let next = answer(&snapshot(vec![("t1", tenant(&[&k1], &k1))]));
    answers.take(parsed(&next)).await.unwrap();
    let copy = read(dir.path()).unwrap().unwrap();
    assert_eq!(root_of(&copy.tenants["t2"].keys[0]), new.root_id());
    assert_eq!(root_of(&copy.tenants["t1"].keys[0]), old.root_id());
    // The moved entry opens under the new root alone.
    let opened = store_under(new.clone());
    let only_t2 = snapshot(vec![("t2", copy.tenants["t2"].clone())]);
    opened.apply(&only_t2).unwrap();
    assert_eq!(opened.current("t2").unwrap().public_key().id(), id2);
}

#[test]
fn a_dropped_tenant_left_out_is_reported_once() {
    let store = store(LocalCustody::generate().unwrap());
    let (key, _) = sealed(&LocalCustody::generate().unwrap(), CLUSTER, "t2");
    let gone = snapshot(vec![("t2", tenant(&[&key], &key))]);
    let dropped = Kept {
        tenants: vec!["t2".to_string()],
        ..Kept::default()
    };
    store.apply_dropped(&gone, &dropped).unwrap();
    store.apply_dropped(&gone, &dropped).unwrap();
    assert!(!store.first_unopened("t2"), "already counted");
    assert!(store.first_unopened("t3"));
}

/// A control plane restored from an export taken before a rotation lists the
/// tenant with fewer versions. The copy must keep the newer one, at the start
/// and at a refresh, or shards wrapped to it refuse to open after a restart.
#[tokio::test]
async fn a_restore_that_lacks_a_newer_version_does_not_drop_it_from_the_copy() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (x, _) = sealed(&root, CLUSTER, "t1");
    let (y, y_id) = sealed(&root, CLUSTER, "t1");
    let rotated = snapshot(vec![("t1", tenant(&[&x, &y], &y))]);
    write(dir.path(), &rotated).unwrap();
    let restored = snapshot(vec![("t1", tenant(&[&x], &x))]);
    let kids = |dir: &Path| {
        let mut kids: Vec<String> = read(dir).unwrap().unwrap().tenants["t1"]
            .keys
            .iter()
            .map(|key| key.kid.clone())
            .collect();
        kids.sort();
        kids
    };
    let mut both = vec![x.kid.clone(), y.kid.clone()];
    both.sort();

    // Restart before any refresh: the copy still holds Y, so a second
    // restart with the control plane down opens it.
    let root: Arc<dyn KeyCustody> = Arc::new(root);
    let first = store_under(Arc::clone(&root));
    let mut answers = started(&first, dir.path(), answer(&restored)).await;
    assert_eq!(kids(dir.path()), both);
    assert!(first.by_id("t1", y_id).is_some());
    let down = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let dead = format!("http://{}", down.local_addr().unwrap());
    drop(down);
    let second = store_under(root);
    load(&second, &source(dead, dir.path())).await.unwrap();
    assert!(second.by_id("t1", y_id).is_some(), "Y opens after restart");

    // A refresh keeps it too, and the answer's current key wins.
    answers.take(parsed(&answer(&restored))).await.unwrap();
    assert_eq!(kids(dir.path()), both);
    assert_eq!(
        read(dir.path()).unwrap().unwrap().tenants["t1"].current,
        x.kid
    );
}

/// A kept version under the earlier root is moved to the new root while both
/// are held, so the broker still opens it once the earlier root is removed.
#[tokio::test]
async fn a_kept_version_moves_to_the_new_root_and_opens_after_the_old_one_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let old = Arc::new(LocalCustody::generate().unwrap());
    let new = Arc::new(LocalCustody::generate().unwrap());
    let (x, _) = sealed(&old, CLUSTER, "t1");
    let (y, y_id) = sealed(&old, CLUSTER, "t1");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&x, &y], &y))])).unwrap();
    // The restored control plane lists X only, already under the new root.
    let x_new = rewrapped(&x, &old, &new, "t1");
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![(
        "t1",
        tenant(&[&x_new], &x_new),
    )]))));
    let (base_url, _stop) = serve(body).await;
    let both: Arc<dyn KeyCustody> = Arc::new(felix_keys::RootSet::new(
        new.clone(),
        vec![old.clone() as Arc<dyn KeyCustody>],
    ));
    load(&store_under(both), &source(base_url.clone(), dir.path()))
        .await
        .unwrap();

    let after = store_under(new.clone());
    load(&after, &source(base_url, dir.path())).await.unwrap();
    assert!(
        after.by_id("t1", y_id).is_some(),
        "Y opens under the new root"
    );
}

/// With the earlier root gone before a kept version was moved, the version is
/// left out and the tenant still starts on the versions that open.
#[tokio::test]
async fn a_kept_version_under_a_removed_root_is_left_out_and_the_start_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let old = Arc::new(LocalCustody::generate().unwrap());
    let new = Arc::new(LocalCustody::generate().unwrap());
    let (x, _) = sealed(&old, CLUSTER, "t1");
    let (y, y_id) = sealed(&old, CLUSTER, "t1");
    let before = snapshot(vec![("t1", tenant(&[&x, &y], &y))]);
    write(dir.path(), &before).unwrap();
    let x_new = rewrapped(&x, &old, &new, "t1");
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![(
        "t1",
        tenant(&[&x_new], &x_new),
    )]))));
    let (base_url, _stop) = serve(body).await;
    let store = store_under(new.clone());
    load(&store, &source(base_url, dir.path())).await.unwrap();
    assert!(store.current("t1").is_some());
    assert!(store.by_id("t1", y_id).is_none(), "Y is left out");
    let copy = read(dir.path()).unwrap().unwrap();
    assert!(
        copy.tenants["t1"].keys.iter().any(|key| key.kid == y.kid),
        "the copy still lists Y"
    );
    assert!(
        !store.first_unopened(&format!("t1/{}", y.kid)),
        "counted once"
    );
}

/// `answer` with the control plane's key counter at `seq`.
pub(super) fn answer_at(snapshot: &Snapshot, seq: u64) -> serde_json::Value {
    let mut value = answer(snapshot);
    value["seq"] = serde_json::json!(seq);
    value
}

/// A tenant whose new key does not open keeps what it had and is listed in
/// `behind` with the `seq` of its last answer that applied, while every
/// other tenant moves on to the latest `seq`.
#[tokio::test]
async fn a_tenant_whose_new_key_does_not_open_is_behind_and_the_others_move_on() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let other_root = LocalCustody::generate().unwrap();
    let (t1_first, _) = sealed(&root, CLUSTER, "t1");
    let (t1_second, _) = sealed(&root, CLUSTER, "t1");
    let (t2_first, _) = sealed(&root, CLUSTER, "t2");
    let (t2_bad, _) = sealed(&other_root, CLUSTER, "t2");
    let (t3_bad, _) = sealed(&other_root, CLUSTER, "t3");
    let first_answer = answer_at(
        &snapshot(vec![
            ("t1", tenant(&[&t1_first], &t1_first)),
            ("t2", tenant(&[&t2_first], &t2_first)),
        ]),
        1,
    );
    let store = store(root);
    let mut answers = started(&store, dir.path(), first_answer).await;
    assert_eq!(store.applied_view(), (Some(1), Vec::new()));

    // t1 rotates; t2's new key and the new tenant t3's do not open here.
    let rotated = snapshot(vec![
        ("t1", tenant(&[&t1_first, &t1_second], &t1_second)),
        ("t2", tenant(&[&t2_first, &t2_bad], &t2_bad)),
        ("t3", tenant(&[&t3_bad], &t3_bad)),
    ]);
    let next = answer_at(&rotated, 2);
    answers.take(parsed(&next)).await.unwrap_err();
    let behind = |tenant: &str, seq| Behind {
        tenant: tenant.to_owned(),
        seq,
    };
    assert_eq!(
        store.applied_view(),
        (Some(2), vec![behind("t2", 1), behind("t3", 0)])
    );

    // The same keys again: nothing applies anew, and the rest moves on. The
    // answer is an error still, so the log goes on naming the tenants.
    let next = answer_at(&rotated, 3);
    let err = answers.take(parsed(&next)).await.unwrap_err();
    assert!(format!("{err:#}").contains("tenant t2: key"), "{err:#}");
    assert_eq!(
        store.applied_view(),
        (Some(3), vec![behind("t2", 1), behind("t3", 0)])
    );
}

/// Without the key counter (`seq`) in the answer, too, a tenant whose key
/// does not open is not tried at every refresh, and a retire named beside
/// that key is not taken as applied.
#[tokio::test]
async fn a_tenant_that_failed_is_not_retried_by_an_unchanged_answer_without_seq() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let other_root = LocalCustody::generate().unwrap();
    let (first, _) = sealed(&root, CLUSTER, "t1");
    let (bad, _) = sealed(&other_root, CLUSTER, "t1");
    let (good, good_id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let body = answer(&snapshot(vec![("t1", tenant(&[&first], &first))]));
    let mut answers = started(&store, dir.path(), body).await;

    let mut rotated = answer(&snapshot(vec![("t1", tenant(&[&bad], &bad))]));
    rotated["tenants"]["t1"]["retired"] = serde_json::json!([
        { "kid": first.kid, "created_at_secs": 1, "retired_at_secs": 2 }
    ]);
    answers.take(parsed(&rotated)).await.unwrap_err();
    assert!(store.retired_seen().is_empty());
    let err = answers.take(parsed(&rotated)).await.unwrap_err();
    assert!(format!("{err:#}").contains("tried again in"), "{err:#}");
    assert!(store.retired_seen().is_empty());

    // A changed answer is, and the tenant catches up.
    let caught_up = answer(&snapshot(vec![("t1", tenant(&[&first, &good], &good))]));
    answers.take(parsed(&caught_up)).await.unwrap();
    assert_eq!(store.held.read()["t1"].current, Some(good_id));

    // Having applied, a version it lacks again is taken from an unchanged
    // answer.
    store
        .held
        .write()
        .get_mut("t1")
        .unwrap()
        .keys
        .remove(&good_id);
    answers.take(parsed(&caught_up)).await.unwrap();
    assert!(store.held.read()["t1"].keys.contains_key(&good_id));
}

/// A start from the copy, with the control plane down, has no `keys_seq`:
/// the copy says nothing about how fresh this process's keys are.
#[tokio::test]
async fn a_start_from_the_copy_has_no_keys_seq() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&key], &key))])).unwrap();
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base_url = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let store = store(root);
    load(&store, &source(base_url, dir.path())).await.unwrap();
    assert_eq!(store.applied_view(), (None, Vec::new()));
}

/// A census counts every keyring in the data directory by version, the
/// current one included, and the status listener shows it.
#[tokio::test]
async fn a_census_is_shown_with_every_version_it_found() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let first_answer = answer_at(&snapshot(vec![("t1", tenant(&[&first], &first))]), 4);
    let store = store(root);
    let status = store.status_handle();
    let mut answers = started(&store, dir.path(), first_answer).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));
    // A closed shard on the first key, and an open one made after the
    // rotation on the second.
    drop(
        shards
            .open(&dir.path().join("closed"), "t1")
            .unwrap()
            .unwrap(),
    );
    let next = answer_at(
        &snapshot(vec![("t1", tenant(&[&first, &second], &second))]),
        5,
    );
    answers.take(parsed(&next)).await.unwrap();
    let open = shards
        .open(&dir.path().join("open"), "t1")
        .unwrap()
        .unwrap();
    assert_eq!(open.wrapped_to(), Some(second_id));

    take_census(&store, &[dir.path().to_path_buf()]).await;
    let census = status.report().census.expect("a census");
    assert!(census.complete, "{census:?}");
    assert_eq!(census.keys_seq, Some(5));
    assert!(census.behind.is_empty());
    let mut expected = vec![
        Older {
            kid: first_id.to_string(),
            keyrings: 1,
            offloaded: 0,
        },
        Older {
            kid: second_id.to_string(),
            keyrings: 1,
            offloaded: 0,
        },
    ];
    expected.sort_by(|a, b| a.kid.cmp(&b.kid));
    assert_eq!(census.older, expected);
    let json = serde_json::to_value(status.report()).unwrap();
    assert_eq!(json["census"]["keys_seq"], 5);
    assert_eq!(json["census"]["older"].as_array().unwrap().len(), 2);
    assert_eq!(json["census"]["older"][0]["offloaded"], 0);
    assert_eq!(json["census"]["unsure_tenants"], serde_json::json!([]));
}

/// A tenant that is behind and that the control plane then stops listing
/// keeps its older keys, so it stays behind.
#[tokio::test]
async fn a_tenant_behind_that_the_control_plane_drops_stays_behind() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let other_root = LocalCustody::generate().unwrap();
    let (t1, _) = sealed(&root, CLUSTER, "t1");
    let (t2_first, _) = sealed(&root, CLUSTER, "t2");
    let (t2_bad, _) = sealed(&other_root, CLUSTER, "t2");
    let first_answer = answer_at(
        &snapshot(vec![
            ("t1", tenant(&[&t1], &t1)),
            ("t2", tenant(&[&t2_first], &t2_first)),
        ]),
        1,
    );
    let store = store(root);
    let mut answers = started(&store, dir.path(), first_answer).await;
    let next = answer_at(
        &snapshot(vec![
            ("t1", tenant(&[&t1], &t1)),
            ("t2", tenant(&[&t2_first, &t2_bad], &t2_bad)),
        ]),
        2,
    );
    answers.take(parsed(&next)).await.unwrap_err();
    let behind = vec![Behind {
        tenant: "t2".to_owned(),
        seq: 1,
    }];
    assert_eq!(store.applied_view(), (Some(2), behind.clone()));

    let next = answer_at(&snapshot(vec![("t1", tenant(&[&t1], &t1))]), 3);
    let _ = answers.take(parsed(&next)).await;
    assert_eq!(store.applied_view(), (Some(3), behind));
}

/// A census that fails does not leave the last one served as complete.
#[test]
fn a_failed_census_marks_the_last_one_incomplete() {
    let status = Status::default();
    status.census_taken(
        CensusReport {
            started_at_millis: 1,
            complete: true,
            incomplete: None,
            keys_seq: Some(1),
            behind: Vec::new(),
            older: Vec::new(),
            unsure_tenants: Vec::new(),
        },
        0,
        0,
    );
    status.census_failed("panicked");
    let census = status.report().census.expect("a census");
    assert!(!census.complete);
    assert!(census.incomplete.unwrap().contains("panicked"));
}

/// Requests a test control plane served: full answers, then per-tenant ones.
type Hits = Arc<[std::sync::atomic::AtomicUsize; 2]>;

/// A control plane that answers 503 until `up` is set, then `body`.
async fn serve_once_up(
    up: Arc<AtomicBool>,
    body: Arc<RwLock<serde_json::Value>>,
) -> (String, tokio::sync::oneshot::Sender<()>) {
    let (url, stop, _) = serve_counted(up, body).await;
    (url, stop)
}

/// [`serve_once_up`], counting the requests it served.
async fn serve_counted(
    up: Arc<AtomicBool>,
    body: Arc<RwLock<serde_json::Value>>,
) -> (String, tokio::sync::oneshot::Sender<()>, Hits) {
    type Shared = (Arc<AtomicBool>, Arc<RwLock<serde_json::Value>>, Hits);
    let hits: Hits = Arc::default();
    async fn keys(
        State((up, body, hits)): State<Shared>,
    ) -> Result<Json<serde_json::Value>, axum::http::StatusCode> {
        hits[0].fetch_add(1, Ordering::SeqCst);
        if !up.load(Ordering::SeqCst) {
            return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
        }
        Ok(Json(body.read().clone()))
    }
    async fn one(
        State((up, body, hits)): State<Shared>,
        axum::extract::Path(tenant): axum::extract::Path<String>,
    ) -> Result<Json<serde_json::Value>, axum::http::StatusCode> {
        hits[1].fetch_add(1, Ordering::SeqCst);
        if !up.load(Ordering::SeqCst) {
            return Err(axum::http::StatusCode::SERVICE_UNAVAILABLE);
        }
        let body = body.read();
        body["tenants"]
            .get(&tenant)
            .cloned()
            .map(Json)
            .ok_or(axum::http::StatusCode::NOT_FOUND)
    }
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, _server) = spawn_axum_with_shutdown(
        listener,
        Router::new()
            .route("/v1/encryption-keys", get(keys))
            .route("/v1/tenants/{tenant}/encryption-keys", get(one))
            .with_state((up, body, Arc::clone(&hits))),
    );
    wait_for_listen(addr).await.unwrap();
    (format!("http://{addr}"), stop, hits)
}

/// Start from a copy naming K1 current, the control plane down; once it is
/// up it says K2. No new keyring is made under K1 meanwhile, and the first
/// made after the answer is under K2. `rotate` picks whether the control
/// plane's current key differs from the copy's, so both a changed and an
/// unchanged first answer are covered.
async fn start_from_the_copy_then_answer(rotate: bool) {
    use felix_storage::encryption::{KeyringError, KeyringSource};
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (k1, k1_id) = sealed(&root, CLUSTER, "t1");
    let (k2, k2_id) = sealed(&root, CLUSTER, "t1");
    let (copy, now, now_id) = if rotate {
        (tenant(&[&k1], &k1), tenant(&[&k2], &k2), k2_id)
    } else {
        (tenant(&[&k1], &k1), tenant(&[&k1], &k1), k1_id)
    };
    write(dir.path(), &snapshot(vec![("t1", copy)])).unwrap();
    let up = Arc::new(AtomicBool::new(false));
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![("t1", now)]))));
    let (base_url, _stop) = serve_once_up(Arc::clone(&up), body).await;
    let store = store(root);
    let answers = load(&store, &source(base_url.clone(), dir.path()))
        .await
        .unwrap();
    assert_eq!(store.current("t1").unwrap().public_key().id(), k1_id);

    let shards = KeyringSource::new(CLUSTER, Arc::clone(&store) as _);
    let shard = dir.path().join("shard");
    let err = shards.open(&shard, "t1").unwrap_err();
    assert!(
        matches!(&err, KeyringError::Unanswered(t) if t == "t1"),
        "{err}"
    );
    assert!(!shard.exists(), "no keyring under the copy's key");

    let shutdown = CancellationToken::new();
    let follower = tokio::spawn(follow(
        Arc::clone(&store),
        answers,
        source(base_url, dir.path()),
        Duration::from_millis(10),
        shutdown.clone(),
    ));
    // Still down: every open is refused.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(matches!(
        shards.open(&shard, "t1"),
        Err(KeyringError::Unanswered(_))
    ));
    assert!(!shard.exists());

    up.store(true, Ordering::SeqCst);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let made = loop {
        match shards.open(&shard, "t1") {
            Ok(made) => break made.unwrap(),
            Err(KeyringError::Unanswered(_)) => {
                assert!(!shard.exists(), "no keyring before the answer");
                assert!(tokio::time::Instant::now() < deadline, "no answer taken");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(err) => panic!("{err}"),
        }
    };
    assert_eq!(made.wrapped_to(), Some(now_id));
    assert_eq!(
        felix_storage::encryption::Keyring::load(&shard)
            .unwrap()
            .unwrap()
            .tenant_key(),
        now_id
    );
    shutdown.cancel();
    follower.await.unwrap();
}

#[tokio::test]
async fn a_start_from_the_copy_makes_no_keyring_until_an_answer_names_a_new_current_key() {
    start_from_the_copy_then_answer(true).await;
}

#[tokio::test]
async fn a_start_from_the_copy_makes_no_keyring_until_an_unchanged_answer_applies() {
    start_from_the_copy_then_answer(false).await;
}

/// A tenant in the copy that the control plane no longer lists is never
/// answered, so it gets no new keyring; its refused opens are not each a
/// fetch.
#[tokio::test]
async fn a_tenant_the_control_plane_does_not_list_gets_no_keyring_and_is_asked_at_a_pace() {
    use felix_storage::encryption::{KeyringError, KeyringSource};
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (k1, _) = sealed(&root, CLUSTER, "t1");
    let (other, _) = sealed(&root, CLUSTER, "t2");
    write(dir.path(), &snapshot(vec![("t1", tenant(&[&k1], &k1))])).unwrap();
    let up = Arc::new(AtomicBool::new(false));
    let body = Arc::new(RwLock::new(answer(&snapshot(vec![(
        "t2",
        tenant(&[&other], &other),
    )]))));
    let (base_url, _stop, hits) = serve_counted(Arc::clone(&up), body).await;
    let store = store(root);
    let answers = load(&store, &source(base_url.clone(), dir.path()))
        .await
        .unwrap();
    up.store(true, Ordering::SeqCst);
    let shutdown = CancellationToken::new();
    let follower = tokio::spawn(follow(
        Arc::clone(&store),
        answers,
        source(base_url, dir.path()),
        Duration::from_secs(60),
        shutdown.clone(),
    ));
    let shards = KeyringSource::new(CLUSTER, Arc::clone(&store) as _);
    let shard = dir.path().join("shard");
    for _ in 0..50 {
        assert!(matches!(
            shards.open(&shard, "t1"),
            Err(KeyringError::Unanswered(_))
        ));
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!shard.exists());
    let (full, one) = (
        hits[0].load(Ordering::SeqCst),
        hits[1].load(Ordering::SeqCst),
    );
    assert!(one <= 1, "{one} per-tenant asks");
    assert!(full <= 2, "{full} full asks");
    assert_eq!(store.status_handle().report().unresolved_tenants, 1);
    shutdown.cancel();
    follower.await.unwrap();
}

/// `snapshot` as the control plane answers it at `seq`, naming `retired`
/// versions of `tenant` retired.
pub(super) fn answer_retiring(
    snapshot: &Snapshot,
    seq: u64,
    tenant: &str,
    retired: &[&Sealed],
) -> serde_json::Value {
    let mut value = answer_at(snapshot, seq);
    value["tenants"][tenant]["retired"] = retired
        .iter()
        .map(
            |key| serde_json::json!({ "kid": key.kid, "created_at_secs": 1, "retired_at_secs": 2 }),
        )
        .collect();
    value
}

pub(super) fn copy_kids(dir: &Path, tenant: &str) -> Vec<String> {
    let mut kids: Vec<String> = read(dir).unwrap().unwrap().tenants[tenant]
        .keys
        .iter()
        .map(|key| key.kid.clone())
        .collect();
    kids.sort();
    kids
}

/// A retired version stays held, in memory and in the copy, until a
/// complete census started after the retire was seen finds nothing under
/// it. One that still finds a keyring under it keeps the version, the pass
/// at rest rewraps the keyring off it, and the next census drops it. The
/// copy leaves it out from the next refresh, and a restart from that copy
/// with the control plane down still opens every shard.
#[tokio::test]
async fn a_retired_version_is_dropped_only_once_a_census_after_the_retire_finds_none() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let root_bytes = root.file_bytes().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let first_answer = answer_at(&snapshot(vec![("t1", tenant(&[&first], &first))]), 1);
    let store = store(root);
    let mut answers = started(&store, dir.path(), first_answer).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));
    drop(
        shards
            .open(&dir.path().join("closed"), "t1")
            .unwrap()
            .unwrap(),
    );
    let next = answer_at(
        &snapshot(vec![("t1", tenant(&[&first, &second], &second))]),
        2,
    );
    answers.take(parsed(&next)).await.unwrap();

    // Retired while the closed shard is still wrapped to it.
    let retired = snapshot(vec![("t1", tenant(&[&second], &second))]);
    let next = answer_retiring(&retired, 3, "t1", &[&first]);
    answers.take(parsed(&next)).await.unwrap();
    assert!(store.by_id("t1", first_id).is_some(), "no census yet");
    take_census(&store, &[dir.path().to_path_buf()]).await;
    assert!(
        store.by_id("t1", first_id).is_some(),
        "a keyring still needs it"
    );
    let mut both = vec![first.kid.clone(), second.kid.clone()];
    both.sort();
    assert_eq!(copy_kids(dir.path(), "t1"), both);

    store.rewrap_at_rest(&[dir.path().to_path_buf()], &|| false);
    take_census(&store, &[dir.path().to_path_buf()]).await;
    assert!(store.by_id("t1", first_id).is_none(), "dropped");
    assert!(store.by_id("t1", second_id).is_some());
    answers.take(parsed(&next)).await.unwrap();
    assert_eq!(copy_kids(dir.path(), "t1"), vec![second.kid.clone()]);
    // Another answer naming it retired does not bring it back.
    answers.take(parsed(&next)).await.unwrap();
    assert_eq!(copy_kids(dir.path(), "t1"), vec![second.kid.clone()]);

    // A restart with the control plane down opens the shard from the copy.
    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let restarted = store_under(Arc::new(
        LocalCustody::from_file_bytes(&root_bytes).unwrap(),
    ));
    load(&restarted, &source(down, dir.path())).await.unwrap();
    let shards = KeyringSource::new(CLUSTER, Arc::clone(&restarted) as _);
    let reopened = shards
        .open(&dir.path().join("closed"), "t1")
        .unwrap()
        .unwrap();
    assert_eq!(reopened.wrapped_to(), Some(second_id));
}

/// Only a census started after the retire was seen may drop the version:
/// one taken before it found nothing because nothing was looked for.
#[tokio::test]
async fn a_census_from_before_the_retire_drops_nothing() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, _) = sealed(&root, CLUSTER, "t1");
    let first_answer = answer_at(
        &snapshot(vec![("t1", tenant(&[&first, &second], &second))]),
        2,
    );
    let store = store(root);
    let mut answers = started(&store, dir.path(), first_answer).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));

    let before = store.retired_seen();
    let census = Census::take(&[dir.path().to_path_buf()], &shards);
    let next = answer_retiring(
        &snapshot(vec![("t1", tenant(&[&second], &second))]),
        3,
        "t1",
        &[&first],
    );
    answers.take(parsed(&next)).await.unwrap();
    assert!(store.salvage(&before, &census).is_empty());
    assert!(store.by_id("t1", first_id).is_some());
    let after = store.retired_seen();
    assert_eq!(
        store.salvage(&after, &census),
        vec![("t1".to_string(), first.kid.clone())]
    );
    assert!(store.by_id("t1", first_id).is_none());
}

/// A version an answer lists again while a census runs is not dropped by
/// that census, though the census started while it was retired.
#[tokio::test]
async fn a_version_listed_again_during_a_census_is_not_dropped() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, _) = sealed(&root, CLUSTER, "t1");
    let first_answer = answer_retiring(
        &snapshot(vec![("t1", tenant(&[&second], &second))]),
        3,
        "t1",
        &[&first],
    );
    let store = store(root);
    write(
        dir.path(),
        &snapshot(vec![("t1", tenant(&[&first, &second], &second))]),
    )
    .unwrap();
    let mut answers = started(&store, dir.path(), first_answer).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));
    assert!(store.by_id("t1", first_id).is_some());

    let seen = store.retired_seen();
    assert!(seen.contains(&("t1".to_string(), first.kid.clone())));
    let census = Census::take(&[dir.path().to_path_buf()], &shards);
    // Mid-census, the control plane lists the version again.
    let next = answer_at(
        &snapshot(vec![("t1", tenant(&[&first, &second], &second))]),
        3,
    );
    answers.take(parsed(&next)).await.unwrap();
    assert!(store.salvage(&seen, &census).is_empty());
    assert!(store.by_id("t1", first_id).is_some());
    assert_eq!(copy_kids(dir.path(), "t1").len(), 2);
}

/// A census that drops a version while an answer listing it again is on
/// its way does not lose it: the answer applies even though the copy it
/// was last written as still names the version.
#[tokio::test]
async fn a_dropped_version_listed_again_is_held_again() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, _) = sealed(&root, CLUSTER, "t1");
    let both = snapshot(vec![("t1", tenant(&[&first, &second], &second))]);
    let first_answer = answer_retiring(
        &snapshot(vec![("t1", tenant(&[&second], &second))]),
        3,
        "t1",
        &[&first],
    );
    let store = store(root);
    write(dir.path(), &both).unwrap();
    let mut answers = started(&store, dir.path(), first_answer).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));
    assert_eq!(copy_kids(dir.path(), "t1").len(), 2);

    // The census drops it; the answer that lists it again lands after.
    let seen = store.retired_seen();
    let census = Census::take(&[dir.path().to_path_buf()], &shards);
    assert_eq!(store.salvage(&seen, &census).len(), 1);
    assert!(store.by_id("t1", first_id).is_none());
    // Listed as the copy has it, so only the drop makes them differ.
    let next = answer_at(&read(dir.path()).unwrap().unwrap(), 3);
    answers.take(parsed(&next)).await.unwrap();
    assert!(store.by_id("t1", first_id).is_some());
    assert!(store.retired_seen().is_empty());
}

/// A listed version missing from memory is held again on the next answer,
/// though the copy did not change.
#[tokio::test]
async fn a_listed_version_missing_from_memory_is_held_again() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, _) = sealed(&root, CLUSTER, "t1");
    let both = snapshot(vec![("t1", tenant(&[&first, &second], &second))]);
    let first_answer = answer_at(&both, 2);
    let store = store(root);
    let mut answers = started(&store, dir.path(), first_answer).await;
    store
        .held
        .write()
        .get_mut("t1")
        .unwrap()
        .keys
        .retain(|version, _| *version != first_id);
    let next = answer_at(&read(dir.path()).unwrap().unwrap(), 2);
    answers.take(parsed(&next)).await.unwrap();
    assert!(store.by_id("t1", first_id).is_some());
}

/// `salvage` reads the retired set under `dropped`: an `unretire` racing
/// it either clears the version before it is read or finds it dropped.
#[test]
fn salvage_reads_the_retired_set_under_the_dropped_lock() {
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first, &second], &second))]))
        .unwrap();
    let key = ("t1".to_string(), first.kid.clone());
    let seen: Retired = [key.clone()].into();
    store.retired_seen.lock().clone_from(&seen);

    // Hold `dropped` so salvage waits on it, then clear the retired set as
    // `unretire` does first, and let salvage go on.
    let gate = store.dropped.write();
    let census = Census::default();
    let racing = {
        let store = Arc::clone(&store);
        let seen = seen.clone();
        std::thread::spawn(move || store.salvage(&seen, &census))
    };
    std::thread::sleep(std::time::Duration::from_millis(200));
    store.retired_seen.lock().remove(&key);
    drop(gate);
    assert!(racing.join().unwrap().is_empty());
    assert!(store.by_id("t1", first_id).is_some());
}

/// A retired version named for a tenant whose newest key does not open
/// here is not noted: that tenant is behind, so its answer did not apply.
#[tokio::test]
async fn a_retire_named_for_a_tenant_behind_is_not_noted() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let other_root = LocalCustody::generate().unwrap();
    let (t1_old, _) = sealed(&root, CLUSTER, "t1");
    let (t1_new, _) = sealed(&root, CLUSTER, "t1");
    let (t2_old, t2_old_id) = sealed(&root, CLUSTER, "t2");
    let (t2_mid, _) = sealed(&root, CLUSTER, "t2");
    let (t2_bad, _) = sealed(&other_root, CLUSTER, "t2");
    let first_answer = answer_at(
        &snapshot(vec![
            ("t1", tenant(&[&t1_old, &t1_new], &t1_new)),
            ("t2", tenant(&[&t2_old, &t2_mid], &t2_mid)),
        ]),
        2,
    );
    let store = store(root);
    let mut answers = started(&store, dir.path(), first_answer).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));

    let mut answer = answer_retiring(
        &snapshot(vec![
            ("t1", tenant(&[&t1_new], &t1_new)),
            ("t2", tenant(&[&t2_mid, &t2_bad], &t2_bad)),
        ]),
        4,
        "t1",
        &[&t1_old],
    );
    answer["tenants"]["t2"]["retired"] =
        serde_json::json!([{ "kid": t2_old.kid, "created_at_secs": 1, "retired_at_secs": 2 }]);
    answers.take(parsed(&answer)).await.unwrap_err();
    let seen = store.retired_seen();
    assert!(seen.contains(&("t1".to_string(), t1_old.kid.clone())));
    assert!(!seen.contains(&("t2".to_string(), t2_old.kid.clone())));
    let census = Census::take(&[dir.path().to_path_buf()], &shards);
    assert_eq!(
        store.salvage(&seen, &census),
        vec![("t1".to_string(), t1_old.kid.clone())]
    );
    assert!(store.by_id("t2", t2_old_id).is_some());
}

/// A restart before the first census keeps a retired version: the new
/// process has seen no retire before any census of its own, and the copy
/// still holds it for a restart with the control plane down.
#[tokio::test]
async fn a_restart_before_the_first_census_keeps_a_retired_version() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let root_bytes = root.file_bytes().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, _) = sealed(&root, CLUSTER, "t1");
    write(
        dir.path(),
        &snapshot(vec![("t1", tenant(&[&first, &second], &second))]),
    )
    .unwrap();
    let body = Arc::new(RwLock::new(answer_retiring(
        &snapshot(vec![("t1", tenant(&[&second], &second))]),
        3,
        "t1",
        &[&first],
    )));
    let (base_url, _stop) = serve(Arc::clone(&body)).await;
    let custody =
        || -> Arc<dyn KeyCustody> { Arc::new(LocalCustody::from_file_bytes(&root_bytes).unwrap()) };
    let started = store_under(custody());
    load(&started, &source(base_url, dir.path())).await.unwrap();
    assert!(started.by_id("t1", first_id).is_some());
    let mut both = vec![first.kid.clone(), second.kid.clone()];
    both.sort();
    assert_eq!(copy_kids(dir.path(), "t1"), both);

    let closed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let down = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let again = store_under(custody());
    load(&again, &source(down, dir.path())).await.unwrap();
    assert!(again.by_id("t1", first_id).is_some());
}

/// The salvage rule keeps a retired version after a census that is not
/// complete, while its tenant has offloaded segments that name no version,
/// and while it is the broker's current key.
#[test]
fn salvage_keeps_a_version_it_cannot_prove_unneeded() {
    let root = LocalCustody::generate().unwrap();
    let (first, first_id) = sealed(&root, CLUSTER, "t1");
    let (second, second_id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&first, &second], &second))]))
        .unwrap();
    let seen: Retired = [
        ("t1".to_string(), first.kid.clone()),
        ("t1".to_string(), second.kid.clone()),
    ]
    .into();
    store.retired_seen.lock().clone_from(&seen);

    let incomplete = Census {
        incomplete: Some(felix_storage::encryption::Incomplete::KeptChanging),
        ..Census::default()
    };
    assert!(store.salvage(&seen, &incomplete).is_empty());
    let unsure = Census {
        unsure_tenants: ["t1".to_string()].into(),
        ..Census::default()
    };
    assert!(store.salvage(&seen, &unsure).is_empty());
    assert!(store.by_id("t1", first_id).is_some());

    // Nothing found: the older one goes, the current one stays.
    assert_eq!(
        store.salvage(&seen, &Census::default()),
        vec![("t1".to_string(), first.kid.clone())]
    );
    assert!(store.by_id("t1", first_id).is_none());
    assert!(store.by_id("t1", second_id).is_some());
}

/// A copy that cannot be written is not a control plane that cannot be
/// reached: the status and the logged reason say which, and a tenant already
/// warned about is warned about again for the new reason.
#[tokio::test]
async fn a_refusal_names_an_unwritten_copy_and_not_the_control_plane() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let status = store.status_handle();
    let mut answers = started(&store, dir.path(), answer(&snapshot(vec![]))).await;
    let keyed = answer(&snapshot(vec![("t1", tenant(&[&key], &key))]));
    let (base_url, stop) = serve(Arc::new(RwLock::new(keyed))).await;
    let source = source(base_url, dir.path());
    assert_eq!(store.status("t1"), TenantStatus::Unknown);
    assert_eq!(status.refusal_reason(), "tenant not yet resolved");
    assert!(status.warned.lock().contains("t1"));

    // The write goes through a temporary file of this name.
    let in_the_way = dir.path().join(FILE_NAME).with_extension("tmp");
    std::fs::create_dir(&in_the_way).unwrap();
    refresh(&mut answers, &source).await.unwrap_err();
    assert!(status.report().control_plane_reachable);
    assert_eq!(
        status.refusal_reason(),
        "the copy of the tenant keys cannot be written"
    );
    assert!(!status.warned.lock().contains("t1"), "warned about anew");

    std::fs::remove_dir(&in_the_way).unwrap();
    refresh(&mut answers, &source).await.unwrap();
    assert_eq!(status.refusal_reason(), "tenant not yet resolved");

    drop(stop);
    while refresh(&mut answers, &source).await.is_ok() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!status.report().control_plane_reachable);
    assert_eq!(status.refusal_reason(), "control plane unreachable");
}

/// A tenant found without a key gets its first one. Once a feed names it as
/// encrypting it is refused, not opened in the clear, though no refresh has
/// listed the key. A lagging member still answering "none" changes nothing,
/// nor does the key while the copy cannot be written. Once the copy holds
/// the key, the tenant resolves without waiting for the interval.
#[tokio::test]
async fn a_tenant_named_as_encrypting_is_no_longer_plaintext_before_any_refresh() {
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (key, id) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    let status = store.status_handle();
    status.attach(&store);
    let mut answers = started(&store, dir.path(), answer(&snapshot(vec![]))).await;
    assert_eq!(store.status("t1"), TenantStatus::Unknown);
    assert_eq!(answers.due(), ["t1"]);
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(None)).await.unwrap();
    assert_eq!(store.status("t1"), TenantStatus::Plaintext);

    let ask = answers.ask("t1");
    status.tenant_encrypts("t1", None);
    let refused = |when: &str| {
        assert_eq!(store.status("t1"), TenantStatus::Unknown, "{when}");
        assert!(
            matches!(store.wrap_key("t1", None), WrapKey::NotYet(Wait::Status)),
            "{when}"
        );
    };
    refused("a shard would open in the clear after the first key");
    answers.take_one(ask, Ok(None)).await.unwrap();
    refused("a lagging member's answer was taken");

    // The write goes through a temporary file of this name.
    let in_the_way = dir.path().join(FILE_NAME).with_extension("tmp");
    std::fs::create_dir(&in_the_way).unwrap();
    let keys = tenant(&[&key], &key);
    let ask = answers.ask("t1");
    answers
        .take_one(ask, Ok(Some(keys.clone())))
        .await
        .unwrap_err();
    refused("the key was used before the copy held it");

    std::fs::remove_dir(&in_the_way).unwrap();
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(Some(keys))).await.unwrap();
    assert_eq!(store.status("t1"), TenantStatus::Encrypts);
    assert!(
        matches!(store.wrap_key("t1", None), WrapKey::This(key) if key.public_key().id() == id)
    );
    assert!(
        read(dir.path())
            .unwrap()
            .unwrap()
            .tenants
            .contains_key("t1")
    );
}

/// Naming a tenant whose key is held changes nothing.
#[test]
fn naming_a_tenant_whose_key_is_held_keeps_it_open() {
    let root = LocalCustody::generate().unwrap();
    let (key, _) = sealed(&root, CLUSTER, "t1");
    let store = store(root);
    store
        .apply(&snapshot(vec![("t1", tenant(&[&key], &key))]))
        .unwrap();
    store.tenant_encrypts("t1", None);
    assert_eq!(store.status("t1"), TenantStatus::Encrypts);
}

fn answer_deleting(
    snapshot: &Snapshot,
    seq: u64,
    deleted: &[(&str, &[&Sealed])],
) -> serde_json::Value {
    let mut value = answer_at(snapshot, seq);
    let mut map = serde_json::Map::new();
    for (tenant, kids) in deleted {
        map.insert(
            (*tenant).to_string(),
            kids.iter()
                .map(|key| serde_json::Value::String(key.kid.clone()))
                .collect(),
        );
    }
    value["deleted_tenants"] = serde_json::Value::Object(map);
    value
}

/// A deleted tenant whose key ids appear in `deleted_tenants` is not counted
/// as unexpectedly dropped, keeps its opened keys while a shard keyring still
/// exists on disk, and drops them (including its old `current`) from memory
/// and the on-disk copy once a census started after seeing the deletion finds
/// nothing under them. A tenant missing without a tombstone is still kept and
/// tracked in `left_out`.
#[tokio::test]
async fn a_deleted_tenants_keys_drop_after_census_without_warning() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (k1, k1_id) = sealed(&root, CLUSTER, "t1");
    let (k2, k2_id) = sealed(&root, CLUSTER, "t1");
    let (other, other_id) = sealed(&root, CLUSTER, "t2");
    let initial = answer_at(
        &snapshot(vec![
            ("t1", tenant(&[&k1, &k2], &k2)),
            ("t2", tenant(&[&other], &other)),
        ]),
        2,
    );
    let store = store(root);
    let mut answers = started(&store, dir.path(), initial).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));

    // Create a shard keyring for t1 wrapped to k2.
    let shard_dir = dir.path().join("t1_shard");
    drop(shards.open(&shard_dir, "t1").unwrap().unwrap());

    // Delete t1 with tombstones for both k1 and k2; t2 stays.
    let after_delete = answer_deleting(
        &snapshot(vec![("t2", tenant(&[&other], &other))]),
        3,
        &[("t1", &[&k1, &k2])],
    );
    answers.take(parsed(&after_delete)).await.unwrap();
    assert!(
        store.by_id("t1", k2_id).is_some(),
        "still needed by shard keyring"
    );
    assert!(
        store.current("t1").is_none(),
        "deleted tenant has no current key"
    );
    assert!(
        !store.listed.read().contains_key("t1"),
        "deleted tenant is no longer listed"
    );
    assert!(
        store.by_id("t2", other_id).is_some(),
        "unrelated tenant stays"
    );

    // While the shard directory still exists, a census keeps t1's keys.
    take_census(&store, &[dir.path().to_path_buf()]).await;
    assert!(store.by_id("t1", k2_id).is_some());
    assert!(store.by_id("t1", k1_id).is_none());

    // Move the shard directory into .deleted/, then take a new census.
    let deleted_dir = dir.path().join(".deleted");
    std::fs::create_dir_all(&deleted_dir).unwrap();
    std::fs::rename(&shard_dir, deleted_dir.join("t1_shard")).unwrap();
    take_census(&store, &[dir.path().to_path_buf()]).await;
    assert!(store.by_id("t1", k1_id).is_none());
    assert!(store.by_id("t1", k2_id).is_none());
    assert!(!store.held.read().contains_key("t1"));

    // Next refresh rewrites the on-disk copy without t1.
    answers.take(parsed(&after_delete)).await.unwrap();
    let copy = read(dir.path()).unwrap().unwrap();
    assert!(!copy.tenants.contains_key("t1"));
    assert!(copy.tenants.contains_key("t2"));

    // Recreated as plaintext, t1 can resolve as Plaintext now that held is clear.
    let ask = answers.ask("t1");
    answers.take_one(ask, Ok(None)).await.unwrap();
    assert_eq!(store.status("t1"), TenantStatus::Plaintext);

    // In contrast, t2 vanishing without a tombstone is still kept and flagged.
    let missing_t2 = answer_deleting(&snapshot(vec![]), 4, &[("t1", &[&k1, &k2])]);
    answers.take(parsed(&missing_t2)).await.unwrap();
    assert!(store.by_id("t2", other_id).is_some());
    assert!(
        read(dir.path())
            .unwrap()
            .unwrap()
            .tenants
            .contains_key("t2")
    );
}

/// A tenant deleted and recreated with a new encryption key keeps its new key
/// and drops only the deleted tenant's old key id after a census.
#[tokio::test]
async fn a_recreated_encrypting_tenant_drops_only_its_deleted_keys() {
    use felix_storage::encryption::KeyringSource;
    let dir = tempfile::tempdir().unwrap();
    let root = LocalCustody::generate().unwrap();
    let (old_key, old_id) = sealed(&root, CLUSTER, "t1");
    let (new_key, new_id) = sealed(&root, CLUSTER, "t1");
    let first = answer_at(&snapshot(vec![("t1", tenant(&[&old_key], &old_key))]), 1);
    let store = store(root);
    let mut answers = started(&store, dir.path(), first).await;
    let shards = Arc::new(KeyringSource::new(CLUSTER, Arc::clone(&store) as _));
    store.rewrap(Arc::clone(&shards));

    let recreated = answer_deleting(
        &snapshot(vec![("t1", tenant(&[&new_key], &new_key))]),
        3,
        &[("t1", &[&old_key])],
    );
    answers.take(parsed(&recreated)).await.unwrap();
    assert!(store.by_id("t1", old_id).is_some(), "no census yet");
    assert_eq!(store.current("t1").unwrap().public_key().id(), new_id);

    take_census(&store, &[dir.path().to_path_buf()]).await;
    assert!(store.by_id("t1", old_id).is_none());
    assert_eq!(store.current("t1").unwrap().public_key().id(), new_id);

    answers.take(parsed(&recreated)).await.unwrap();
    assert_eq!(copy_kids(dir.path(), "t1"), vec![new_key.kid]);
}
