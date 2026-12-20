use std::sync::{Arc, Mutex};

use axum::extract::{Path as UrlPath, State};
use axum::routing::{get, put};
use axum::{Json, Router};
use tokio::net::TcpListener;

use super::*;
use crate::cluster::tenant_keys::{Sealed, Tenant};
use crate::test_support::{spawn_axum_with_shutdown, wait_for_listen};

#[test]
fn generate_writes_a_key_file_and_its_public_half_once() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("root.key");
    let id = generate(&out).unwrap();
    let key = LocalCustody::load(&out).unwrap();
    assert_eq!(key.root_id(), id);
    let public = load_target(&dir.path().join("root.key.pub")).unwrap();
    assert_eq!(public.root_id(), id);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&out).unwrap().permissions().mode();
        assert_eq!(mode & 0o077, 0, "{mode:o}");
    }
    assert!(generate(&out).is_err(), "an existing key is never replaced");
}

type Puts = Arc<Mutex<Vec<(String, String, String)>>>;

/// A control plane that answers the identity and key listing, and records
/// every reseal.
async fn control_plane(
    snapshot: Listing,
    puts: Puts,
) -> (Target, tokio::sync::oneshot::Sender<()>) {
    let snapshot = serde_json::to_value(&snapshot).unwrap();
    let app = Router::new()
        .route(
            "/v1/cluster/identity",
            get(|| async { Json(serde_json::json!({ "group_id": "group-a" })) }),
        )
        .route(
            "/v1/encryption-keys",
            get(move || {
                let snapshot = snapshot.clone();
                async move { Json(snapshot) }
            }),
        )
        .route(
            "/v1/tenants/{tenant}/encryption-keys/{kid}",
            put(
                |State(puts): State<Puts>,
                 UrlPath((tenant, kid)): UrlPath<(String, String)>,
                 Json(body): Json<serde_json::Value>| async move {
                    puts.lock().unwrap().push((
                        tenant,
                        kid,
                        body["sealed"].as_str().unwrap().to_string(),
                    ));
                    Json(serde_json::json!({}))
                },
            ),
        )
        .with_state(puts);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop, _handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.unwrap();
    (
        Target {
            client: reqwest::Client::new(),
            base_url: format!("http://{addr}"),
            token: "operator".to_string(),
        },
        stop,
    )
}

fn sealed_under(root: &LocalCustody, tenant: &str) -> (Sealed, felix_keys::HybridPrivateKey) {
    let private = felix_keys::HybridPrivateKey::generate().unwrap();
    let sealed =
        SealedTenantKey::seal(&private, root, &SealedTenantKey::context("group-a", tenant))
            .unwrap();
    (
        Sealed {
            kid: sealed.id().to_string(),
            sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
        },
        private,
    )
}

#[tokio::test]
async fn a_rotation_reseals_only_the_versions_under_the_old_root() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let other = LocalCustody::generate().unwrap();
    let new_public = LocalCustody::from_public_file_bytes(&new.public_file_bytes()).unwrap();
    let (t1_old, t1_private) = sealed_under(&old, "t1");
    let (t1_new, _) = sealed_under(&new, "t1");
    let (t2_other, _) = sealed_under(&other, "t2");
    let snapshot = Listing {
        root: Some(new.root_id().to_string()),
        tenants: [
            (
                "t1".to_string(),
                Tenant {
                    current: t1_new.kid.clone(),
                    keys: vec![t1_old.clone(), t1_new],
                    retired: Vec::new(),
                },
            ),
            (
                "t2".to_string(),
                Tenant {
                    current: t2_other.kid.clone(),
                    keys: vec![t2_other],
                    retired: Vec::new(),
                },
            ),
        ]
        .into(),
    };
    let puts: Puts = Arc::default();
    let (target, _stop) = control_plane(snapshot, Arc::clone(&puts)).await;

    let planned = rotate(&target, &old, &new_public, true).await.unwrap();
    assert_eq!(
        planned,
        Report {
            moved: vec![("t1".to_string(), t1_old.kid.clone())],
            already: 1,
            other_roots: 1,
            failed: Vec::new(),
            unverified: 1,
            root_known: true,
        }
    );
    assert!(puts.lock().unwrap().is_empty(), "a dry run writes nothing");

    let done = rotate(&target, &old, &new_public, false).await.unwrap();
    assert_eq!(done, planned);
    let puts = puts.lock().unwrap().clone();
    assert_eq!(puts.len(), 1);
    let (tenant, kid, sealed) = &puts[0];
    assert_eq!((tenant.as_str(), kid.as_str()), ("t1", t1_old.kid.as_str()));
    let sealed = SealedTenantKey::decode(
        &base64::engine::general_purpose::STANDARD
            .decode(sealed)
            .unwrap(),
    )
    .unwrap();
    assert_eq!(sealed.root(), new.root_id());
    let opened = sealed
        .open(&new, &SealedTenantKey::context("group-a", "t1"))
        .unwrap();
    assert_eq!(opened.public_key().id(), t1_private.public_key().id());
}

#[tokio::test]
async fn a_rotation_to_the_same_root_is_refused() {
    let root = LocalCustody::generate().unwrap();
    let (target, _stop) = control_plane(Listing::default(), Arc::default()).await;
    let err = rotate(&target, &root, &root, true).await.unwrap_err();
    assert!(format!("{err:#}").contains("same key"), "{err:#}");
}

#[cfg(unix)]
#[test]
fn generate_that_cannot_write_the_public_half_says_to_delete_the_key_file() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path().join("root.key");
    // Not there for `exists`, but the exclusive create of the .pub fails.
    std::os::unix::fs::symlink(dir.path().join("nowhere"), dir.path().join("root.key.pub"))
        .unwrap();
    let err = generate(&out).unwrap_err();
    assert!(
        format!("{err:#}").contains(&format!("delete {}", out.display())),
        "{err:#}"
    );
}

fn listing(root: &LocalCustody, tenants: Vec<(&str, Vec<Sealed>)>) -> Listing {
    Listing {
        root: Some(root.root_id().to_string()),
        tenants: tenants
            .into_iter()
            .map(|(tenant, keys)| {
                (
                    tenant.to_string(),
                    Tenant {
                        current: keys[0].kid.clone(),
                        keys,
                        retired: Vec::new(),
                    },
                )
            })
            .collect(),
    }
}

#[tokio::test]
async fn a_control_plane_sealing_under_another_root_is_refused_before_any_reseal() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let (key, _) = sealed_under(&old, "t1");
    let puts: Puts = Arc::default();
    // A member still on the old public half.
    let (target, _stop) =
        control_plane(listing(&old, vec![("t1", vec![key])]), Arc::clone(&puts)).await;
    let err = rotate(&target, &old, &new, false).await.unwrap_err();
    assert!(format!("{err:#}").contains("public half"), "{err:#}");
    assert!(puts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_version_that_does_not_decode_is_reported_and_the_rest_still_move() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let (good, _) = sealed_under(&old, "t2");
    let bad = Sealed {
        kid: "00000000000000000000000000000000".to_string(),
        sealed: "AAAA".to_string(),
    };
    let puts: Puts = Arc::default();
    let (target, _stop) = control_plane(
        listing(&new, vec![("t1", vec![bad]), ("t2", vec![good.clone()])]),
        Arc::clone(&puts),
    )
    .await;
    let report = rotate(&target, &old, &new, false).await.unwrap();
    assert_eq!(report.moved, vec![("t2".to_string(), good.kid)]);
    assert_eq!(report.failed.len(), 1, "{:?}", report.failed);
    assert_eq!(puts.lock().unwrap().len(), 1);
    assert!(report.verdict(false).is_err(), "a failure exits non-zero");
}

#[tokio::test]
async fn check_passes_only_when_nothing_is_left_under_the_old_root() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let (left, _) = sealed_under(&old, "t1");
    let (moved, _) = sealed_under(&new, "t2");
    let (target, _stop) = control_plane(
        listing(&new, vec![("t1", vec![left]), ("t2", vec![moved.clone()])]),
        Arc::default(),
    )
    .await;
    let report = rotate(&target, &old, &new, true).await.unwrap();
    assert!(
        report.verdict(false).is_ok(),
        "a dry run with work left is fine"
    );
    assert!(
        report.verdict(true).is_err(),
        "a check with work left is not"
    );

    let (target, _stop) =
        control_plane(listing(&new, vec![("t2", vec![moved])]), Arc::default()).await;
    let report = rotate(&target, &old, &new, true).await.unwrap();
    report.verdict(true).unwrap();

    let mut unknown = listing(&new, Vec::new());
    unknown.root = None;
    let (target, _stop) = control_plane(unknown, Arc::default()).await;
    let report = rotate(&target, &old, &new, true).await.unwrap();
    assert!(
        report.verdict(true).is_err(),
        "a check needs the control plane's root"
    );
}

#[tokio::test]
async fn check_with_the_new_key_file_opens_versions_already_under_it() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let (good, _) = sealed_under(&new, "t1");
    // Under NEW's id but sealed for another tenant: it does not open here.
    let (bad, _) = sealed_under(&new, "t3");
    let (target, _stop) = control_plane(
        listing(&new, vec![("t1", vec![good.clone()]), ("t2", vec![bad])]),
        Arc::default(),
    )
    .await;
    let report = rotate(&target, &old, &new, true).await.unwrap();
    assert_eq!(report.failed.len(), 1, "{:?}", report.failed);
    assert!(report.verdict(true).is_err());

    let public = LocalCustody::from_public_file_bytes(&new.public_file_bytes()).unwrap();
    let report = rotate(&target, &old, &public, true).await.unwrap();
    assert!(report.failed.is_empty());
    assert_eq!(report.unverified, 2);
}

#[tokio::test]
async fn a_put_that_fails_is_reported_and_the_rest_still_move() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let (k1, _) = sealed_under(&old, "t1");
    let (k2, _) = sealed_under(&old, "t2");
    let listed = serde_json::to_value(listing(
        &new,
        vec![("t1", vec![k1]), ("t2", vec![k2.clone()])],
    ))
    .unwrap();
    let app = Router::new()
        .route(
            "/v1/cluster/identity",
            get(|| async { Json(serde_json::json!({ "group_id": "group-a" })) }),
        )
        .route(
            "/v1/encryption-keys",
            get(move || {
                let listed = listed.clone();
                async move { Json(listed) }
            }),
        )
        .route(
            "/v1/tenants/{tenant}/encryption-keys/{kid}",
            put(
                |UrlPath((tenant, _kid)): UrlPath<(String, String)>| async move {
                    if tenant == "t1" {
                        axum::http::StatusCode::CONFLICT
                    } else {
                        axum::http::StatusCode::OK
                    }
                },
            ),
        );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (_stop, _handle) = spawn_axum_with_shutdown(listener, app);
    wait_for_listen(addr).await.unwrap();
    let target = Target {
        client: reqwest::Client::new(),
        base_url: format!("http://{addr}"),
        token: "operator".to_string(),
    };
    let report = rotate(&target, &old, &new, false).await.unwrap();
    assert_eq!(report.moved, vec![("t2".to_string(), k2.kid)]);
    assert_eq!(report.failed.len(), 1, "{:?}", report.failed);
    assert!(report.verdict(false).is_err());
}
