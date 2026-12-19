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

/// A control plane that answers the identity and key snapshot, and records
/// every reseal.
async fn control_plane(
    snapshot: Snapshot,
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
    let snapshot = Snapshot {
        tenants: [
            (
                "t1".to_string(),
                Tenant {
                    current: t1_new.kid.clone(),
                    keys: vec![t1_old.clone(), t1_new],
                },
            ),
            (
                "t2".to_string(),
                Tenant {
                    current: t2_other.kid.clone(),
                    keys: vec![t2_other],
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
    let (target, _stop) = control_plane(Snapshot::default(), Arc::default()).await;
    let err = rotate(&target, &root, &root, true).await.unwrap_err();
    assert!(format!("{err:#}").contains("same key"), "{err:#}");
}
