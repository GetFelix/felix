//! Tenant encryption keys over the API: who may add and read them, and that
//! what is stored opens only with the root key's private half, for this
//! tenant.
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use base64::Engine as _;
use felix_keys::{KeyCustody, LocalCustody, SealedTenantKey};
use tower::ServiceExt;

use super::admin::{add_auth, setup, setup_with_root, token};
use crate::common::read_json;

fn request(method: &str, token: &str) -> Request<Body> {
    add_auth(
        Request::builder()
            .method(method)
            .uri("/v1/tenants/t1/encryption-keys")
            .body(Body::empty())
            .unwrap(),
        token,
    )
}

#[tokio::test]
async fn an_added_key_is_sealed_to_the_root_for_this_tenant() {
    let root = LocalCustody::generate().unwrap();
    // The control plane holds only the public half.
    let public: Arc<dyn KeyCustody> =
        Arc::new(LocalCustody::from_public_file_bytes(&root.public_file_bytes()).unwrap());
    let (app, store, keys) = setup_with_root(Some(public)).await;
    let manager = token(&keys, vec!["tenant.manage:tenant:t1"]);
    let node = token(&keys, vec!["node.view:cluster:*"]);

    let response = app.clone().oneshot(request("GET", &node)).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "none until added");

    let response = app.clone().oneshot(request("POST", &node)).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "reading is not managing"
    );
    let response = app
        .clone()
        .oneshot(request("POST", &manager))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let added: serde_json::Value = read_json(response).await;
    let response = app
        .clone()
        .oneshot(request("POST", &manager))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CREATED);
    let rotated: serde_json::Value = read_json(response).await;
    assert_ne!(rotated["current"], added["current"]);
    assert_eq!(rotated["keys"].as_array().unwrap().len(), 2);

    let response = app.clone().oneshot(request("GET", &manager)).await.unwrap();
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "brokers read the keys; a tenant manager has no need to"
    );
    let response = app.clone().oneshot(request("GET", &node)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let listed: serde_json::Value = read_json(response).await;
    assert_eq!(listed, rotated);

    // A broker reads every tenant's keys in one call.
    let all = |token: &str| {
        add_auth(
            Request::builder()
                .uri("/v1/encryption-keys")
                .body(Body::empty())
                .unwrap(),
            token,
        )
    };
    let response = app.clone().oneshot(all(&manager)).await.unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let response = app.oneshot(all(&node)).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let snapshot: serde_json::Value = read_json(response).await;
    assert_eq!(snapshot["tenants"]["t1"], rotated);
    assert_eq!(snapshot["tenants"].as_object().unwrap().len(), 1);

    let stored = store.get_tenant_encryption_keys("t1").await.unwrap();
    for key in &stored.keys {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&key.sealed)
            .unwrap();
        let sealed = SealedTenantKey::decode(&bytes).unwrap();
        assert_eq!(sealed.id().to_string(), key.kid);
        assert_eq!(sealed.root(), root.root_id());
        // The in-memory store has no metadata group: the cluster is empty.
        let opened = sealed
            .open(&root, &SealedTenantKey::context("", "t1"))
            .unwrap();
        assert_eq!(opened.public_key().id(), sealed.id());
        assert!(
            sealed
                .open(&root, &SealedTenantKey::context("", "t2"))
                .is_err(),
            "opened for another tenant"
        );
    }
}

#[tokio::test]
async fn without_a_root_key_no_key_is_made() {
    let (app, store, keys) = setup().await;
    let manager = token(&keys, vec!["tenant.manage:tenant:t1"]);
    let response = app.oneshot(request("POST", &manager)).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body: serde_json::Value = read_json(response).await;
    assert_eq!(body["code"], "not_enabled");
    assert!(store.get_tenant_encryption_keys("t1").await.is_err());
}

/// A tenant that does not exist has no signing keys to check a token
/// against, so the request is refused before anything is generated.
#[tokio::test]
async fn a_missing_tenant_is_refused_before_a_key_is_made() {
    let root: Arc<dyn KeyCustody> = Arc::new(LocalCustody::generate().unwrap());
    let (app, store, keys) = setup_with_root(Some(root)).await;
    let manager = token(&keys, vec!["tenant.manage:cluster:*"]);
    let response = app
        .oneshot(add_auth(
            Request::builder()
                .method("POST")
                .uri("/v1/tenants/nope/encryption-keys")
                .body(Body::empty())
                .unwrap(),
            &manager,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert!(store.get_tenant_encryption_keys("nope").await.is_err());
}

#[tokio::test]
async fn a_tenant_may_hold_sixteen_keys_and_no_more() {
    let root: Arc<dyn KeyCustody> = Arc::new(LocalCustody::generate().unwrap());
    let (app, store, keys) = setup_with_root(Some(root)).await;
    let manager = token(&keys, vec!["tenant.manage:tenant:t1"]);
    for _ in 0..16 {
        let response = app
            .clone()
            .oneshot(request("POST", &manager))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    let response = app.oneshot(request("POST", &manager)).await.unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let stored = store.get_tenant_encryption_keys("t1").await.unwrap();
    assert_eq!(stored.keys.len(), 16);
}
