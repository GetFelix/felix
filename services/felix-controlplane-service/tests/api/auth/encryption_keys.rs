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
    assert_eq!(
        snapshot["root"],
        serde_json::json!(root.root_id().to_string()),
        "the root this member seals under"
    );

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

fn reseal(kid: &str, sealed: &str, token: &str) -> Request<Body> {
    add_auth(
        Request::builder()
            .method("PUT")
            .uri(format!("/v1/tenants/t1/encryption-keys/{kid}"))
            .header("content-type", "application/json")
            .body(Body::from(
                serde_json::json!({ "sealed": sealed }).to_string(),
            ))
            .unwrap(),
        token,
    )
}

/// A root rotation: the control plane now holds the new root's public half,
/// and a key sealed under the old root is put back sealed under the new one.
#[tokio::test]
async fn a_root_rotation_reseals_a_key_under_the_current_root() {
    let old = LocalCustody::generate().unwrap();
    let new = LocalCustody::generate().unwrap();
    let public: Arc<dyn KeyCustody> =
        Arc::new(LocalCustody::from_public_file_bytes(&new.public_file_bytes()).unwrap());
    let (app, store, keys) = setup_with_root(Some(public)).await;
    let context = SealedTenantKey::context("", "t1");
    let private = felix_keys::HybridPrivateKey::generate().unwrap();
    let under_old = SealedTenantKey::seal(&private, &old, &context).unwrap();
    let kid = under_old.id().to_string();
    let encode =
        |key: &SealedTenantKey| base64::engine::general_purpose::STANDARD.encode(key.encode());
    store
        .add_tenant_encryption_key(
            "t1",
            felix_controlplane_service::model::TenantEncryptionKey {
                superseded_seq: 0,
                kid: kid.clone(),
                sealed: encode(&under_old),
                created_at_secs: 7,
            },
        )
        .await
        .unwrap();
    let moved = encode(&under_old.rewrap(&old, &new, &context).unwrap());

    let tenant_manager = token(&keys, vec!["tenant.manage:tenant:t1"]);
    let response = app
        .clone()
        .oneshot(reseal(&kid, &moved, &tenant_manager))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "a tenant's manager does not hold the root"
    );

    let operator = token(&keys, vec!["tenant.manage:cluster:*"]);
    let response = app
        .clone()
        .oneshot(reseal(&kid, &encode(&under_old), &operator))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "still under the old root"
    );
    let response = app
        .clone()
        .oneshot(reseal(
            "00000000000000000000000000000000",
            &moved,
            &operator,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND, "no such version");

    // The right pair under the right root, sealed again rather than rewrapped:
    // the private half is not the stored ciphertext, so it could be anything.
    let resealed = encode(&SealedTenantKey::seal(&private, &new, &context).unwrap());
    let response = app
        .clone()
        .oneshot(reseal(&kid, &resealed, &operator))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::BAD_REQUEST,
        "a different sealed private half"
    );
    let stored = store.get_tenant_encryption_keys("t1").await.unwrap();
    assert_eq!(stored.keys[0].sealed, encode(&under_old), "left as it was");

    let response = app
        .clone()
        .oneshot(reseal(&kid, &moved, &operator))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let stored = store.get_tenant_encryption_keys("t1").await.unwrap();
    assert_eq!(stored.keys.len(), 1);
    assert_eq!(
        stored.keys[0].created_at_secs, 7,
        "the version keeps its age"
    );
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(&stored.keys[0].sealed)
        .unwrap();
    let sealed = SealedTenantKey::decode(&bytes).unwrap();
    assert_eq!(sealed.root(), new.root_id());
    assert_eq!(
        sealed.open(&new, &context).unwrap().public_key().id(),
        private.public_key().id()
    );
}

fn census_request(
    method: &str,
    uri: &str,
    token: &str,
    body: Option<serde_json::Value>,
) -> Request<Body> {
    add_auth(
        Request::builder()
            .method(method)
            .uri(uri)
            .header("content-type", "application/json")
            .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
            .unwrap(),
        token,
    )
}

/// A broker reports its census against the key seq the snapshot answered;
/// the retirement check reads the census back and names what holds a
/// version.
#[tokio::test]
async fn a_census_is_reported_and_the_retirement_check_reads_it() {
    let root = LocalCustody::generate().unwrap();
    let public: Arc<dyn KeyCustody> =
        Arc::new(LocalCustody::from_public_file_bytes(&root.public_file_bytes()).unwrap());
    let (app, store, keys) = setup_with_root(Some(public)).await;
    let manager = token(&keys, vec!["tenant.manage:tenant:t1"]);
    let viewer = token(&keys, vec!["node.view:cluster:*"]);
    let broker = token(&keys, vec!["node.manage:node:broker-k"]);

    for _ in 0..2 {
        let response = app
            .clone()
            .oneshot(request("POST", &manager))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    let response = app
        .clone()
        .oneshot(census_request("GET", "/v1/encryption-keys", &viewer, None))
        .await
        .unwrap();
    let snapshot: serde_json::Value = read_json(response).await;
    let seq = snapshot["seq"]
        .as_u64()
        .expect("a seq once the counter started");
    let listed = snapshot["tenants"]["t1"]["keys"]
        .as_array()
        .unwrap()
        .clone();
    let old = listed[0]["kid"].as_str().unwrap().to_string();
    assert_eq!(listed[0]["superseded_seq"], seq, "replaced by the last add");
    assert!(listed[1].get("superseded_seq").is_none(), "current");

    use felix_controlplane_service::model::{Node, NodeLifecycle, NodeSpec, NodeStatus};
    let registered = store
        .register_node(Node {
            node_id: "broker-k".to_string(),
            spec: NodeSpec {
                advertise_addr: "10.0.0.4:7901".to_string(),
                client_addr: None,
                kafka_addr: None,
                region: "us-west-2".to_string(),
                zone: None,
                labels: Default::default(),
                capacity: Default::default(),
            },
            status: NodeStatus {
                lifecycle: NodeLifecycle::Live,
                last_heartbeat_at_millis: 1,
                registered_at_millis: 1,
                incarnation: 0,
                features: Default::default(),
                storage_id: Some("c".repeat(32)),
            },
        })
        .await
        .unwrap();
    let census = serde_json::json!({
        "incarnation": registered.status.incarnation,
        "registered_at_millis": registered.status.registered_at_millis,
        "storage_id": "c".repeat(32),
        "keys_seq": seq,
        "complete": true,
        "older": [{ "kid": old, "keyrings": 2, "offloaded": 0 }],
    });
    let census_uri = "/v1/nodes/broker-k/tenant-key-census";
    let response = app
        .clone()
        .oneshot(census_request(
            "PUT",
            census_uri,
            &viewer,
            Some(census.clone()),
        ))
        .await
        .unwrap();
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "viewing is not managing"
    );
    let mut ahead = census.clone();
    ahead["keys_seq"] = serde_json::json!(seq + 1);
    let response = app
        .clone()
        .oneshot(census_request("PUT", census_uri, &broker, Some(ahead)))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let refused: serde_json::Value = read_json(response).await;
    assert_eq!(refused["code"], "census_refused", "{refused}");
    let mut bad_disk = census.clone();
    bad_disk["storage_id"] = serde_json::json!("not-hex");
    let response = app
        .clone()
        .oneshot(census_request("PUT", census_uri, &broker, Some(bad_disk)))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let response = app
        .clone()
        .oneshot(census_request(
            "PUT",
            "/v1/nodes/nobody/tenant-key-census",
            &token(&keys, vec!["node.manage:cluster:*"]),
            Some(census.clone()),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = app
        .clone()
        .oneshot(census_request("PUT", census_uri, &broker, Some(census)))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let check_uri = format!("/v1/tenants/t1/encryption-keys/{old}/retirement");
    let response = app
        .clone()
        .oneshot(census_request("GET", &check_uri, &broker, None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    for reader in [&viewer, &token(&keys, vec!["tenant.manage:cluster:*"])] {
        let response = app
            .clone()
            .oneshot(census_request("GET", &check_uri, reader, None))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let check: serde_json::Value = read_json(response).await;
        assert_eq!(
            check,
            serde_json::json!({
                "kid": old,
                "retirable": false,
                "blocking": [
                    { "node_id": "broker-k", "reason": "old_build" },
                    { "node_id": "broker-k", "reason": "holds_keyrings", "keyrings": 2 },
                ],
            })
        );
    }
    let response = app
        .clone()
        .oneshot(census_request(
            "GET",
            "/v1/tenants/t1/encryption-keys/nope/retirement",
            &viewer,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// A retire needs `tenant.manage` on the cluster, answers 409 with what
/// blocks it, and once nothing does, removes the sealed form and leaves a
/// tombstone the key answer names. A retried retire answers 200 again.
#[tokio::test]
async fn a_retire_needs_the_cluster_and_a_clear_census() {
    let root = LocalCustody::generate().unwrap();
    let public: Arc<dyn KeyCustody> =
        Arc::new(LocalCustody::from_public_file_bytes(&root.public_file_bytes()).unwrap());
    let (app, store, keys) = setup_with_root(Some(public)).await;
    let manager = token(&keys, vec!["tenant.manage:tenant:t1"]);
    let operator = token(&keys, vec!["tenant.manage:cluster:*"]);
    let broker = token(&keys, vec!["node.manage:node:broker-r"]);
    for _ in 0..2 {
        let response = app
            .clone()
            .oneshot(request("POST", &manager))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }
    let held = store.get_tenant_encryption_keys("t1").await.unwrap();
    let (old, current) = (held.keys[0].kid.clone(), held.current.clone());
    let retire_uri = format!("/v1/tenants/t1/encryption-keys/{old}");

    for (who, status) in [
        (&manager, StatusCode::FORBIDDEN),
        (&broker, StatusCode::FORBIDDEN),
    ] {
        let response = app
            .clone()
            .oneshot(census_request("DELETE", &retire_uri, who, None))
            .await
            .unwrap();
        assert_eq!(response.status(), status);
    }
    let response = app
        .clone()
        .oneshot(census_request(
            "DELETE",
            "/v1/tenants/t1/encryption-keys/nope",
            &operator,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let response = app
        .clone()
        .oneshot(census_request("DELETE", &retire_uri, &operator, None))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let blocked: serde_json::Value = read_json(response).await;
    assert_eq!(
        blocked,
        serde_json::json!({
            "kid": old,
            "retirable": false,
            "blocking": [{ "reason": "no_nodes" }],
        })
    );
    let response = app
        .clone()
        .oneshot(census_request(
            "DELETE",
            &format!("/v1/tenants/t1/encryption-keys/{current}"),
            &operator,
            None,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let blocked: serde_json::Value = read_json(response).await;
    assert_eq!(blocked["blocking"][0]["reason"], "current", "{blocked}");

    use felix_controlplane_service::model::{Node, NodeLifecycle, NodeSpec, NodeStatus};
    let registered = store
        .register_node(Node {
            node_id: "broker-r".to_string(),
            spec: NodeSpec {
                advertise_addr: "10.0.0.5:7901".to_string(),
                client_addr: None,
                kafka_addr: None,
                region: "us-west-2".to_string(),
                zone: None,
                labels: Default::default(),
                capacity: Default::default(),
            },
            status: NodeStatus {
                lifecycle: NodeLifecycle::Live,
                last_heartbeat_at_millis: 1,
                registered_at_millis: 1,
                incarnation: 0,
                features: ["tenant_key_retire".to_string()].into(),
                storage_id: Some("d".repeat(32)),
            },
        })
        .await
        .unwrap();
    let seq = store.tenant_keys_seq().await.unwrap();
    let response = app
        .clone()
        .oneshot(census_request(
            "PUT",
            "/v1/nodes/broker-r/tenant-key-census",
            &broker,
            Some(serde_json::json!({
                "incarnation": registered.status.incarnation,
                "registered_at_millis": registered.status.registered_at_millis,
                "storage_id": "d".repeat(32),
                "keys_seq": seq,
                "complete": true,
                "older": [{ "kid": current, "keyrings": 4, "offloaded": 0 }],
            })),
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    for _ in 0..2 {
        let response = app
            .clone()
            .oneshot(census_request("DELETE", &retire_uri, &operator, None))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let after: serde_json::Value = read_json(response).await;
        assert_eq!(after["current"], current.as_str());
        assert_eq!(after["keys"].as_array().unwrap().len(), 1);
        assert_eq!(after["retired"][0]["kid"], old.as_str(), "{after}");
        assert!(after["retired"][0].get("sealed").is_none());
    }
    let viewer = token(&keys, vec!["node.view:cluster:*"]);
    let response = app
        .clone()
        .oneshot(census_request("GET", "/v1/encryption-keys", &viewer, None))
        .await
        .unwrap();
    let snapshot: serde_json::Value = read_json(response).await;
    assert_eq!(snapshot["seq"], seq + 1, "a retire raises the counter");
    assert_eq!(snapshot["tenants"]["t1"]["retired"][0]["kid"], old.as_str());
    assert!(
        !snapshot.to_string().contains(&held.keys[0].sealed),
        "the sealed form is gone"
    );
    let response = app
        .clone()
        .oneshot(census_request(
            "GET",
            &format!("{retire_uri}/retirement"),
            &viewer,
            None,
        ))
        .await
        .unwrap();
    let check: serde_json::Value = read_json(response).await;
    assert_eq!(
        check,
        serde_json::json!({ "kid": old, "retirable": false, "blocking": [], "retired": true })
    );
}
