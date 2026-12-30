use crate::store::MetadataStore;
use std::sync::Arc;

use super::*;
use crate::store::StoreConfig;

fn test_state() -> AppState {
    let store = MetadataStore::in_memory(StoreConfig {
        changes_limit: crate::config::DEFAULT_CHANGES_LIMIT,
        change_retention_max_rows: Some(crate::config::DEFAULT_CHANGE_RETENTION_MAX_ROWS),
    });
    crate::test_support::app_state_ready(Arc::new(store))
}

#[tokio::test]
async fn ensure_tenant_exists_returns_not_found() {
    let state = test_state();
    let err = ensure_tenant_exists(&state, "missing").await.unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn ensure_tenant_namespace_checks_both() {
    let state = test_state();
    let err = ensure_tenant_namespace(&state, "missing", "ns")
        .await
        .unwrap_err();
    assert_eq!(err.status, axum::http::StatusCode::NOT_FOUND);

    // Insert a tenant and namespace, then validate success.
    state
        .store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant".to_string(),
        })
        .await
        .expect("tenant");
    state
        .store
        .create_namespace(crate::model::Namespace {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            display_name: "Default".to_string(),
        })
        .await
        .expect("namespace");

    ensure_tenant_namespace(&state, "t1", "default")
        .await
        .expect("exists");
}

/// One request through the router, answered with its status and JSON body.
async fn send(
    store: Arc<MetadataStore>,
    method: &str,
    uri: &str,
    token: &str,
) -> (axum::http::StatusCode, serde_json::Value) {
    use tower::ServiceExt;
    let request = axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .body(axum::body::Body::empty())
        .expect("request");
    let response = build_router(crate::test_support::app_state_ready(store))
        .oneshot(request)
        .await
        .expect("response");
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    let json = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    (status, json)
}

/// **Declaring a directory dead answers each store refusal with its own
/// status**: 404 for a node never registered, 409 for one still serving or
/// with no storage id to name. Once declared, the listing shows it.
#[tokio::test]
async fn declaring_a_node_dead_maps_each_refusal_to_its_status() {
    use axum::http::StatusCode;

    use crate::model::NodeLifecycle;

    use crate::store::contract::nodes::node;

    let (store, keys) = crate::test_support::one_shard_cluster().await;
    let manage = crate::test_support::token(&keys, &["node.manage:cluster:*"]);
    let declare = |id: &str| format!("/v1/nodes/{id}/declare-dead");

    let (status, _) = send(store.clone(), "POST", &declare("nobody"), &manage).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = send(store.clone(), "POST", &declare("broker-x"), &manage).await;
    assert_eq!(status, StatusCode::CONFLICT, "a live node is serving");

    let mut no_disk = node("broker-z", 7700);
    no_disk.status.storage_id = None;
    store.register_node(no_disk).await.expect("register");
    store
        .set_node_lifecycle("broker-z", NodeLifecycle::Down)
        .await
        .expect("down");
    let (status, body) = send(store.clone(), "POST", &declare("broker-z"), &manage).await;
    assert_eq!(status, StatusCode::OK, "declared by its node id alone");
    assert_eq!(body["storage_id"], "");

    let mut on_disk = node("broker-w", 7701);
    on_disk.status.storage_id = Some("a".repeat(32));
    store.register_node(on_disk).await.expect("register");
    store
        .set_node_lifecycle("broker-w", NodeLifecycle::Left)
        .await
        .expect("left");
    let (status, body) = send(store.clone(), "POST", &declare("broker-w"), &manage).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["node_id"], "broker-w");
    assert_eq!(body["storage_id"], "a".repeat(32));

    // Listing is a view, a permission of its own.
    let view = crate::test_support::token(&keys, &["node.view:cluster:*"]);
    let (status, body) = send(store.clone(), "GET", "/v1/fleet/declared-dead", &view).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body,
        serde_json::json!([
            { "node_id": "broker-w", "storage_id": "a".repeat(32) },
            { "node_id": "broker-z", "storage_id": "" },
        ])
    );
}

/// **Declaring a node dead needs `node.manage`**: it cannot be undone, so a
/// token that may only view nodes is refused and nothing is recorded.
#[tokio::test]
async fn declaring_a_node_dead_needs_node_manage() {
    let (store, keys) = crate::test_support::one_shard_cluster().await;
    let view = crate::test_support::token(&keys, &["node.view:cluster:*"]);
    let (status, _) = send(
        store.clone(),
        "POST",
        "/v1/nodes/broker-x/declare-dead",
        &view,
    )
    .await;
    assert_eq!(status, axum::http::StatusCode::FORBIDDEN);
    assert!(store.declared_dead().await.expect("dead").is_empty());
}

/// A store with tenants `ops` and `t1` (the latter with namespace
/// `default`) whose keys sign the returned tokens, built before any failure
/// is injected.
async fn seeded_for_failures() -> (
    Arc<MetadataStore>,
    crate::auth::felix_token::TenantSigningKeys,
) {
    use crate::model::{Namespace, Tenant};
    let keys = crate::auth::keys::generate_signing_keys().expect("keys");
    let store = Arc::new(MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    for tenant_id in ["ops", "t1"] {
        store
            .create_tenant(Tenant {
                tenant_id: tenant_id.to_string(),
                display_name: tenant_id.to_string(),
            })
            .await
            .expect("tenant");
        store
            .set_tenant_signing_keys(tenant_id, keys.clone())
            .await
            .expect("keys");
    }
    store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "default".to_string(),
            display_name: "Default".to_string(),
        })
        .await
        .expect("namespace");
    (store, keys)
}

fn token_for(
    keys: &crate::auth::felix_token::TenantSigningKeys,
    tenant_id: &str,
    perms: &[&str],
) -> String {
    crate::auth::felix_token::mint_token_for(
        keys,
        tenant_id,
        "p:test",
        perms.iter().map(|perm| perm.to_string()).collect(),
        std::time::Duration::from_secs(900),
        crate::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token")
}

fn operator_token(keys: &crate::auth::felix_token::TenantSigningKeys) -> String {
    token_for(
        keys,
        "ops",
        &["tenant.manage:cluster:*", "node.view:cluster:*"],
    )
}

fn tenant_admin_token(keys: &crate::auth::felix_token::TenantSigningKeys) -> String {
    token_for(
        keys,
        "t1",
        &[
            "tenant.manage:tenant:t1",
            "ns.manage:namespace:t1/*",
            "stream.manage:stream:t1/*/*",
            "cache.manage:cache:t1/*/*",
        ],
    )
}

fn fail_everything(store: &MetadataStore) {
    store
        .applied_state()
        .faults
        .unavailable
        .store(true, std::sync::atomic::Ordering::SeqCst);
}

/// One request with an optional JSON body, answered with its status.
async fn status_of(
    app: &axum::Router,
    method: &str,
    uri: &str,
    token: &str,
    body: Option<serde_json::Value>,
) -> axum::http::StatusCode {
    use tower::ServiceExt;
    let mut request = axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"));
    let body = match body {
        Some(body) => {
            request = request.header("content-type", "application/json");
            axum::body::Body::from(body.to_string())
        }
        None => axum::body::Body::empty(),
    };
    app.clone()
        .oneshot(request.body(body).expect("request"))
        .await
        .expect("response")
        .status()
}

/// Health answers 503 when the store does not, and it must probe the *real*
/// store to do so: a readiness wired to something that cannot fail would
/// pass this while the endpoint reported ready during an outage.
#[tokio::test]
async fn system_health_reports_unavailable_on_store_failure() {
    use axum::http::StatusCode;
    let (store, _) = seeded_for_failures().await;
    fail_everything(&store);
    let app = build_router(crate::test_support::app_state(
        Arc::clone(&store),
        Arc::new(crate::api::readiness::StoreProbe(store)),
    ));

    // 503, not 500: a load balancer acts on this, and a 500 reads as a fault.
    assert_eq!(
        status_of(&app, "GET", "/v1/system/health", "", None).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    // Liveness is unaffected, so an unreachable database never restarts the
    // process.
    assert_eq!(
        status_of(&app, "GET", "/v1/system/live", "", None).await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn tenant_endpoints_report_internal_error_on_store_failure() {
    use axum::http::StatusCode;
    let (store, keys) = seeded_for_failures().await;
    fail_everything(&store);
    let app = build_router(crate::test_support::app_state_ready(store));
    let op = operator_token(&keys);

    let create = serde_json::json!({"tenant_id": "t9", "display_name": "Tenant Nine"});
    for (method, uri, body) in [
        ("GET", "/v1/tenants", None),
        ("POST", "/v1/tenants", Some(create)),
        ("DELETE", "/v1/tenants/t1", None),
        ("GET", "/v1/tenants/snapshot", None),
        ("GET", "/v1/tenants/changes?since=0", None),
    ] {
        assert_eq!(
            status_of(&app, method, uri, &op, body).await,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method} {uri}"
        );
    }
}

#[tokio::test]
async fn stream_and_cache_endpoints_report_internal_error_after_scope_checks() {
    use axum::http::StatusCode;
    let (store, keys) = seeded_for_failures().await;
    fail_everything(&store);
    let app = build_router(crate::test_support::app_state_ready(store));
    let admin = tenant_admin_token(&keys);

    let stream = serde_json::json!({
        "stream": "orders",
        "kind": "Stream",
        "shards": 1,
        "retention": { "max_age_seconds": 3600, "max_size_bytes": null },
        "consistency": "Leader",
        "delivery": "AtLeastOnce",
        "durable": false
    });
    let cache = serde_json::json!({"cache": "primary", "display_name": "Primary"});
    let streams = "/v1/tenants/t1/namespaces/default/streams";
    let caches = "/v1/tenants/t1/namespaces/default/caches";
    for (method, uri, body) in [
        ("POST", streams.to_string(), Some(stream)),
        ("GET", format!("{streams}/orders"), None),
        (
            "PATCH",
            format!("{streams}/orders"),
            Some(serde_json::json!({ "durable": true })),
        ),
        ("DELETE", format!("{streams}/orders"), None),
        ("POST", caches.to_string(), Some(cache)),
        ("GET", format!("{caches}/primary"), None),
        (
            "PATCH",
            format!("{caches}/primary"),
            Some(serde_json::json!({ "display_name": "Updated" })),
        ),
        ("DELETE", format!("{caches}/primary"), None),
    ] {
        assert_eq!(
            status_of(&app, method, &uri, &admin, body).await,
            StatusCode::INTERNAL_SERVER_ERROR,
            "{method} {uri}"
        );
    }
}

#[tokio::test]
async fn stream_and_cache_create_report_not_found_when_store_reports_missing_namespace() {
    use axum::http::StatusCode;
    let (store, keys) = seeded_for_failures().await;
    store
        .applied_state()
        .faults
        .creates_not_found
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let app = build_router(crate::test_support::app_state_ready(store));
    let admin = tenant_admin_token(&keys);

    let stream = serde_json::json!({
        "stream": "orders",
        "kind": "Stream",
        "shards": 1,
        "retention": { "max_age_seconds": 3600, "max_size_bytes": null },
        "consistency": "Leader",
        "delivery": "AtLeastOnce",
        "durable": false
    });
    assert_eq!(
        status_of(
            &app,
            "POST",
            "/v1/tenants/t1/namespaces/default/streams",
            &admin,
            Some(stream)
        )
        .await,
        StatusCode::NOT_FOUND
    );
    let cache = serde_json::json!({"cache": "primary", "display_name": "Primary"});
    assert_eq!(
        status_of(
            &app,
            "POST",
            "/v1/tenants/t1/namespaces/default/caches",
            &admin,
            Some(cache)
        )
        .await,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn bootstrap_initialize_reports_internal_error_when_signing_key_ensure_fails() {
    use axum::http::StatusCode;
    use tower::ServiceExt;
    let store = Arc::new(MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    store
        .create_tenant(crate::model::Tenant {
            tenant_id: "t1".to_string(),
            display_name: "Tenant One".to_string(),
        })
        .await
        .expect("tenant");
    fail_everything(&store);
    let mut state = crate::test_support::app_state_ready(store);
    state.bootstrap_enabled = true;
    state.bootstrap_tokens = vec!["secret".to_string()];
    let app = crate::api::router::build_bootstrap_router(state);

    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/internal/bootstrap/tenants/t1/initialize")
        .header("content-type", "application/json")
        .header("X-Felix-Bootstrap-Token", "secret")
        .body(axum::body::Body::from(
            serde_json::json!({
                "display_name": "Tenant One",
                "idp_issuers": [],
                "initial_admin_principals": ["p:admin"]
            })
            .to_string(),
        ))
        .expect("request");
    let response = app.oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
async fn bootstrap_initialize_seeds_default_rules_when_request_names_another_tenant() {
    use axum::http::StatusCode;
    use tower::ServiceExt;

    let store = Arc::new(MetadataStore::in_memory(StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: Some(1_000),
    }));
    let mut state = crate::test_support::app_state_ready(Arc::clone(&store));
    state.bootstrap_enabled = true;
    state.bootstrap_tokens = vec!["secret".to_string()];
    let app = crate::api::router::build_bootstrap_router(state);

    let request = axum::http::Request::builder()
        .method("POST")
        .uri("/internal/bootstrap/tenants/tenant-b/initialize")
        .header("content-type", "application/json")
        .header("X-Felix-Bootstrap-Token", "secret")
        .body(axum::body::Body::from(
            serde_json::json!({
                "display_name": "Tenant B",
                "idp_issuers": [],
                "initial_admin_principals": ["p:admin-b"],
                "policies": [
                    {
                        "subject": "role:tenant-admin",
                        "object": "tenant:tenant-a",
                        "action": "tenant.manage"
                    },
                    {
                        "subject": "role:tenant-admin",
                        "object": "tenant:tenant-a",
                        "action": "rbac.view"
                    },
                    {
                        "subject": "role:tenant-admin",
                        "object": "tenant:tenant-a",
                        "action": "rbac.policy.manage"
                    },
                    {
                        "subject": "role:tenant-admin",
                        "object": "tenant:tenant-a",
                        "action": "rbac.assignment.manage"
                    },
                    {
                        "subject": "role:tenant-admin",
                        "object": "namespace:tenant-a/*",
                        "action": "ns.manage"
                    }
                ]
            })
            .to_string(),
        ))
        .expect("request");

    let response = app.oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::OK);

    let policies = store
        .list_rbac_policies("tenant-b")
        .await
        .expect("list policies");
    for (object, action) in [
        ("tenant:tenant-b", "tenant.manage"),
        ("tenant:tenant-b", "rbac.view"),
        ("tenant:tenant-b", "rbac.policy.manage"),
        ("tenant:tenant-b", "rbac.assignment.manage"),
        ("namespace:tenant-b/*", "ns.manage"),
    ] {
        assert!(
            policies.iter().any(|p| p.subject == "role:tenant-admin"
                && p.object == object
                && p.action == action),
            "missing default rule ({object}, {action}) in {policies:?}"
        );
    }
}
