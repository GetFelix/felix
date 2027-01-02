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

/// **Storage-usage reporting and tenant storage `GET` enforce RBAC, input
/// validation, and node fencing**: `POST /v1/nodes/{node_id}/storage-usage`
/// requires `node.manage`, validates `storage_id` and the 1024-shard cap,
/// fences stale incarnations, and feeds `GET /v1/tenants/{tenant_id}/storage`
/// (readable by cluster operators and that tenant's admin, not other tenants).
#[tokio::test]
async fn storage_usage_and_tenant_storage_endpoints_enforce_rbac_validation_and_fencing() {
    use axum::http::StatusCode;

    use crate::model::{ShardAssignment, ShardKey, ShardKind, ShardState, StreamKey};

    const SID: &str = "0123456789abcdef0123456789abcdef";
    const MIB: u64 = crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES;

    let (store, keys) = crate::test_support::one_shard_cluster().await;
    let mut node_a = crate::store::contract::nodes::node("broker-a", 7501);
    node_a.status.storage_id = Some(SID.to_string());
    let reg = store.register_node(node_a).await.expect("register");
    let stream = store
        .get_stream(&StreamKey {
            tenant_id: "t1".into(),
            namespace: "ns".into(),
            stream: "orders".into(),
        })
        .await
        .expect("stream");
    store
        .put_shard_assignment(ShardAssignment {
            key: ShardKey {
                tenant_id: "t1".into(),
                namespace: "ns".into(),
                stream: "orders".into(),
                kind: ShardKind::Stream,
                shard: 0,
            },
            leader: "broker-a".into(),
            replicas: vec!["broker-x".into()],
            generation: 1,
            state: ShardState::Active,
            successor: None,
            joining: None,
            move_started_at_millis: None,
            move_reason: None,
            incarnation: stream.incarnation,
            fence_storage_ids: Default::default(),
            member_storage_ids: Default::default(),
            learners: Default::default(),
            pending_set: None,
            previous_generation: None,
            placed: None,
            switch: None,
            raft: Default::default(),
            readmitted: Default::default(),
        })
        .await
        .expect("assign");

    async fn post_json(
        store: Arc<MetadataStore>,
        uri: &str,
        token: &str,
        body: serde_json::Value,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        use tower::ServiceExt;
        let request = axum::http::Request::builder()
            .method("POST")
            .uri(uri)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body.to_string()))
            .expect("request");
        let response = build_router(crate::test_support::app_state_ready(store))
            .oneshot(request)
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    let node_view = crate::test_support::token(&keys, &["node.view:cluster:*"]);
    let node_manage = crate::test_support::token(&keys, &["node.manage:cluster:*"]);
    let cluster_tenant_mgr = crate::test_support::token(&keys, &["tenant.manage:cluster:*"]);

    // 1. Missing node.manage -> 403.
    let valid_body = serde_json::json!({
        "incarnation": reg.status.incarnation,
        "storage_id": SID,
        "sequence": 1,
        "control_plane_term": 1,
        "full": true,
        "disk_low": false,
        "shards": [{
            "tenant_id": "t1",
            "namespace": "ns",
            "stream": "orders",
            "kind": "stream",
            "shard": 0,
            "incarnation": stream.incarnation,
            "term": 2,
            "bytes": 3 * MIB
        }],
        "kept_bytes": {"t1": 512}
    });
    let (status, _) = post_json(
        store.clone(),
        "/v1/nodes/broker-a/storage-usage",
        &node_view,
        valid_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 2. Malformed storage_id -> 400.
    let mut bad_sid = valid_body.clone();
    bad_sid["storage_id"] = serde_json::json!("not-hex");
    let (status, _) = post_json(
        store.clone(),
        "/v1/nodes/broker-a/storage-usage",
        &node_manage,
        bad_sid,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 3. Stale incarnation -> 409.
    let mut stale_inc = valid_body.clone();
    stale_inc["incarnation"] = serde_json::json!(reg.status.incarnation + 99);
    let (status, _) = post_json(
        store.clone(),
        "/v1/nodes/broker-a/storage-usage",
        &node_manage,
        stale_inc,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // 4. Unknown node -> 404.
    let (status, _) = post_json(
        store.clone(),
        "/v1/nodes/nobody/storage-usage",
        &node_manage,
        valid_body.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 5. Valid report -> 200 and GET /v1/tenants/t1/storage reflects 2 replicas * 3 MiB + kept_bytes.
    let (status, report_ans) = post_json(
        store.clone(),
        "/v1/nodes/broker-a/storage-usage",
        &node_manage,
        valid_body,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report_ans}");
    assert_eq!(report_ans["full"], true);

    let (status, usage) = send(
        store.clone(),
        "GET",
        "/v1/tenants/t1/storage",
        &cluster_tenant_mgr,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{usage}");
    assert_eq!(usage["tenant_id"], "t1");
    assert_eq!(usage["used_bytes"], 6 * MIB);
    assert_eq!(usage["kept_bytes"], 512);
    assert_eq!(usage["settled"], true);

    // 6. Tenant admin for t1 can read t1; another tenant's token gets 403; unknown tenant gets 404.
    let t1_admin = token_for(&keys, "t1", &["tenant.manage:tenant:t1"]);
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("t1 keys");
    let (status, _) = send(store.clone(), "GET", "/v1/tenants/t1/storage", &t1_admin).await;
    assert_eq!(status, StatusCode::OK);

    let wrong_scope = crate::test_support::token(&keys, &["node.view:cluster:*"]);
    let (status, _) = send(store.clone(), "GET", "/v1/tenants/t1/storage", &wrong_scope).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = send(
        store.clone(),
        "GET",
        "/v1/tenants/missing/storage",
        &cluster_tenant_mgr,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

/// **Storage limit API enforces RBAC (tenant admin cannot change tenant limit),
/// 409 before `storage_quotas` finalize, and 1 MiB minimum create checks**:
/// durable stream and cache creates that would pass a tenant or namespace
/// limit are refused with 409 `storage_quota_exceeded`, while non-durable
/// streams pass.
#[tokio::test]
async fn storage_limit_api_enforces_rbac_feature_gate_and_create_quota_checks() {
    use axum::http::StatusCode;

    const MIB: u64 = crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES;

    let (store, keys) = crate::test_support::one_shard_cluster().await;
    let mut node_a = crate::store::contract::nodes::node("broker-a", 7602);
    node_a.status.features = felix_common::fleet::IMPLEMENTED
        .iter()
        .map(|f| f.name().to_string())
        .collect();
    store.register_node(node_a).await.expect("register");
    // Ensure broker-x and broker-y from one_shard_cluster also report IMPLEMENTED.
    for (id, port) in [("broker-x", 7100), ("broker-y", 7101)] {
        let mut n = crate::store::contract::nodes::node(id, port);
        n.status.features = felix_common::fleet::IMPLEMENTED
            .iter()
            .map(|f| f.name().to_string())
            .collect();
        store.register_node(n).await.expect("re-register");
    }

    async fn send_json(
        store: Arc<MetadataStore>,
        method: &str,
        uri: &str,
        token: &str,
        body: Option<serde_json::Value>,
    ) -> (axum::http::StatusCode, serde_json::Value) {
        use tower::ServiceExt;
        let mut req = axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {token}"));
        let body = match body {
            Some(v) => {
                req = req.header("content-type", "application/json");
                axum::body::Body::from(v.to_string())
            }
            None => axum::body::Body::empty(),
        };
        let response = build_router(crate::test_support::app_state_ready(store))
            .oneshot(req.body(body).expect("request"))
            .await
            .expect("response");
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let json = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
        (status, json)
    }

    let cluster_mgr = crate::test_support::token(&keys, &["tenant.manage:cluster:*"]);
    let t1_creator = token_for(
        &keys,
        "t1",
        &["stream.manage:stream:t1/*/*", "cache.manage:cache:t1/*/*"],
    );
    let t1_admin = token_for(&keys, "t1", &["tenant.manage:tenant:t1"]);

    // 1. Before storage_quotas is finalized -> 409 Conflict.
    let (status, _) = send_json(
        store.clone(),
        "PUT",
        "/v1/tenants/t1/storage-limit",
        &cluster_mgr,
        Some(serde_json::json!({ "bytes": 4 * MIB })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    for feature in [
        felix_common::fleet::STORAGE_REFUSALS.name(),
        felix_common::fleet::RAFT_SNAPSHOT_OFFSETS.name(),
        felix_common::fleet::STORAGE_QUOTAS.name(),
    ] {
        store.finalize_fleet_feature(feature).await.expect(feature);
    }

    // 2. Tenant administrator CANNOT set or clear the tenant's limit or cluster default.
    let (status, _) = send_json(
        store.clone(),
        "PUT",
        "/v1/tenants/t1/storage-limit",
        &t1_admin,
        Some(serde_json::json!({ "bytes": 100 * MIB })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send_json(
        store.clone(),
        "DELETE",
        "/v1/tenants/t1/storage-limit",
        &t1_admin,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = send_json(
        store.clone(),
        "PUT",
        "/v1/storage-limit",
        &t1_admin,
        Some(serde_json::json!({ "bytes": 100 * MIB })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 3. Invalid request body -> 400.
    let (status, _) = send_json(
        store.clone(),
        "PUT",
        "/v1/tenants/t1/storage-limit",
        &cluster_mgr,
        Some(serde_json::json!({ "bytes": 4 * MIB, "unlimited": true })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 4. Cluster operator sets default = 10 MiB, tenant t1 = 2 MiB (existing `orders` stream is 1 shard * RF 2 = 2 MiB).
    let (status, _) = send_json(
        store.clone(),
        "PUT",
        "/v1/storage-limit",
        &cluster_mgr,
        Some(serde_json::json!({ "bytes": 10 * MIB })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send_json(
        store.clone(),
        "PUT",
        "/v1/tenants/t1/storage-limit",
        &cluster_mgr,
        Some(serde_json::json!({ "bytes": 2 * MIB })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Tenant admin CAN set a namespace limit and read GET /v1/tenants/t1/storage.
    let (status, _) = send_json(
        store.clone(),
        "PUT",
        "/v1/tenants/t1/namespaces/ns/storage-limit",
        &t1_admin,
        Some(serde_json::json!({ "bytes": 5 * MIB })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let (status, usage) = send(store.clone(), "GET", "/v1/tenants/t1/storage", &t1_admin).await;
    assert_eq!(status, StatusCode::OK, "{usage}");
    assert_eq!(usage["limit_bytes"], 2 * MIB);
    assert_eq!(usage["used_bytes"], 2 * MIB);
    assert_eq!(usage["namespaces"][0]["limit_bytes"], 5 * MIB);

    // 5. Create check: at 2 MiB used / 2 MiB limit, creating a new durable stream or cache is refused with 409 storage_quota_exceeded.
    let (status, body) = send_json(
        store.clone(),
        "POST",
        "/v1/tenants/t1/namespaces/ns/streams",
        &t1_creator,
        Some(serde_json::json!({
            "stream": "extra",
            "kind": "Stream",
            "shards": 1,
            "replication_factor": 1,
            "retention": { "max_age_seconds": null, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtMostOnce",
            "durable": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "storage_quota_exceeded");

    let (status, body) = send_json(
        store.clone(),
        "POST",
        "/v1/tenants/t1/namespaces/ns/caches",
        &t1_creator,
        Some(serde_json::json!({
            "cache": "kv1",
            "display_name": "KV1",
            "shards": 1,
            "replication_factor": 1
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "storage_quota_exceeded");

    // Non-durable stream uses 0 disk bytes and passes at the limit.
    let (status, body) = send_json(
        store.clone(),
        "POST",
        "/v1/tenants/t1/namespaces/ns/streams",
        &t1_creator,
        Some(serde_json::json!({
            "stream": "ephemeral",
            "kind": "Stream",
            "shards": 1,
            "replication_factor": 1,
            "retention": { "max_age_seconds": null, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtMostOnce",
            "durable": false
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // Clearing tenant override falls back to cluster default (10 MiB), so a 1 MiB cache now passes
    // (within ns limit 5 MiB too).
    let (status, _) = send_json(
        store.clone(),
        "DELETE",
        "/v1/tenants/t1/storage-limit",
        &cluster_mgr,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, body) = send_json(
        store.clone(),
        "POST",
        "/v1/tenants/t1/namespaces/ns/caches",
        &t1_creator,
        Some(serde_json::json!({
            "cache": "kv1",
            "display_name": "KV1",
            "shards": 1,
            "replication_factor": 1
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn stream_creation_enforces_shard_rf_and_tenant_stream_caps() {
    use axum::http::StatusCode;
    use tower::ServiceExt;

    let store = Arc::new(MetadataStore::in_memory(crate::store::StoreConfig {
        changes_limit: 100,
        change_retention_max_rows: None,
    }));
    let keys = crate::auth::keys::generate_signing_keys().expect("keys");
    for tenant in ["t1", "t2"] {
        store
            .create_tenant(crate::model::Tenant {
                tenant_id: tenant.to_string(),
                display_name: tenant.to_string(),
            })
            .await
            .expect("tenant");
        store
            .create_namespace(crate::model::Namespace {
                tenant_id: tenant.to_string(),
                namespace: "ns".to_string(),
                display_name: "ns".to_string(),
            })
            .await
            .expect("ns");
        store
            .set_tenant_signing_keys(tenant, keys.clone())
            .await
            .expect("keys");
    }

    let make_state = || {
        let mut state = crate::test_support::app_state_ready(Arc::clone(&store));
        state.stream_limits = crate::config::StreamLimitsConfig {
            max_shards_per_stream: 4,
            max_replication_factor: 3,
            max_streams_per_tenant: 2,
        };
        state
    };
    let post = |uri: &str, token: &str, body: serde_json::Value| {
        let router = build_router(make_state());
        let request = axum::http::Request::builder()
            .method("POST")
            .uri(uri)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body.to_string()))
            .expect("request");
        async move {
            let response = router.oneshot(request).await.expect("response");
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            let json = serde_json::from_slice::<serde_json::Value>(&bytes)
                .unwrap_or(serde_json::Value::Null);
            (status, json)
        }
    };
    let stream_req = |name: &str, shards: u32, rf: u32| {
        serde_json::json!({
            "stream": name,
            "kind": "Stream",
            "shards": shards,
            "replication_factor": rf,
            "retention": { "max_age_seconds": null, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": true
        })
    };

    let t1_tok = token_for(&keys, "t1", &["stream.create:stream:t1/ns/*"]);
    let t2_tok = token_for(&keys, "t2", &["stream.create:stream:t2/ns/*"]);

    // 1. Single create: shards == 0, shards > max, rf == 0, rf > max -> 400.
    for bad in [
        stream_req("s-zero-shards", 0, 1),
        stream_req("s-many-shards", 5, 1),
        stream_req("s-zero-rf", 1, 0),
        stream_req("s-high-rf", 1, 4),
    ] {
        let (status, body) = post("/v1/tenants/t1/namespaces/ns/streams", &t1_tok, bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["code"], "validation_error");
    }

    // 2. Single create up to per-tenant ceiling (2) succeeds, third -> 409 limit_exceeded.
    let (status, body) = post(
        "/v1/tenants/t1/namespaces/ns/streams",
        &t1_tok,
        stream_req("s1", 4, 3),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // Batch create with invalid shards -> 400 and creates nothing.
    let (status, body) = post(
        "/v1/tenants/t1/namespaces/ns/resources",
        &t1_tok,
        serde_json::json!({
            "streams": [stream_req("s2", 1, 1), stream_req("s-bad", 5, 1)],
            "caches": []
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    assert_eq!(store.count_tenant_streams("t1").await.expect("count"), 1);

    // Batch create that would push t1 from 1 to 3 (> 2) -> 409 limit_exceeded and creates nothing.
    let (status, body) = post(
        "/v1/tenants/t1/namespaces/ns/resources",
        &t1_tok,
        serde_json::json!({
            "streams": [stream_req("s2", 1, 1), stream_req("s3", 1, 1)],
            "caches": []
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "limit_exceeded");
    assert_eq!(store.count_tenant_streams("t1").await.expect("count"), 1);

    // Batch create adding s2 (bringing t1 to 2) + idempotent s1 -> 201 Created.
    let (status, body) = post(
        "/v1/tenants/t1/namespaces/ns/resources",
        &t1_tok,
        serde_json::json!({
            "streams": [stream_req("s1", 4, 3), stream_req("s2", 1, 1)],
            "caches": []
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(store.count_tenant_streams("t1").await.expect("count"), 2);

    // Single create at ceiling -> 409 limit_exceeded.
    let (status, body) = post(
        "/v1/tenants/t1/namespaces/ns/streams",
        &t1_tok,
        stream_req("s3", 1, 1),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "limit_exceeded");

    // Idempotent repeat of s1 (single and batch) while at ceiling -> 200 OK.
    let (status, body) = post(
        "/v1/tenants/t1/namespaces/ns/streams",
        &t1_tok,
        stream_req("s1", 4, 3),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = post(
        "/v1/tenants/t1/namespaces/ns/resources",
        &t1_tok,
        serde_json::json!({
            "streams": [stream_req("s1", 4, 3), stream_req("s2", 1, 1)],
            "caches": []
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Another tenant (t2) has its own quota and can still create streams.
    let (status, body) = post(
        "/v1/tenants/t2/namespaces/ns/streams",
        &t2_tok,
        stream_req("other", 1, 1),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
