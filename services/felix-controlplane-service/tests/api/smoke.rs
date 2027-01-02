use felix_controlplane_service::store::MetadataStore;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use felix_controlplane_service::api::types::{FeatureFlags, Region};
use felix_controlplane_service::api::{AppState, build_router};
use tower::ServiceExt;

use crate::common::read_json;
use crate::common::{Credentials, json_request_as, request_as, seed_credentials};

struct Harness {
    app: axum::routing::RouterIntoService<axum::body::Body, ()>,
    store: Arc<MetadataStore>,
    credentials: Credentials,
}

impl Harness {
    fn operator(&self) -> String {
        self.credentials.operator()
    }

    fn admin(&self, tenant_id: &str) -> String {
        self.credentials.tenant_admin(tenant_id)
    }

    /// Create `tenant_id` through the API, as an operator, and bind the test
    /// keys to it so the admin tokens minted here verify.
    async fn create_tenant(&self, tenant_id: &str) {
        let create = json_request_as(
            "POST",
            "/v1/tenants",
            &self.operator(),
            serde_json::json!({
                "tenant_id": tenant_id,
                "display_name": "Tenant One"
            }),
        );
        let response = self.app.clone().oneshot(create).await.expect("tenant");
        assert_eq!(response.status(), StatusCode::CREATED);
        self.credentials.adopt(self.store.as_ref(), tenant_id).await;
    }
}

async fn harness(region_id: &str) -> Harness {
    let store = Arc::new(felix_controlplane_service::store::MetadataStore::in_memory(
        felix_controlplane_service::store::StoreConfig {
            changes_limit: felix_controlplane_service::config::DEFAULT_CHANGES_LIMIT,
            change_retention_max_rows: Some(
                felix_controlplane_service::config::DEFAULT_CHANGE_RETENTION_MAX_ROWS,
            ),
        },
    ));
    let credentials = seed_credentials(store.as_ref()).await;
    let state = AppState {
        region: Region {
            region_id: region_id.to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: store.is_durable(),
            tiered_storage: false,
            bridges: false,
        },
        store: Arc::clone(&store) as Arc<felix_controlplane_service::store::MetadataStore>,
        oidc_validator: felix_controlplane_service::auth::oidc::UpstreamOidcValidator::default(),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: Default::default(),
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
        encryption_root: None,
        stream_limits: Default::default(),
    };
    Harness {
        app: build_router(state).into_service(),
        store,
        credentials,
    }
}

#[tokio::test]
async fn streams_crud_and_changes_smoke() {
    let h = harness("local").await;
    let app = h.app.clone();
    let op = h.operator();
    let admin = h.admin("t1");

    h.create_tenant("t1").await;

    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_namespace)
        .await
        .expect("namespace");
    assert_eq!(response.status(), StatusCode::CREATED);

    let create = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/streams",
        &admin,
        serde_json::json!({
            "stream": "orders",
            "kind": "Stream",
            "shards": 1,
            "retention": { "max_age_seconds": 3600, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": false
        }),
    );
    let response = app.clone().oneshot(create).await.expect("create");
    assert_eq!(response.status(), StatusCode::CREATED);

    let list = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/streams")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list");
    let response = app.clone().oneshot(list).await.expect("list");
    assert_eq!(response.status(), StatusCode::OK);
    let payload = read_json(response).await;
    assert_eq!(payload["items"].as_array().unwrap().len(), 1);

    let get = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/streams/orders")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("get");
    let response = app.clone().oneshot(get).await.expect("get");
    assert_eq!(response.status(), StatusCode::OK);

    let patch = json_request_as(
        "PATCH",
        "/v1/tenants/t1/namespaces/default/streams/orders",
        &admin,
        serde_json::json!({
            "retention": { "max_age_seconds": 7200, "max_size_bytes": null }
        }),
    );
    let response = app.clone().oneshot(patch).await.expect("patch");
    assert_eq!(response.status(), StatusCode::OK);

    let changes = Request::builder()
        .uri("/v1/streams/changes?since=0")
        .header("authorization", format!("Bearer {op}"))
        .body(Body::empty())
        .expect("changes");
    let response = app.clone().oneshot(changes).await.expect("changes");
    assert_eq!(response.status(), StatusCode::OK);
    let payload = read_json(response).await;
    assert!(!payload["items"].as_array().unwrap().is_empty());

    let delete = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1/namespaces/default/streams/orders")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("delete");
    let response = app.clone().oneshot(delete).await.expect("delete");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn caches_crud_and_changes_smoke() {
    let h = harness("local").await;
    let app = h.app.clone();
    let op = h.operator();
    let admin = h.admin("t1");

    h.create_tenant("t1").await;

    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_namespace)
        .await
        .expect("namespace");
    assert_eq!(response.status(), StatusCode::CREATED);

    let create = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/caches",
        &admin,
        serde_json::json!({
            "cache": "primary",
            "display_name": "Primary Cache"
        }),
    );
    let response = app.clone().oneshot(create).await.expect("create");
    assert_eq!(response.status(), StatusCode::CREATED);

    let list = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/caches")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list");
    let response = app.clone().oneshot(list).await.expect("list");
    assert_eq!(response.status(), StatusCode::OK);
    let payload = read_json(response).await;
    assert_eq!(payload["items"].as_array().unwrap().len(), 1);

    let get = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/caches/primary")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("get");
    let response = app.clone().oneshot(get).await.expect("get");
    assert_eq!(response.status(), StatusCode::OK);

    let patch = json_request_as(
        "PATCH",
        "/v1/tenants/t1/namespaces/default/caches/primary",
        &admin,
        serde_json::json!({
            "display_name": "Primary Cache Updated"
        }),
    );
    let response = app.clone().oneshot(patch).await.expect("patch");
    assert_eq!(response.status(), StatusCode::OK);

    let changes = Request::builder()
        .uri("/v1/caches/changes?since=0")
        .header("authorization", format!("Bearer {op}"))
        .body(Body::empty())
        .expect("changes");
    let response = app.clone().oneshot(changes).await.expect("changes");
    assert_eq!(response.status(), StatusCode::OK);
    let payload = read_json(response).await;
    assert!(!payload["items"].as_array().unwrap().is_empty());

    let delete = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1/namespaces/default/caches/primary")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("delete");
    let response = app.clone().oneshot(delete).await.expect("delete");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn system_and_region_endpoints() {
    let h = harness("local").await;
    let app = h.app.clone();

    let info = Request::builder()
        .uri("/v1/system/info")
        .body(Body::empty())
        .expect("info");
    let response = app.clone().oneshot(info).await.expect("info");
    assert_eq!(response.status(), StatusCode::OK);
    let payload = read_json(response).await;
    assert_eq!(payload["region_id"], "local");
    assert_eq!(payload["api_version"], "v1");

    let health = Request::builder()
        .uri("/v1/system/health")
        .body(Body::empty())
        .expect("health");
    let response = app.clone().oneshot(health).await.expect("health");
    assert_eq!(response.status(), StatusCode::OK);
    let payload = read_json(response).await;
    assert_eq!(payload["status"], "ok");

    let regions = Request::builder()
        .uri("/v1/regions")
        .body(Body::empty())
        .expect("regions");
    let response = app.clone().oneshot(regions).await.expect("regions");
    assert_eq!(response.status(), StatusCode::OK);
    let payload = read_json(response).await;
    assert_eq!(payload["items"].as_array().unwrap().len(), 1);

    let get_region = Request::builder()
        .uri("/v1/regions/local")
        .body(Body::empty())
        .expect("get region");
    let response = app.clone().oneshot(get_region).await.expect("get region");
    assert_eq!(response.status(), StatusCode::OK);

    let missing_region = Request::builder()
        .uri("/v1/regions/missing")
        .body(Body::empty())
        .expect("missing region");
    let response = app
        .clone()
        .oneshot(missing_region)
        .await
        .expect("missing region");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn tenant_and_namespace_errors() {
    let h = harness("local").await;
    let app = h.app.clone();
    let op = h.operator();
    let admin = h.admin("t1");

    let list = Request::builder()
        .uri("/v1/tenants")
        .header("authorization", format!("Bearer {op}"))
        .body(Body::empty())
        .expect("list tenants");
    let response = app.clone().oneshot(list).await.expect("list tenants");
    assert_eq!(response.status(), StatusCode::OK);

    h.create_tenant("t1").await;

    let conflict = json_request_as(
        "POST",
        "/v1/tenants",
        &op,
        serde_json::json!({
            "tenant_id": "t1",
            "display_name": "Tenant One Again"
        }),
    );
    let response = app.clone().oneshot(conflict).await.expect("conflict");
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let list_missing_ns = Request::builder()
        .uri("/v1/tenants/missing/namespaces")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list missing ns");
    let response = app
        .clone()
        .oneshot(list_missing_ns)
        .await
        .expect("list missing ns");
    // No keys, so no credential can be valid for it: 401, not a 404 that
    // would say whether the tenant exists.
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let create_missing_ns = json_request_as(
        "POST",
        "/v1/tenants/missing/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_missing_ns)
        .await
        .expect("missing ns");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_namespace)
        .await
        .expect("namespace");
    assert_eq!(response.status(), StatusCode::CREATED);

    let delete_namespace = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1/namespaces/default")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("delete namespace");
    let response = app
        .clone()
        .oneshot(delete_namespace)
        .await
        .expect("delete namespace");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let delete_namespace_missing = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1/namespaces/default")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("delete namespace missing");
    let response = app
        .clone()
        .oneshot(delete_namespace_missing)
        .await
        .expect("delete namespace missing");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let delete_tenant = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1")
        .header("authorization", format!("Bearer {op}"))
        .body(Body::empty())
        .expect("delete tenant");
    let response = app
        .clone()
        .oneshot(delete_tenant)
        .await
        .expect("delete tenant");
    assert_eq!(response.status(), StatusCode::NO_CONTENT);

    let delete_tenant_missing = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1")
        .header("authorization", format!("Bearer {op}"))
        .body(Body::empty())
        .expect("delete tenant missing");
    let response = app
        .clone()
        .oneshot(delete_tenant_missing)
        .await
        .expect("delete tenant missing");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn stream_and_cache_not_found_paths() {
    let h = harness("local").await;
    let app = h.app.clone();
    let admin = h.admin("t1");

    h.create_tenant("t1").await;

    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_namespace)
        .await
        .expect("namespace");
    assert_eq!(response.status(), StatusCode::CREATED);

    let get_stream = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/streams/missing")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("get stream");
    let response = app.clone().oneshot(get_stream).await.expect("get stream");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let patch_stream = json_request_as(
        "PATCH",
        "/v1/tenants/t1/namespaces/default/streams/missing",
        &admin,
        serde_json::json!({
            "durable": true
        }),
    );
    let response = app
        .clone()
        .oneshot(patch_stream)
        .await
        .expect("patch stream");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let get_cache = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/caches/missing")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("get cache");
    let response = app.clone().oneshot(get_cache).await.expect("get cache");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let patch_cache = json_request_as(
        "PATCH",
        "/v1/tenants/t1/namespaces/default/caches/missing",
        &admin,
        serde_json::json!({
            "display_name": "Updated"
        }),
    );
    let response = app.clone().oneshot(patch_cache).await.expect("patch cache");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let list_missing_namespace_streams = Request::builder()
        .uri("/v1/tenants/t1/namespaces/missing/streams")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list missing streams");
    let response = app
        .clone()
        .oneshot(list_missing_namespace_streams)
        .await
        .expect("list missing streams");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let list_missing_namespace_caches = Request::builder()
        .uri("/v1/tenants/t1/namespaces/missing/caches")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list missing caches");
    let response = app
        .clone()
        .oneshot(list_missing_namespace_caches)
        .await
        .expect("list missing caches");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn snapshots_and_changes_endpoints() {
    let h = harness("local").await;
    let app = h.app.clone();
    let op = h.operator();
    let admin = h.admin("t1");

    h.create_tenant("t1").await;

    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_namespace)
        .await
        .expect("namespace");
    assert_eq!(response.status(), StatusCode::CREATED);

    let create_stream = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/streams",
        &admin,
        serde_json::json!({
            "stream": "orders",
            "kind": "Stream",
            "shards": 1,
            "retention": { "max_age_seconds": 3600, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": false
        }),
    );
    let response = app.clone().oneshot(create_stream).await.expect("stream");
    assert_eq!(response.status(), StatusCode::CREATED);

    let create_cache = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/caches",
        &admin,
        serde_json::json!({
            "cache": "primary",
            "display_name": "Primary"
        }),
    );
    let response = app.clone().oneshot(create_cache).await.expect("cache");
    assert_eq!(response.status(), StatusCode::CREATED);

    for path in [
        "/v1/tenants/snapshot",
        "/v1/tenants/changes?since=0",
        "/v1/namespaces/snapshot",
        "/v1/namespaces/changes?since=0",
        "/v1/streams/snapshot",
        "/v1/streams/changes?since=0",
        "/v1/caches/snapshot",
        "/v1/caches/changes?since=0",
    ] {
        let req = request_as("GET", path, &op);
        let response = app.clone().oneshot(req).await.expect("snapshot/changes");
        assert_eq!(response.status(), StatusCode::OK);
        let payload = read_json(response).await;
        assert!(!payload["items"].as_array().unwrap().is_empty());
    }
}

/// A memory backend has no group: the route reports the engine alone, and
/// the snapshots and change pages keep the bytes they always had.
#[tokio::test]
async fn the_cluster_identity_route_on_memory_has_no_group_id() {
    let h = harness("local").await;
    let app = h.app.clone();

    let anonymous = Request::builder()
        .uri("/v1/cluster/identity")
        .body(Body::empty())
        .expect("request");
    let response = app.clone().oneshot(anonymous).await.expect("identity");
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);

    let response = app
        .clone()
        .oneshot(request_as("GET", "/v1/cluster/identity", &h.operator()))
        .await
        .expect("identity");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        read_json(response).await,
        serde_json::json!({"shard_engine": "hybrid"})
    );

    for path in [
        "/v1/tenants/snapshot",
        "/v1/namespaces/snapshot",
        "/v1/streams/snapshot",
        "/v1/caches/snapshot",
        "/v1/tenants/changes?since=0",
        "/v1/namespaces/changes?since=0",
        "/v1/streams/changes?since=0",
        "/v1/caches/changes?since=0",
    ] {
        let response = app
            .clone()
            .oneshot(request_as("GET", path, &h.operator()))
            .await
            .expect("snapshot");
        assert_eq!(response.status(), StatusCode::OK, "{path}");
        let payload = read_json(response).await;
        assert!(payload.get("group_id").is_none(), "{path}: {payload}");
    }
}

#[tokio::test]
async fn stream_and_cache_conflict_and_delete_errors() {
    let h = harness("local").await;
    let app = h.app.clone();
    let admin = h.admin("t1");

    h.create_tenant("t1").await;

    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_namespace)
        .await
        .expect("namespace");
    assert_eq!(response.status(), StatusCode::CREATED);

    let create_stream = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/streams",
        &admin,
        serde_json::json!({
            "stream": "orders",
            "kind": "Stream",
            "shards": 1,
            "retention": { "max_age_seconds": 3600, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": false
        }),
    );
    let response = app.clone().oneshot(create_stream).await.expect("stream");
    assert_eq!(response.status(), StatusCode::CREATED);

    let conflict_stream = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/streams",
        &admin,
        serde_json::json!({
            "stream": "orders",
            "kind": "Stream",
            "shards": 1,
            "retention": { "max_age_seconds": 3600, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": false
        }),
    );
    let response = app
        .clone()
        .oneshot(conflict_stream)
        .await
        .expect("stream conflict");
    // The same configuration again is a no-op, not a conflict.
    assert_eq!(response.status(), StatusCode::OK);

    let patch_stream = json_request_as(
        "PATCH",
        "/v1/tenants/t1/namespaces/default/streams/orders",
        &admin,
        serde_json::json!({
            "retention": { "max_age_seconds": 7200, "max_size_bytes": 1024 },
            "consistency": "Quorum",
            "delivery": "AtMostOnce",
            "durable": true
        }),
    );
    let response = app
        .clone()
        .oneshot(patch_stream)
        .await
        .expect("patch stream");
    assert_eq!(response.status(), StatusCode::OK);

    let create_cache = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/caches",
        &admin,
        serde_json::json!({
            "cache": "primary",
            "display_name": "Primary"
        }),
    );
    let response = app.clone().oneshot(create_cache).await.expect("cache");
    assert_eq!(response.status(), StatusCode::CREATED);

    let conflict_cache = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/caches",
        &admin,
        serde_json::json!({
            "cache": "primary",
            "display_name": "Primary"
        }),
    );
    let response = app
        .clone()
        .oneshot(conflict_cache)
        .await
        .expect("cache conflict");
    assert_eq!(response.status(), StatusCode::OK);

    let patch_cache = json_request_as(
        "PATCH",
        "/v1/tenants/t1/namespaces/default/caches/primary",
        &admin,
        serde_json::json!({ "display_name": "Primary Updated" }),
    );
    let response = app.clone().oneshot(patch_cache).await.expect("patch cache");
    assert_eq!(response.status(), StatusCode::OK);

    let delete_stream = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1/namespaces/default/streams/missing")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("delete stream");
    let response = app
        .clone()
        .oneshot(delete_stream)
        .await
        .expect("delete stream");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    let delete_cache = Request::builder()
        .method("DELETE")
        .uri("/v1/tenants/t1/namespaces/default/caches/missing")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("delete cache");
    let response = app
        .clone()
        .oneshot(delete_cache)
        .await
        .expect("delete cache");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn list_endpoints_return_items() {
    let h = harness("local").await;
    let app = h.app.clone();
    let op = h.operator();
    let admin = h.admin("t1");

    h.create_tenant("t1").await;

    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({
            "namespace": "default",
            "display_name": "Default"
        }),
    );
    let response = app
        .clone()
        .oneshot(create_namespace)
        .await
        .expect("namespace");
    assert_eq!(response.status(), StatusCode::CREATED);

    let create_stream = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/streams",
        &admin,
        serde_json::json!({
            "stream": "orders",
            "kind": "Stream",
            "shards": 1,
            "retention": { "max_age_seconds": 3600, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": false
        }),
    );
    let response = app.clone().oneshot(create_stream).await.expect("stream");
    assert_eq!(response.status(), StatusCode::CREATED);

    let create_cache = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces/default/caches",
        &admin,
        serde_json::json!({
            "cache": "primary",
            "display_name": "Primary"
        }),
    );
    let response = app.clone().oneshot(create_cache).await.expect("cache");
    assert_eq!(response.status(), StatusCode::CREATED);

    let list_tenants = Request::builder()
        .uri("/v1/tenants")
        .header("authorization", format!("Bearer {op}"))
        .body(Body::empty())
        .expect("list tenants");
    let response = app
        .clone()
        .oneshot(list_tenants)
        .await
        .expect("list tenants");
    assert_eq!(response.status(), StatusCode::OK);

    let list_namespaces = Request::builder()
        .uri("/v1/tenants/t1/namespaces")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list namespaces");
    let response = app
        .clone()
        .oneshot(list_namespaces)
        .await
        .expect("list namespaces");
    assert_eq!(response.status(), StatusCode::OK);

    let list_streams = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/streams")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list streams");
    let response = app
        .clone()
        .oneshot(list_streams)
        .await
        .expect("list streams");
    assert_eq!(response.status(), StatusCode::OK);

    let list_caches = Request::builder()
        .uri("/v1/tenants/t1/namespaces/default/caches")
        .header("authorization", format!("Bearer {admin}"))
        .body(Body::empty())
        .expect("list caches");
    let response = app.clone().oneshot(list_caches).await.expect("list caches");
    assert_eq!(response.status(), StatusCode::OK);
}

/// A stream keeps the region it was created with, through a patch; an empty
/// one is refused rather than read as "anywhere".
#[tokio::test]
async fn a_stream_keeps_its_home_region() {
    let h = harness("local").await;
    let app = h.app.clone();
    let admin = h.admin("t1");
    h.create_tenant("t1").await;
    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({ "namespace": "default", "display_name": "Default" }),
    );
    let response = app.clone().oneshot(create_namespace).await.expect("ns");
    assert_eq!(response.status(), StatusCode::CREATED);

    let body = |name: &str, region: &str| {
        serde_json::json!({
            "stream": name,
            "kind": "Stream",
            "shards": 1,
            "retention": { "max_age_seconds": null, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": true,
            "region": region,
        })
    };
    let streams = "/v1/tenants/t1/namespaces/default/streams";
    let blank = json_request_as("POST", streams, &admin, body("blank", " "));
    let response = app.clone().oneshot(blank).await.expect("blank");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let create = json_request_as("POST", streams, &admin, body("orders", "eu"));
    let response = app.clone().oneshot(create).await.expect("create");
    assert_eq!(response.status(), StatusCode::CREATED);

    let patch = json_request_as(
        "PATCH",
        &format!("{streams}/orders"),
        &admin,
        serde_json::json!({ "durable": false }),
    );
    let response = app.clone().oneshot(patch).await.expect("patch");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(read_json(response).await["region"], "eu");
}

/// A stream can be mounted at an MQTT topic prefix when it is created or
/// later, and the prefix is refused when it could never match a topic, when
/// the stream is not durable, or when it overlaps another mount of the
/// tenant. A stream with no mount reads exactly as before.
#[tokio::test]
async fn a_stream_can_be_mounted_and_unmounted() {
    let h = harness("local").await;
    let app = h.app.clone();
    let admin = h.admin("t1");
    h.create_tenant("t1").await;
    let create_namespace = json_request_as(
        "POST",
        "/v1/tenants/t1/namespaces",
        &admin,
        serde_json::json!({ "namespace": "default", "display_name": "Default" }),
    );
    let response = app.clone().oneshot(create_namespace).await.expect("ns");
    assert_eq!(response.status(), StatusCode::CREATED);

    let streams = "/v1/tenants/t1/namespaces/default/streams";
    let body = |name: &str, mount: Option<&str>, durable: bool| {
        let mut body = serde_json::json!({
            "stream": name,
            "kind": "Stream",
            "shards": 1,
            "retention": { "max_age_seconds": null, "max_size_bytes": null },
            "consistency": "Leader",
            "delivery": "AtLeastOnce",
            "durable": durable,
        });
        if let Some(mount) = mount {
            body["mount"] = mount.into();
        }
        body
    };
    let send = |method: &str, uri: &str, body: serde_json::Value| {
        let app = app.clone();
        let request = json_request_as(method, uri, &admin, body);
        async move {
            let response = app.oneshot(request).await.expect("response");
            (response.status(), read_json(response).await)
        }
    };

    let (status, created) = send("POST", streams, body("plain", None, true)).await;
    assert_eq!(status, StatusCode::CREATED);
    assert!(
        created.get("mount").is_none(),
        "an unmounted stream reads as it did before: {created}"
    );

    let (status, created) = send("POST", streams, body("plant", Some("plant/"), true)).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["mount"], "plant/");
    let (status, again) = send("POST", streams, body("plant", Some("plant/"), true)).await;
    assert_eq!(status, StatusCode::OK, "a retried create is not a conflict");
    assert_eq!(again["mount"], "plant/");

    for bad in ["", "plant/+/x", "plant/#", "$SYS/", "a\u{0}b"] {
        let (status, _) = send("POST", streams, body("bad", Some(bad), true)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad:?}");
    }
    let (status, error) = send("POST", streams, body("memory", Some("mem/"), false)).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(error["message"].as_str().unwrap().contains("durable"));

    let (status, error) = send("POST", streams, body("deep", Some("plant/line1/"), true)).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let message = error["message"].as_str().unwrap();
    assert!(
        message.contains("default/plant"),
        "names the other: {message}"
    );
    let (status, _) = send("POST", streams, body("wide", Some("pla"), true)).await;
    assert_eq!(status, StatusCode::CONFLICT);

    let one = format!("{streams}/plain");
    let (status, _) = send("PATCH", &one, serde_json::json!({ "mount": "plant/x/" })).await;
    assert_eq!(status, StatusCode::CONFLICT);
    let (status, _) = send("PATCH", &one, serde_json::json!({ "mount": "" })).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, patched) = send("PATCH", &one, serde_json::json!({ "mount": "dock/" })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(patched["mount"], "dock/");
    let (status, patched) = send("PATCH", &one, serde_json::json!({ "durable": true })).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(patched["mount"], "dock/", "an unrelated patch leaves it");
    let (status, _) = send("PATCH", &one, serde_json::json!({ "durable": false })).await;
    assert_eq!(status, StatusCode::CONFLICT, "not while it is mounted");

    let (status, patched) = send("PATCH", &one, serde_json::json!({ "mount": null })).await;
    assert_eq!(status, StatusCode::OK);
    assert!(patched.get("mount").is_none(), "{patched}");

    // Deleting a stream frees its prefix.
    let delete = request_as("DELETE", &format!("{streams}/plant"), &admin);
    let status = app.clone().oneshot(delete).await.expect("delete").status();
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _) = send("POST", streams, body("deep", Some("plant/line1/"), true)).await;
    assert_eq!(status, StatusCode::CREATED);
}
