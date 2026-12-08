//! HTTP behaviour of the broker heartbeat endpoint.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use felix_controlplane_service::api::types::FeatureFlags;
use felix_controlplane_service::api::{AppState, build_router};
use felix_controlplane_service::config::NodeLivenessConfig;
use felix_controlplane_service::model::{Node, NodeCapacity, NodeLifecycle, NodeSpec, NodeStatus};
use felix_controlplane_service::store::memory::InMemoryStore;
use felix_controlplane_service::store::{AuthStore, ControlPlaneStore, StoreConfig};
use tower::ServiceExt;

use crate::common::json_request;
use crate::common::read_json;

const LIVENESS: NodeLivenessConfig = NodeLivenessConfig {
    heartbeat_interval_ms: 2_000,
    expiry_timeout_ms: 6_000,
    regrant_margin_ms: None,
    sweep_interval_ms: 500,
    shard_reconcile_interval_ms: 5_000,
};

fn node(node_id: &str) -> Node {
    Node {
        node_id: node_id.to_string(),
        spec: NodeSpec {
            advertise_addr: "10.0.0.4:7000".to_string(),
            client_addr: None,
            kafka_addr: None,
            region: "us-west-2".to_string(),
            zone: None,
            labels: BTreeMap::new(),
            capacity: NodeCapacity::default(),
        },
        status: NodeStatus {
            lifecycle: NodeLifecycle::Live,
            last_heartbeat_at_millis: 1,
            registered_at_millis: 1,
            incarnation: 0,
            features: Default::default(),
            storage_id: None,
        },
    }
}

/// A credential covering every node. These tests are about heartbeat
/// behaviour, not authorisation -- `node_write_auth.rs` covers that.
async fn fleet_token(store: &InMemoryStore) -> String {
    let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    felix_controlplane_service::auth::felix_token::mint_token_for(
        &keys,
        "t1",
        "p:operator",
        vec!["node.manage:cluster:*".to_string()],
        Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token")
}

fn authed(bearer: &str, method: &str, uri: &str, body: serde_json::Value) -> Request<Body> {
    let mut request = json_request(method, uri, body);
    request.headers_mut().insert(
        axum::http::header::AUTHORIZATION,
        format!("Bearer {bearer}").parse().expect("header"),
    );
    request
}

async fn app_with(store: Arc<InMemoryStore>) -> axum::routing::RouterIntoService<Body, ()> {
    let state = AppState {
        region: felix_controlplane_service::api::types::Region {
            region_id: "local".to_string(),
            display_name: "Local Region".to_string(),
        },
        api_version: "v1".to_string(),
        features: FeatureFlags {
            durable_storage: store.is_durable(),
            tiered_storage: false,
            bridges: false,
        },
        store,
        oidc_validator: felix_controlplane_service::auth::oidc::UpstreamOidcValidator::default(),
        bootstrap_enabled: false,
        bootstrap_tokens: Vec::new(),
        operator_token_digests: Vec::new(),
        node_liveness: LIVENESS,
        readiness: std::sync::Arc::new(felix_controlplane_service::api::readiness::Readiness::new(
            std::sync::Arc::new(felix_controlplane_service::api::readiness::AlwaysReady),
        )),
        in_flight: Default::default(),
        placement_wakes: Default::default(),
        move_policy: Default::default(),
        new_cluster: Default::default(),
        audit: Default::default(),
    };
    build_router(state).into_service()
}

fn store() -> Arc<InMemoryStore> {
    Arc::new(InMemoryStore::new(StoreConfig {
        changes_limit: felix_controlplane_service::config::DEFAULT_CHANGES_LIMIT,
        change_retention_max_rows: Some(1_000),
    }))
}

#[tokio::test]
async fn a_heartbeat_returns_the_lifecycle_and_the_expected_cadence() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;

    let response = app
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes/broker-a/heartbeat",
            serde_json::json!({ "incarnation": 0 }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);

    let body: serde_json::Value = read_json(response).await;
    assert_eq!(body["node_id"], "broker-a");
    assert_eq!(body["lifecycle"], "live");
    // The cadence comes from the control plane, so it is configured in one place.
    assert_eq!(
        body["heartbeat_interval_ms"],
        LIVENESS.heartbeat_interval_ms
    );
    assert_eq!(body["expiry_timeout_ms"], LIVENESS.expiry_timeout_ms);
}

/// The assignment feed's head comes back only when asked for: a broker
/// marked down asks, and serves again only on routes that reach it.
#[tokio::test]
async fn a_heartbeat_returns_the_assignment_feeds_head_when_asked() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    let token = fleet_token(&store).await;
    let head = store
        .shard_assignment_changes(0)
        .await
        .expect("feed")
        .next_seq;

    let beat = |body: serde_json::Value| {
        let (store, token) = (Arc::clone(&store), token.clone());
        async move {
            let response = app_with(store)
                .await
                .oneshot(authed(&token, "POST", "/v1/nodes/broker-a/heartbeat", body))
                .await
                .expect("request");
            assert_eq!(response.status(), StatusCode::OK);
            read_json(response).await
        }
    };
    let asked = beat(serde_json::json!({ "incarnation": 0, "want_assignment_seq": true })).await;
    assert_eq!(asked["assignment_seq"], head);
    let unasked = beat(serde_json::json!({ "incarnation": 0 })).await;
    assert!(unasked.get("assignment_seq").is_none());
}

/// The recorded time is the control plane's own. A broker that could supply it
/// could postpone its own expiry indefinitely.
#[tokio::test]
async fn a_heartbeat_records_the_control_planes_clock() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    let before = felix_controlplane_service::clock::now_millis();

    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;
    let response = app
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes/broker-a/heartbeat",
            serde_json::json!({ "incarnation": 0, "last_heartbeat_at_millis": 99_999_999_999_999u64 }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);

    let recorded = store
        .get_node("broker-a")
        .await
        .expect("get")
        .status
        .last_heartbeat_at_millis;
    assert!(
        recorded >= before && recorded < 99_999_999_999_999,
        "recorded {recorded} should be the server clock, not the caller's",
    );
}

#[tokio::test]
async fn a_heartbeat_for_an_unregistered_node_is_not_found() {
    let store = store();
    let token = fleet_token(&store).await;
    let app = app_with(store).await;
    let response = app
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes/absent/heartbeat",
            serde_json::json!({ "incarnation": 0 }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_heartbeat_for_a_superseded_incarnation_conflicts() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    store
        .register_node(node("broker-a"))
        .await
        .expect("restart");

    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;
    let response = app
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes/broker-a/heartbeat",
            serde_json::json!({ "incarnation": 0 }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

/// A broker that reads `down` here knows it was expired and must register again
/// rather than carry on as if it were still a cluster member.
#[tokio::test]
async fn an_expired_broker_is_told_it_is_down() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    store
        .set_node_lifecycle("broker-a", NodeLifecycle::Down)
        .await
        .expect("down");

    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;
    let response = app
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes/broker-a/heartbeat",
            serde_json::json!({ "incarnation": 0 }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);

    let body: serde_json::Value = read_json(response).await;
    assert_eq!(body["lifecycle"], "down");
}

/// Fleet features over the API: support alone enables nothing, an old
/// broker joins freely until an operator finalizes, finalizing is refused
/// while a serving broker lacks the feature, and after it registration and
/// heartbeats carry it and an old broker is refused.
#[tokio::test]
async fn a_fleet_feature_is_enabled_only_by_finalizing() {
    let store = store();
    let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let token = felix_controlplane_service::auth::felix_token::mint_token_for(
        &keys,
        "t1",
        "p:operator",
        vec![
            "node.manage:cluster:*".to_string(),
            "node.view:cluster:*".to_string(),
        ],
        Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token");
    let app = app_with(Arc::clone(&store)).await;
    let register = |id: &str, port: u16, features: serde_json::Value| {
        authed(
            &token,
            "POST",
            "/v1/nodes",
            serde_json::json!({
                "node_id": id,
                "advertise_addr": format!("10.0.0.4:{port}"),
                "region": "local",
                "features": features,
            }),
        )
    };

    let post = |path: &str| authed(&token, "POST", path, serde_json::json!({}));
    let get = |path: &str| {
        let mut get = authed(&token, "GET", path, serde_json::json!({}));
        *get.body_mut() = Body::empty();
        get
    };
    // An older broker sends no `features` at all.
    let old = || {
        authed(
            &token,
            "POST",
            "/v1/nodes",
            serde_json::json!({
                "node_id": "broker-old",
                "advertise_addr": "10.0.0.4:7003",
                "region": "local",
            }),
        )
    };

    for (id, port) in [("broker-a", 7001), ("broker-b", 7002)] {
        let response = app
            .clone()
            .oneshot(register(id, port, serde_json::json!(["x", "y"])))
            .await
            .expect("request");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            read_json(response).await["fleet_features"],
            serde_json::json!([]),
            "supported by every broker, and not enabled"
        );
    }
    let response = app.clone().oneshot(old()).await.expect("request");
    assert_eq!(response.status(), StatusCode::OK, "nothing is enabled yet");

    let response = app
        .clone()
        .oneshot(post("/v1/fleet/features/x/finalize?dry_run=true"))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    let preview = read_json(response).await;
    assert_eq!(preview["would_enable"], false);
    assert_eq!(preview["lacking"], serde_json::json!(["broker-old"]));
    let response = app
        .clone()
        .oneshot(post("/v1/fleet/features/x/finalize"))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::CONFLICT);

    store
        .set_node_lifecycle("broker-old", NodeLifecycle::Left)
        .await
        .expect("leave");
    let response = app
        .clone()
        .oneshot(post("/v1/fleet/features/x/finalize?dry_run=true"))
        .await
        .expect("request");
    let preview = read_json(response).await;
    assert_eq!(preview["would_enable"], true);
    assert_eq!(preview["enabled"], false, "a dry run enables nothing");
    let response = app
        .clone()
        .oneshot(post("/v1/fleet/features/x/finalize"))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(read_json(response).await["enabled"], true);

    let response = app
        .clone()
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes/broker-b/heartbeat",
            serde_json::json!({ "incarnation": 0 }),
        ))
        .await
        .expect("request");
    assert_eq!(
        read_json(response).await["fleet_features"],
        serde_json::json!(["x"])
    );

    let response = app.clone().oneshot(old()).await.expect("request");
    assert_eq!(response.status(), StatusCode::CONFLICT);

    let response = app
        .oneshot(get("/v1/fleet/features"))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    let body = read_json(response).await;
    assert_eq!(body["supported"], serde_json::json!(["x", "y"]));
    assert_eq!(body["enabled"], serde_json::json!(["x"]));
    assert_eq!(body["serving_nodes"], 2);
}

/// `majority_ack` and `lease_free_reads` are refused before
/// `generation_start`: brokers use them only alongside it, while placement
/// would act on them as soon as they were enabled.
#[tokio::test]
async fn follower_features_are_finalized_after_generation_start() {
    let store = store();
    // Registered before, so not a new cluster, which would finalize all three.
    store
        .register_node(node("broker-a"))
        .await
        .expect("old run");
    let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let token = felix_controlplane_service::auth::felix_token::mint_token_for(
        &keys,
        "t1",
        "p:operator",
        vec!["node.manage:cluster:*".to_string()],
        Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token");
    let app = app_with(Arc::clone(&store)).await;
    let response = app
        .clone()
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes",
            serde_json::json!({
                "node_id": "broker-a",
                "advertise_addr": "10.0.0.4:7001",
                "region": "local",
                "features": ["generation_start", "majority_ack", "lease_free_reads"],
            }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    let finalize = |feature: &str, dry_run: bool| {
        let query = if dry_run { "?dry_run=true" } else { "" };
        authed(
            &token,
            "POST",
            &format!("/v1/fleet/features/{feature}/finalize{query}"),
            serde_json::json!({}),
        )
    };

    let response = app
        .clone()
        .oneshot(finalize("lease_free_reads", true))
        .await
        .expect("request");
    let preview = read_json(response).await;
    assert_eq!(preview["would_enable"], false);
    assert_eq!(
        preview["requires"],
        serde_json::json!(["generation_start", "majority_ack"])
    );
    for feature in ["majority_ack", "lease_free_reads"] {
        let response = app
            .clone()
            .oneshot(finalize(feature, false))
            .await
            .expect("request");
        assert_eq!(response.status(), StatusCode::CONFLICT, "{feature}");
    }
    assert!(
        store
            .enabled_fleet_features()
            .await
            .expect("enabled")
            .is_empty()
    );

    for feature in ["generation_start", "majority_ack", "lease_free_reads"] {
        let response = app
            .clone()
            .oneshot(finalize(feature, false))
            .await
            .expect("request");
        assert_eq!(response.status(), StatusCode::OK, "{feature}");
    }
}

/// The election features are refused over the API while a serving broker does
/// not offer `ELECTION`, and `replica_election` is refused before
/// `joint_fence`. `joint_fence` also waits for brokers that name start holders
/// and keep a wiped copy from voting.
#[tokio::test]
async fn election_features_are_refused_with_their_reason() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("old run");
    let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let token = felix_controlplane_service::auth::felix_token::mint_token_for(
        &keys,
        "t1",
        "p:operator",
        vec!["node.manage:cluster:*".to_string()],
        Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token");
    let app = app_with(Arc::clone(&store)).await;
    let register = |features: &[&str]| {
        authed(
            &token,
            "POST",
            "/v1/nodes",
            serde_json::json!({
                "node_id": "broker-a",
                "advertise_addr": "10.0.0.4:7001",
                "region": "local",
                "features": features,
            }),
        )
    };
    let finalize = |feature: &str, dry_run: bool| {
        let query = if dry_run { "?dry_run=true" } else { "" };
        authed(
            &token,
            "POST",
            &format!("/v1/fleet/features/{feature}/finalize{query}"),
            serde_json::json!({}),
        )
    };
    let refused = |reason: &'static str, feature: &'static str| {
        let app = app.clone();
        let request = finalize(feature, false);
        async move {
            let response = app.oneshot(request).await.expect("request");
            assert_eq!(response.status(), StatusCode::CONFLICT, "{feature}");
            let body = read_json(response).await.to_string();
            assert!(body.contains(reason), "{feature}: {body}");
        }
    };
    let all = [
        "generation_start",
        "majority_ack",
        "lease_free_reads",
        "stream_incarnations",
        "cache_incarnations",
        "joint_fence",
        "replica_election",
    ];

    // Reports the features but not ELECTION.
    let response = app.clone().oneshot(register(&all)).await.expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    // A new stream opens under joint_fence only with an incarnation (#1862).
    let response = app
        .clone()
        .oneshot(finalize("generation_start", false))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    refused("stream_incarnations, cache_incarnations", "joint_fence").await;
    for feature in &all[1..5] {
        let response = app
            .clone()
            .oneshot(finalize(feature, false))
            .await
            .expect("request");
        assert_eq!(response.status(), StatusCode::OK, "{feature}");
    }
    refused("ELECTION", "joint_fence").await;
    let response = app
        .clone()
        .oneshot(finalize("joint_fence", true))
        .await
        .expect("request");
    assert_eq!(read_json(response).await["would_enable"], false);
    refused("finalize joint_fence first", "replica_election").await;

    // Offering ELECTION is not enough: joint_fence also waits for brokers
    // that name start holders and keep a wiped copy from voting, and
    // replica_election waits behind it.
    let mut offered = all.to_vec();
    offered.push("peer_election");
    let response = app
        .clone()
        .oneshot(register(&offered))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    refused("hold a generation's start record", "joint_fence").await;
    offered.push("start_holders");
    let response = app
        .clone()
        .oneshot(register(&offered))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    refused("let a wiped copy vote", "joint_fence").await;
    let response = app
        .clone()
        .oneshot(finalize("joint_fence", true))
        .await
        .expect("request");
    assert_eq!(read_json(response).await["would_enable"], false);
    refused("finalize joint_fence first", "replica_election").await;
    assert!(
        !store
            .enabled_fleet_features()
            .await
            .expect("enabled")
            .contains("joint_fence")
    );

    offered.push("non_voting");
    let response = app
        .clone()
        .oneshot(register(&offered))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    let response = app
        .clone()
        .oneshot(finalize("joint_fence", false))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        store
            .enabled_fleet_features()
            .await
            .expect("enabled")
            .contains("joint_fence")
    );
    // This control plane keeps pending sets and adopts elected leaders, so
    // replica_election follows joint_fence.
    let response = app
        .clone()
        .oneshot(finalize("replica_election", false))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        store
            .enabled_fleet_features()
            .await
            .expect("enabled")
            .contains("replica_election")
    );
}

/// A storage identity is 32 lowercase hex digits. Anything else is refused
/// with 400 rather than stored, since placement compares identities as
/// strings and a second spelling of one would read as a wiped disk. A good
/// one is kept, and a registration without one clears it.
#[tokio::test]
async fn a_malformed_storage_id_is_a_bad_request() {
    let store = store();
    let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let token = felix_controlplane_service::auth::felix_token::mint_token_for(
        &keys,
        "t1",
        "p:operator",
        vec!["node.manage:cluster:*".to_string()],
        Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token");
    let app = app_with(Arc::clone(&store)).await;
    let register = |storage_id: Option<&str>| {
        let mut body = serde_json::json!({
            "node_id": "broker-a",
            "advertise_addr": "10.0.0.4:7001",
            "region": "local",
        });
        if let Some(id) = storage_id {
            body["storage_id"] = serde_json::json!(id);
        }
        authed(&token, "POST", "/v1/nodes", body)
    };

    for bad in [
        "0123456789ABCDEF0123456789ABCDEF",
        "0123456789abcdef",
        "0123456789abcdef0123456789abcdeg",
        "",
    ] {
        let response = app
            .clone()
            .oneshot(register(Some(bad)))
            .await
            .expect("request");
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{bad:?}");
    }
    assert!(store.get_node("broker-a").await.is_err(), "nothing stored");

    let good = "0123456789abcdef0123456789abcdef";
    let response = app
        .clone()
        .oneshot(register(Some(good)))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        read_json(response).await["node"]["status"]["storage_id"],
        good
    );

    let response = app.clone().oneshot(register(None)).await.expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        read_json(response).await["node"]["status"]
            .get("storage_id")
            .is_none()
    );
    assert_eq!(
        store
            .get_node("broker-a")
            .await
            .expect("node")
            .status
            .storage_id,
        None
    );
}

/// What a new cluster finalizes, in the order the enabled set answers it.
const NEW_CLUSTER: [&str; 23] = [
    "atomic_commit",
    "cache_incarnations",
    "fenced_caches",
    "generation_start",
    "group_cursor_dependencies",
    "head_trim",
    "jump_hash_routing",
    "lease_free_reads",
    "majority_ack",
    "raft_abandon",
    "raft_alone_reform",
    "raft_atomic_commit",
    "raft_conditional_batches",
    "raft_consumer_groups",
    "raft_follower_read",
    "raft_head_trim",
    "raft_memory_shards",
    "raft_record_headers",
    "raft_snapshot_offsets",
    "raft_stream_purge",
    "raft_written_commit",
    "record_headers",
    "stream_incarnations",
];

fn orders() -> felix_controlplane_service::model::Stream {
    use felix_controlplane_service::model::{
        ConsistencyLevel, DeliveryGuarantee, RetentionPolicy, Stream, StreamKind,
    };
    Stream {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
        kind: StreamKind::Stream,
        shards: 1,
        replication_factor: 1,
        retention: RetentionPolicy {
            max_age_seconds: None,
            max_size_bytes: None,
        },
        consistency: ConsistencyLevel::Leader,
        delivery: DeliveryGuarantee::AtMostOnce,
        durable: true,
        region: None,
        routing: Default::default(),
        incarnation: 0,
        mount: None,
    }
}

async fn scope(store: &InMemoryStore) {
    use felix_controlplane_service::model::{Namespace, Tenant};
    store
        .create_tenant(Tenant {
            tenant_id: "t1".to_string(),
            display_name: "T1".to_string(),
        })
        .await
        .expect("tenant");
    store
        .create_namespace(Namespace {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            display_name: "NS".to_string(),
        })
        .await
        .expect("namespace");
}

/// Registers `id` reporting what a current broker reports, and answers with
/// the enabled set the registration returned.
async fn register_current(
    app: &axum::routing::RouterIntoService<Body, ()>,
    token: &str,
    id: &str,
    port: u16,
) -> serde_json::Value {
    register_without(app, token, id, port, &[]).await
}

/// [`register_current`] for a broker that does not report `without`, as one
/// configured out of a feature does.
async fn register_without(
    app: &axum::routing::RouterIntoService<Body, ()>,
    token: &str,
    id: &str,
    port: u16,
    without: &[&str],
) -> serde_json::Value {
    let features: Vec<&str> = felix_common::fleet::IMPLEMENTED
        .iter()
        .map(|feature| feature.name())
        .filter(|name| !without.contains(name))
        .collect();
    let response = app
        .clone()
        .oneshot(authed(
            token,
            "POST",
            "/v1/nodes",
            serde_json::json!({
                "node_id": id,
                "advertise_addr": format!("10.0.0.4:{port}"),
                "region": "local",
                "features": features,
            }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    read_json(response).await["fleet_features"].clone()
}

/// **A new cluster starts with every feature its brokers support**, except
/// `publisher_principal`, which stays an opt-in. Its first broker's
/// registration finalizes them and answers with them, so a stream deleted
/// and created again gets a new incarnation, and directories of its own.
#[tokio::test]
async fn a_new_cluster_finalizes_every_feature_at_its_first_registration() {
    let store = store();
    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;

    let enabled = register_current(&app, &token, "broker-a", 7001).await;
    assert_eq!(enabled, serde_json::json!(NEW_CLUSTER));
    let enabled = store.enabled_fleet_features().await.expect("enabled");
    assert!(NEW_CLUSTER.iter().all(|feature| enabled.contains(*feature)));
    assert!(!enabled.contains("publisher_principal"), "{enabled:?}");
    let enabled = register_current(&app, &token, "broker-b", 7002).await;
    assert_eq!(enabled, serde_json::json!(NEW_CLUSTER));

    scope(&store).await;
    let first = store.create_stream(orders()).await.expect("create");
    assert_ne!(first.incarnation, 0);
    store
        .delete_stream(&felix_controlplane_service::model::StreamKey {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            stream: "orders".to_string(),
        })
        .await
        .expect("delete");
    let again = store.create_stream(orders()).await.expect("create again");
    assert!(
        again.incarnation > first.incarnation,
        "{} after {}",
        again.incarnation,
        first.incarnation
    );
}

/// A new cluster whose brokers report the election features
/// (`FELIX_INTERNAL_ELECTION=true`) still leaves `joint_fence` and
/// `replica_election` off: elections are opt-in, so only an operator's
/// finalize turns them on.
#[tokio::test]
async fn a_new_cluster_does_not_finalize_the_election_features_before_they_are_ready() {
    let store = store();
    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;

    let mut features: Vec<&str> = felix_common::fleet::IMPLEMENTED
        .iter()
        .map(|feature| feature.name())
        .collect();
    features.extend([
        "peer_election",
        "start_holders",
        "joint_fence",
        "replica_election",
    ]);
    let response = app
        .clone()
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes",
            serde_json::json!({
                "node_id": "broker-a",
                "advertise_addr": "10.0.0.4:7001",
                "region": "local",
                "features": features,
            }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);
    let enabled = read_json(response).await["fleet_features"].clone();
    assert_eq!(enabled, serde_json::json!(NEW_CLUSTER));
}

/// A broker configured out of a feature keeps it, and the features that
/// need it, off on a new cluster; the rest are still finalized.
#[tokio::test]
async fn a_new_cluster_finalizes_only_what_its_brokers_report() {
    let store = store();
    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;

    // `FELIX_QUORUM_READS=lease` drops `lease_free_reads` alone.
    let enabled = register_without(&app, &token, "broker-a", 7001, &["lease_free_reads"]).await;
    let expected: Vec<&str> = NEW_CLUSTER
        .into_iter()
        .filter(|name| *name != "lease_free_reads")
        .collect();
    assert_eq!(enabled, serde_json::json!(expected));

    // `FELIX_INTERNAL_FENCE=false` drops the follower features, and
    // `generation_start` goes on without them.
    let store = self::store();
    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;
    let fenceless = ["majority_ack", "lease_free_reads", "fenced_caches"];
    let enabled = register_without(&app, &token, "broker-a", 7001, &fenceless).await;
    let expected: Vec<&str> = NEW_CLUSTER
        .into_iter()
        .filter(|name| !fenceless.contains(name))
        .collect();
    assert_eq!(enabled, serde_json::json!(expected));
}

/// A broker that predates incarnations registering first keeps them off,
/// and a later current broker does not turn them on over it.
#[tokio::test]
async fn a_new_cluster_with_an_older_broker_stays_unfinalized() {
    let store = store();
    let token = fleet_token(&store).await;
    let app = app_with(Arc::clone(&store)).await;
    let response = app
        .clone()
        .oneshot(authed(
            &token,
            "POST",
            "/v1/nodes",
            serde_json::json!({
                "node_id": "broker-old",
                "advertise_addr": "10.0.0.4:7000",
                "region": "local",
            }),
        ))
        .await
        .expect("request");
    assert_eq!(response.status(), StatusCode::OK);

    let enabled = register_current(&app, &token, "broker-a", 7001).await;
    assert_eq!(enabled, serde_json::json!([]));
}

/// **Streams created before the first broker do not make a cluster old**,
/// as a seed job that runs before the brokers come up does. The first
/// registration answers with the new-cluster set (#1774).
#[tokio::test]
async fn a_store_seeded_before_its_first_broker_is_finalized_on_registration() {
    let store = store();
    let token = fleet_token(&store).await;
    scope(&store).await;
    store.create_stream(orders()).await.expect("create");
    let app = app_with(Arc::clone(&store)).await;

    let enabled = register_current(&app, &token, "broker-a", 7001).await;
    assert_eq!(enabled, serde_json::json!(NEW_CLUSTER));
}

/// **A cluster that placed a shard is not new**: a broker may hold its data,
/// so finalizing stays the operator's.
#[tokio::test]
async fn a_store_that_placed_a_shard_is_not_finalized_on_registration() {
    let store = store();
    let token = fleet_token(&store).await;
    scope(&store).await;
    store.create_stream(orders()).await.expect("create");
    store
        .register_node(node("broker-a"))
        .await
        .expect("earlier broker");
    let assignment = serde_json::from_value(serde_json::json!({
        "tenant_id": "t1",
        "namespace": "ns",
        "stream": "orders",
        "shard": 0,
        "leader": "broker-a",
        "generation": 0,
        "state": "assigning",
    }))
    .expect("assignment");
    store
        .put_shard_assignment(assignment)
        .await
        .expect("placed");
    let app = app_with(Arc::clone(&store)).await;

    let enabled = register_current(&app, &token, "broker-b", 7002).await;
    assert_eq!(enabled, serde_json::json!([]));
}

/// Nor is one whose brokers registered before: an upgrade restarts them, and
/// each takes the next node incarnation.
#[tokio::test]
async fn a_store_whose_brokers_registered_before_is_not_finalized() {
    let store = store();
    let token = fleet_token(&store).await;
    store
        .register_node(node("broker-a"))
        .await
        .expect("old run");
    let app = app_with(Arc::clone(&store)).await;

    let enabled = register_current(&app, &token, "broker-a", 7000).await;
    assert_eq!(enabled, serde_json::json!([]));
}

/// A heartbeat's root sequence is kept per node at its highest, and the
/// node's detail serves it back: what a broker's per-shard Raft gate compares
/// its data root against at start. A late beat carrying a lower sequence
/// does not lower it.
#[tokio::test]
async fn a_heartbeat_keeps_the_highest_root_sequence_and_the_detail_serves_it() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let token = felix_controlplane_service::auth::felix_token::mint_token_for(
        &keys,
        "t1",
        "p:operator",
        vec![
            "node.manage:cluster:*".to_string(),
            "node.view:cluster:*".to_string(),
        ],
        Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token");
    let id = "ab".repeat(16);
    let send = |method: &'static str, uri: &'static str, body: serde_json::Value| {
        let (store, token) = (Arc::clone(&store), token.clone());
        async move {
            let response = app_with(store)
                .await
                .oneshot(authed(&token, method, uri, body))
                .await
                .expect("request");
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value = read_json(response).await;
            body
        }
    };
    let detail = send("GET", "/v1/nodes/broker-a", serde_json::Value::Null).await;
    assert!(detail.get("root_sequence").is_none(), "{detail}");

    for sequence in [7, 4] {
        send(
            "POST",
            "/v1/nodes/broker-a/heartbeat",
            serde_json::json!({
                "incarnation": 0,
                "root": { "storage_id": id, "sequence": sequence },
            }),
        )
        .await;
    }
    let detail = send("GET", "/v1/nodes/broker-a", serde_json::Value::Null).await;
    assert_eq!(
        detail["root_sequence"],
        serde_json::json!({ "storage_id": id, "sequence": 7, "incarnation": 0 })
    );
}

/// A heartbeat's placement acknowledgement is kept per node, and the answer
/// tells the broker the incarnation to acknowledge, left out while it is 0
/// so a group that never restored answers as before.
#[tokio::test]
async fn a_heartbeat_reports_the_placement_acknowledgement_and_hears_the_incarnation() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    let keys = felix_controlplane_service::auth::keys::generate_signing_keys().expect("keys");
    store
        .set_tenant_signing_keys("t1", keys.clone())
        .await
        .expect("keys");
    let token = felix_controlplane_service::auth::felix_token::mint_token_for(
        &keys,
        "t1",
        "p:operator",
        vec!["node.manage:cluster:*".to_string()],
        Duration::from_secs(900),
        felix_controlplane_service::auth::felix_token::CONTROLPLANE_AUDIENCE,
    )
    .expect("token");
    let beat = |body: serde_json::Value| {
        let (store, token) = (Arc::clone(&store), token.clone());
        async move {
            let response = app_with(store)
                .await
                .oneshot(authed(&token, "POST", "/v1/nodes/broker-a/heartbeat", body))
                .await
                .expect("request");
            assert_eq!(response.status(), StatusCode::OK);
            let body: serde_json::Value = read_json(response).await;
            body
        }
    };
    let answer = beat(serde_json::json!({ "incarnation": 0 })).await;
    assert!(answer.get("placement_incarnation").is_none(), "{answer}");
    assert!(store.placement_acks().await.expect("acks").is_empty());

    // A restore raised it to 2.
    let mut state =
        serde_json::to_value(store.export_state().await).expect("exported state serializes");
    state["placement_incarnation"] = 2.into();
    store
        .import_state(serde_json::from_value(state).expect("state"))
        .await
        .expect("import");
    let answer = beat(serde_json::json!({ "incarnation": 0, "placement_incarnation": 2 })).await;
    assert_eq!(answer["placement_incarnation"], 2, "{answer}");
    let acks = store.placement_acks().await.expect("acks");
    assert_eq!(acks.len(), 1);
    assert_eq!(acks[0].0, "broker-a");
    assert_eq!(acks[0].1.incarnation, 2);
    assert!(
        store
            .placement_acked_by(&["broker-a".to_string()])
            .await
            .expect("gate")
    );

    // A beat from above the recorded incarnation, as one is after a restore
    // rewound the node, is accepted but its acknowledgement is not kept: the
    // next registration starts a process under a lower incarnation.
    beat(serde_json::json!({ "incarnation": 3, "placement_incarnation": 7 })).await;
    let acks = store.placement_acks().await.expect("acks");
    assert_eq!(acks[0].1.incarnation, 2, "{acks:?}");
}

/// After a restore of a backup taken before the broker last registered, the
/// record is below the running process. Only that process, sending the
/// record's registration time, is told to register again, and its placement
/// acknowledgements count once it has. A process below the record is
/// refused and gains nothing, and a broker that sends no registration time
/// gets the answer it always did.
#[tokio::test]
async fn a_broker_ahead_of_a_restored_record_is_told_to_register_again() {
    let store = store();
    store
        .register_node(node("broker-a"))
        .await
        .expect("register");
    let token = fleet_token(&store).await;
    let send = |method: &'static str, uri: &'static str, body: serde_json::Value| {
        let (store, token) = (Arc::clone(&store), token.clone());
        async move {
            let response = app_with(store)
                .await
                .oneshot(authed(&token, method, uri, body))
                .await
                .expect("request");
            let status = response.status();
            let body: serde_json::Value = read_json(response).await;
            (status, body)
        }
    };
    let beat = |body: serde_json::Value| send("POST", "/v1/nodes/broker-a/heartbeat", body);
    let gate = || {
        let store = Arc::clone(&store);
        async move {
            store
                .placement_acked_by(&["broker-a".to_string()])
                .await
                .expect("gate")
        }
    };

    // The backup holds the node at incarnation 0; the broker registers twice
    // more before the restore, and runs as incarnation 2.
    let mut backup =
        serde_json::to_value(store.export_state().await).expect("exported state serializes");
    for _ in 0..2 {
        store
            .register_node(node("broker-a"))
            .await
            .expect("register");
    }
    backup["placement_incarnation"] = 1.into();
    store
        .import_state(serde_json::from_value(backup).expect("state"))
        .await
        .expect("import");
    assert_eq!(
        store
            .get_node("broker-a")
            .await
            .expect("node")
            .status
            .incarnation,
        0
    );

    // Ahead, with the record's registration time: told, and its
    // acknowledgement does not count yet.
    let (status, answer) = beat(serde_json::json!({
        "incarnation": 2,
        "registered_at_millis": 1,
        "placement_incarnation": 1,
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer["register_again"], true, "{answer}");
    assert!(!gate().await);

    // A broker that predates the field gets today's answer.
    let (_, answer) =
        beat(serde_json::json!({ "incarnation": 2, "placement_incarnation": 1 })).await;
    let mut keys: Vec<&str> = answer
        .as_object()
        .expect("object")
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "expiry_timeout_ms",
            "fleet_features",
            "heartbeat_interval_ms",
            "lifecycle",
            "node_id",
            "placement_incarnation",
        ],
        "{answer}"
    );

    // Another registration time is another record's process: not told.
    let (_, answer) =
        beat(serde_json::json!({ "incarnation": 2, "registered_at_millis": 9 })).await;
    assert!(answer.get("register_again").is_none(), "{answer}");

    // The broker registers again, as incarnation 1. A late beat of the
    // process before it is now below the record: refused, and it changes
    // nothing.
    store
        .register_node(node("broker-a"))
        .await
        .expect("register again");
    let (status, answer) = beat(serde_json::json!({
        "incarnation": 0,
        "registered_at_millis": 1,
        "placement_incarnation": 1,
    }))
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{answer}");
    assert!(answer.get("register_again").is_none(), "{answer}");
    assert!(!gate().await);

    // The re-registered process is not told, and its acknowledgement
    // opens the gate.
    let (status, answer) = beat(serde_json::json!({
        "incarnation": 1,
        "registered_at_millis": 1,
        "placement_incarnation": 1,
    }))
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(answer.get("register_again").is_none(), "{answer}");
    assert!(gate().await);

    // A draining node is not told: registering would set it live.
    let (status, _) = send("POST", "/v1/nodes/broker-a/drain", serde_json::Value::Null).await;
    assert_eq!(status, StatusCode::OK);
    let (_, answer) =
        beat(serde_json::json!({ "incarnation": 5, "registered_at_millis": 1 })).await;
    assert!(answer.get("register_again").is_none(), "{answer}");
}
