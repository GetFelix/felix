//! The changes feed's long-poll.
use crate::store::MetadataStore;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use super::MAX_CHANGES_WAIT_MS;
use crate::api::build_router;
use crate::api::types::RoutedShardAssignment;
use crate::model::{ShardAssignment, ShardState};

use crate::test_support::{app_state_ready, one_shard_cluster, shard_zero, token};

struct Fixture {
    app: axum::Router,
    store: Arc<MetadataStore>,
    state: crate::api::AppState,
    bearer: String,
}

async fn fixture() -> Fixture {
    let (store, keys) = one_shard_cluster().await;
    let state = app_state_ready(Arc::clone(&store) as _);
    Fixture {
        app: build_router(state.clone()),
        store,
        state,
        bearer: token(&keys, &["node.view:cluster:*"]),
    }
}

impl Fixture {
    async fn changes(&self, query: String) -> serde_json::Value {
        let request = Request::builder()
            .uri(format!("/v1/shard-assignments/changes?{query}"))
            .header("authorization", format!("Bearer {}", self.bearer))
            .body(Body::empty())
            .expect("request");
        let response = self.app.clone().oneshot(request).await.expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json")
    }

    async fn next_seq(&self) -> u64 {
        self.store
            .shard_assignment_snapshot()
            .await
            .expect("snapshot")
            .next_seq
    }

    async fn assign(&self, leader: &str) {
        self.store
            .put_shard_assignment(assignment(leader))
            .await
            .expect("assign");
    }
}

fn assignment(leader: &str) -> ShardAssignment {
    ShardAssignment {
        key: shard_zero(),
        leader: leader.to_string(),
        replicas: vec![],
        generation: 0,
        state: ShardState::Assigning,
        successor: None,
        joining: None,
        move_started_at_millis: None,
        move_reason: None,
        incarnation: 0,
        fence_storage_ids: Default::default(),
        member_storage_ids: Default::default(),
        learners: Default::default(),
        pending_set: None,
        previous_generation: None,
        readmitted: Default::default(),
        placed: None,
        switch: None,
        raft: Default::default(),
    }
}

/// A caught-up caller with nothing new waits out `wait_ms` and gets the same
/// empty page it would have got at once.
#[tokio::test(start_paused = true)]
async fn waits_then_answers_empty_on_timeout() {
    let fx = fixture().await;
    let since = fx.next_seq().await;

    let started = tokio::time::Instant::now();
    let body = fx.changes(format!("since={since}&wait_ms=3000")).await;
    let waited = started.elapsed();

    assert!(waited >= Duration::from_millis(3000), "waited {waited:?}");
    assert!(waited < Duration::from_millis(3100), "waited {waited:?}");
    assert_eq!(body["items"], serde_json::json!([]));
    assert_eq!(body["next_seq"], since);
}

/// An absurd `wait_ms` is capped rather than holding a connection open for
/// as long as the caller asked.
#[tokio::test(start_paused = true)]
async fn a_long_wait_is_capped() {
    let fx = fixture().await;
    let since = fx.next_seq().await;

    let started = tokio::time::Instant::now();
    fx.changes(format!("since={since}&wait_ms={}", u64::MAX))
        .await;
    let waited = started.elapsed();

    assert!(waited >= Duration::from_millis(MAX_CHANGES_WAIT_MS));
    assert!(waited < Duration::from_millis(MAX_CHANGES_WAIT_MS + 100));
}

/// Without `wait_ms` nothing waits: an empty page comes straight back.
#[tokio::test(start_paused = true)]
async fn without_wait_ms_it_answers_at_once() {
    let fx = fixture().await;
    let since = fx.next_seq().await;

    let started = tokio::time::Instant::now();
    let body = fx.changes(format!("since={since}")).await;
    assert_eq!(started.elapsed(), Duration::ZERO);
    assert_eq!(body["items"], serde_json::json!([]));
}

/// Anything other than "nothing new" answers at once, even with `wait_ms`:
/// a change to apply, or a sign the caller has to re-snapshot.
#[tokio::test(start_paused = true)]
async fn a_page_with_news_is_not_held() {
    let fx = fixture().await;
    fx.assign("broker-x").await;
    let head = fx.next_seq().await;

    for (since, why) in [
        (0, "a change at or after since"),
        (head + 5, "a reset sequence"),
    ] {
        let started = tokio::time::Instant::now();
        fx.changes(format!("since={since}&wait_ms=10000")).await;
        assert_eq!(started.elapsed(), Duration::ZERO, "{why}");
    }
}

/// A write to the store wakes the wait at once, whoever made it: a Raft
/// member applies another member's write the same way. Paused time makes
/// that exact, since nothing advances the clock while the request has work.
#[tokio::test(start_paused = true)]
async fn a_store_write_wakes_the_wait_at_once() {
    let fx = fixture().await;
    let since = fx.next_seq().await;

    let started = tokio::time::Instant::now();
    let (body, ()) = tokio::join!(fx.changes(format!("since={since}&wait_ms=20000")), async {
        // The request has read the store and is waiting.
        tokio::time::sleep(Duration::from_millis(10)).await;
        fx.assign("broker-x").await;
    });

    assert_eq!(body["items"][0]["seq"], since);
    assert_eq!(body["items"][0]["assignment"]["leader"], "broker-x");
    assert_eq!(started.elapsed(), Duration::from_millis(10));
}

/// Installing a snapshot replaces the change log, and wakes the wait too.
#[tokio::test(start_paused = true)]
async fn an_import_wakes_the_wait() {
    let fx = fixture().await;
    let since = fx.next_seq().await;
    let (other, _keys) = one_shard_cluster().await;
    other
        .put_shard_assignment(assignment("broker-x"))
        .await
        .expect("assign");
    let exported = other.applied_state().export_state().await;

    let started = tokio::time::Instant::now();
    let (body, ()) = tokio::join!(fx.changes(format!("since={since}&wait_ms=20000")), async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        fx.store
            .applied_state()
            .import_state(exported)
            .await
            .expect("import");
    });

    assert_eq!(
        body["items"][0]["assignment"]["leader"], "broker-x",
        "{body}"
    );
    assert_eq!(started.elapsed(), Duration::from_millis(10));
}

/// A waiting request answers when the instance starts to drain, so it does
/// not hold the drain open.
#[tokio::test(start_paused = true)]
async fn a_drain_ends_the_wait() {
    let (store, keys) = one_shard_cluster().await;
    let closing = tokio_util::sync::CancellationToken::new();
    let mut state = app_state_ready(Arc::clone(&store) as _);
    state.placement_wakes = Arc::new(crate::cluster::placement::PlacementWakes::new(
        closing.clone(),
    ));
    let fx = Fixture {
        app: build_router(state.clone()),
        store,
        state,
        bearer: token(&keys, &["node.view:cluster:*"]),
    };
    let since = fx.next_seq().await;

    let started = tokio::time::Instant::now();
    let (body, ()) = tokio::join!(fx.changes(format!("since={since}&wait_ms=20000")), async {
        tokio::time::sleep(Duration::from_millis(10)).await;
        closing.cancel();
    });

    assert_eq!(body["items"], serde_json::json!([]));
    assert_eq!(started.elapsed(), Duration::from_millis(10));
}

/// **The snapshot marks a shard's first assignment, and only that one**
/// (#1872). A broker that learns the shard from the snapshot records nothing
/// before it, as the `assigned` change tells a watching broker. A later
/// write is not first, so its item carries no mark.
#[tokio::test]
async fn the_snapshot_marks_only_a_first_assignment() {
    let fixture = fixture().await;
    let snapshot = || async {
        let request = Request::builder()
            .uri("/v1/shard-assignments/snapshot")
            .header("authorization", format!("Bearer {}", fixture.bearer))
            .body(Body::empty())
            .expect("request");
        let response = fixture
            .app
            .clone()
            .oneshot(request)
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        let body: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        body["items"][0].clone()
    };

    // Only a shard with an incarnation is marked: recreate the stream once
    // the fleet finalized incarnations.
    let feature = felix_common::fleet::STREAM_INCARNATIONS.name();
    for (i, id) in ["broker-x", "broker-y"].iter().enumerate() {
        fixture
            .store
            .register_node(crate::store::contract::nodes::with_features(
                crate::store::contract::nodes::node(id, 7100 + i as u16),
                &[feature],
            ))
            .await
            .expect("report the feature");
    }
    fixture
        .store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");
    let key = crate::model::StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
    };
    let mut orders = fixture.store.get_stream(&key).await.expect("stream");
    fixture.store.delete_stream(&key).await.expect("delete");
    orders.incarnation = 0;
    fixture.store.create_stream(orders).await.expect("recreate");

    fixture.assign("broker-x").await;
    let first = snapshot().await;
    assert_eq!(first["leader"], "broker-x");
    assert_eq!(first["first_assignment"], true, "{first}");

    fixture.assign("broker-y").await;
    let later = snapshot().await;
    assert_eq!(later["leader"], "broker-y");
    assert_eq!(later.get("first_assignment"), None, "{later}");
}

/// The feed carries a Raft target with its version only while every
/// registered broker has acknowledged the placement incarnation, and never
/// the record's own field. The formed mark goes out as recorded.
#[tokio::test]
async fn the_feed_leaves_a_target_out_until_every_broker_acknowledged() {
    let fixture = fixture().await;
    fixture.assign("broker-x").await;
    let state = crate::store::export::export_state_from(fixture.store.as_ref() as &MetadataStore)
        .await
        .expect("export");
    // Written into the record directly: the store writes one only on a
    // switched shard, and the feed is what is under test.
    let mut state = serde_json::to_value(state).expect("json");
    for entry in state["shards"].as_array_mut().expect("shards") {
        entry[1]["raft_target"] = serde_json::json!({"counter": 3, "members": {"broker-x": 7}});
        entry[1]["raft_copy_ids"] = serde_json::json!({"broker-x": 7});
        entry[1]["raft_formed"] = serde_json::json!({"incarnation": 0, "epoch": 0});
    }
    let state = serde_json::from_value(state).expect("state");
    fixture
        .store
        .applied_state()
        .import_state(state)
        .await
        .expect("import");

    let snapshot = || async {
        let request = Request::builder()
            .uri("/v1/shard-assignments/snapshot")
            .header("authorization", format!("Bearer {}", fixture.bearer))
            .body(Body::empty())
            .expect("request");
        let response = fixture
            .app
            .clone()
            .oneshot(request)
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        serde_json::from_slice::<serde_json::Value>(&bytes).expect("json")
    };
    let item = snapshot().await["items"][0].clone();
    assert_eq!(
        item["target"],
        serde_json::json!({"version": {"incarnation": 0, "counter": 3}, "members": {"broker-x": 7}})
    );
    assert!(item.get("raft_target").is_none(), "{item}");
    assert!(item.get("raft_copy_ids").is_none(), "{item}");
    assert!(item.get("targets_withheld").is_none(), "{item}");
    // The formed mark goes out as recorded: a broker stops re-sending a
    // marked group's floor.
    assert_eq!(
        item["raft_formed"],
        serde_json::json!({"incarnation": 0, "epoch": 0})
    );

    // A broker holds an incarnation this store never issued: the store
    // moves past it, and nobody has acknowledged the new one.
    let nodes = fixture.store.list_nodes().await.expect("nodes");
    let ack = |node: &crate::model::Node, incarnation| crate::model::PlacementAck {
        incarnation,
        node_incarnation: node.status.incarnation,
    };
    assert!(
        fixture
            .store
            .record_placement_ack(&nodes[0].node_id, ack(&nodes[0], 1))
            .await
            .expect("ack")
    );
    let current = fixture.store.placement_incarnation().await.expect("read");
    assert_eq!(
        snapshot().await["items"][0]["target"],
        serde_json::Value::Null
    );
    assert_eq!(
        snapshot().await["items"][0]["targets_withheld"],
        serde_json::json!(true)
    );
    let changes = fixture.changes("since=0".to_string()).await;
    for change in changes["items"].as_array().expect("items") {
        assert_eq!(change["assignment"]["target"], serde_json::Value::Null);
        assert_eq!(change["assignment"]["targets_withheld"], true);
    }

    for node in &nodes {
        fixture
            .store
            .record_placement_ack(&node.node_id, ack(node, current))
            .await
            .expect("ack");
    }
    assert_eq!(
        snapshot().await["items"][0]["target"]["version"],
        serde_json::json!({"incarnation": current, "counter": 3})
    );
    assert!(
        snapshot().await["items"][0]
            .get("targets_withheld")
            .is_none()
    );
    // Records read before a restore that landed during the read go out
    // without their target, even once everyone has acknowledged.
    assert_eq!(
        super::target_incarnation(&fixture.state, current)
            .await
            .expect("gate"),
        Some(current)
    );
    assert_eq!(
        super::target_incarnation(&fixture.state, current - 1)
            .await
            .expect("gate"),
        None
    );
}

/// A restore that lands during a read withholds the targets as well, and the
/// flag is absent from the JSON whenever they are not withheld.
#[tokio::test]
async fn a_withheld_view_says_so_and_an_open_one_does_not() {
    let fixture = fixture().await;
    fixture.assign("broker-x").await;
    let items = fixture.store.list_shard_assignments().await.expect("list");
    let routings = Default::default();
    let open = super::routed(&routings, items[0].clone(), Some(4));
    let withheld = super::routed(&routings, items[0].clone(), None);
    assert!(!open.targets_withheld);
    assert!(withheld.targets_withheld);
    let json = |item: &RoutedShardAssignment| serde_json::to_value(item).expect("json");
    assert!(json(&open).get("targets_withheld").is_none());
    assert_eq!(json(&withheld)["targets_withheld"], true);
    let back: RoutedShardAssignment = serde_json::from_value(json(&withheld)).expect("back");
    assert_eq!(back, withheld);
    let old: RoutedShardAssignment = serde_json::from_value(json(&open)).expect("old");
    assert!(!old.targets_withheld);
}

/// The broker the group reported electing is for placement: brokers never
/// read it, so the view they read leaves it out (#3041).
#[tokio::test]
async fn the_view_leaves_out_the_reported_leader() {
    let fixture = fixture().await;
    fixture.assign("broker-x").await;
    let mut item = fixture.store.list_shard_assignments().await.expect("list")[0].clone();
    item.raft.set_leader(Some(crate::model::RaftLeader {
        incarnation: item.incarnation,
        epoch: 0,
        term: 3,
        node: "broker-x".to_string(),
    }));
    let view = super::routed(&Default::default(), item, Some(4));
    let json = serde_json::to_value(&view).expect("json");
    assert!(json.get("raft_leader").is_none(), "{json}");
    assert!(json.get("leader").is_some(), "flattened: {json}");
}

/// A group of one's re-form plans from the floor the view carries, and the
/// control plane refuses a plan below the floor it holds, so the view keeps
/// it.
#[tokio::test]
async fn the_view_keeps_the_floor() {
    let fixture = fixture().await;
    fixture.assign("broker-x").await;
    let mut item = fixture.store.list_shard_assignments().await.expect("list")[0].clone();
    item.raft.set_floor(Some(crate::model::RaftFloor {
        incarnation: item.incarnation,
        offset_floor: 30,
        epoch: 0,
        index: 30,
        term: 2,
        next_offset: Some(31),
    }));
    let view = super::routed(&Default::default(), item, Some(4));
    let json = serde_json::to_value(&view).expect("json");
    assert_eq!(json["raft_floor"]["offset_floor"], 30, "{json}");
    assert_eq!(json["raft_floor"]["next_offset"], 31, "{json}");
}

/// Every feed a broker opens shards from names the tenants of its items that
/// have a key, from the first answer after the key is added. Before that the
/// field is left out, so the bytes are the ones an older broker always read.
#[tokio::test]
async fn the_feeds_name_the_tenants_that_encrypt() {
    let fx = fixture().await;
    fx.store
        .create_cache(crate::model::Cache {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            cache: "sessions".to_string(),
            display_name: "Sessions".to_string(),
            shards: 1,
            replication_factor: 1,
            consistency: crate::model::ConsistencyLevel::Leader,
            incarnation: 0,
        })
        .await
        .expect("cache");
    fx.assign("broker-x").await;
    let feeds = [
        "/v1/streams/snapshot",
        "/v1/streams/changes?since=0",
        "/v1/caches/snapshot",
        "/v1/caches/changes?since=0",
        "/v1/shard-assignments/snapshot",
        "/v1/shard-assignments/changes?since=0",
    ];
    let get = |uri: &'static str| {
        let request = Request::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {}", fx.bearer))
            .body(Body::empty())
            .expect("request");
        let app = fx.app.clone();
        async move {
            let response = app.oneshot(request).await.expect("response");
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
                .await
                .expect("body");
            serde_json::from_slice::<serde_json::Value>(&bytes).expect("json")
        }
    };
    for uri in feeds {
        let body = get(uri).await;
        assert!(
            !body["items"].as_array().expect("items").is_empty(),
            "{uri}"
        );
        assert_eq!(body.get("encrypting_tenants"), None, "{uri}: {body}");
        assert_eq!(body.get("encrypting_tenants_seq"), None, "{uri}: {body}");
    }
    fx.store
        .add_tenant_encryption_key(
            "t1",
            crate::model::TenantEncryptionKey {
                kid: "k1".to_string(),
                sealed: "sealed".to_string(),
                created_at_secs: 1,
                superseded_seq: 0,
            },
        )
        .await
        .expect("key");
    let counter = fx.store.tenant_keys_seq().await.expect("counter");
    assert!(counter > 0);
    for uri in feeds {
        let body = get(uri).await;
        assert_eq!(
            body["encrypting_tenants"],
            serde_json::json!(["t1"]),
            "{uri}: {body}"
        );
        assert_eq!(body["encrypting_tenants_seq"], counter, "{uri}: {body}");
    }
}
