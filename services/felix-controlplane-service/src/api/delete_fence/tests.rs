//! A stream delete answers only once a majority of every deleted group's
//! voters stopped, and holds the name until then (#3433).
use crate::store::MetadataStore;
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use tower::ServiceExt;

use crate::api::build_router;
use crate::model::{ShardKind, StreamKey};

const STREAM: &str = "/v1/tenants/t1/namespaces/ns/streams";

fn key() -> StreamKey {
    StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "orders".to_string(),
    }
}

/// `t1/ns/orders` with shard 0 placed on `broker-x` and `broker-y`, and a
/// token that manages it.
async fn placed() -> (Arc<MetadataStore>, String) {
    let (store, keys) = placed_with_keys().await;
    let token = crate::test_support::token(&keys, &["stream.manage:stream:t1/*/*"]);
    (store, token)
}

async fn placed_with_keys() -> (
    Arc<MetadataStore>,
    crate::auth::felix_token::TenantSigningKeys,
) {
    let (store, keys) = crate::test_support::one_shard_cluster_on("raft").await;
    // So a name can be created again once its fence completes.
    let features = [
        felix_common::fleet::STREAM_INCARNATIONS.name(),
        felix_common::fleet::CACHE_INCARNATIONS.name(),
    ];
    for id in ["broker-x", "broker-y"] {
        let mut node = store.get_node(id).await.expect("node");
        node.status.features = features.iter().map(|f| f.to_string()).collect();
        store.register_node(node).await.expect("register");
    }
    for feature in features {
        store
            .finalize_fleet_feature(feature)
            .await
            .expect("finalize");
    }
    let mut assignment = crate::store::reform::tests::shard();
    assignment.key = crate::test_support::shard_zero();
    assignment.leader = "broker-x".to_string();
    assignment.replicas = vec!["broker-y".to_string()];
    assignment.raft.set_target(None);
    assignment.raft.set_voters(None);
    assignment.raft.set_copy_ids(Default::default());
    let assignment = store
        .put_shard_assignment(assignment)
        .await
        .expect("assignment");
    targeted(store.as_ref(), &assignment).await;
    (store, keys)
}

/// The incarnation the cache `key`'s delete fenced.
async fn fenced_at(store: &MetadataStore, key: &StreamKey) -> u64 {
    store
        .stream_delete_fences()
        .await
        .unwrap()
        .into_iter()
        .find(|fence| fence.kind == ShardKind::Cache && fence.key() == *key)
        .expect("a fence")
        .incarnation
}

/// Both brokers name their copies, so the control plane stores the target
/// a group forms on. A shard with no target never formed a group, and its
/// delete waits on nothing.
async fn targeted(store: &MetadataStore, assignment: &crate::model::ShardAssignment) {
    for (node, copy) in [("broker-x", 1), ("broker-y", 2)] {
        let process = store.get_node(node).await.expect("node").status;
        store
            .record_raft_copy_id(
                &assignment.key,
                node,
                process.registered_at_millis,
                process.incarnation,
                copy,
                Some(assignment.incarnation),
                None,
            )
            .await
            .expect("copy id");
    }
    let stored = store
        .get_shard_assignment(&assignment.key)
        .await
        .expect("assignment");
    assert!(stored.raft.target().is_some(), "no target stored");
}

async fn send(
    store: Arc<MetadataStore>,
    method: &'static str,
    uri: impl AsRef<str>,
    token: impl AsRef<str>,
    body: Option<serde_json::Value>,
) -> (StatusCode, serde_json::Value) {
    let (uri, token) = (uri.as_ref(), token.as_ref());
    let request = axum::http::Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {token}"))
        .header("content-type", "application/json")
        .body(match body {
            Some(body) => axum::body::Body::from(body.to_string()),
            None => axum::body::Body::empty(),
        })
        .expect("request");
    let response = build_router(crate::test_support::app_state_ready(store))
        .oneshot(request)
        .await
        .expect("response");
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

fn create_body() -> serde_json::Value {
    serde_json::json!({
        "tenant_id": "t1",
        "namespace": "ns",
        "stream": "orders",
        "kind": "Stream",
        "shards": 1,
        "replication_factor": 2,
        "retention": { "max_age_seconds": null, "max_size_bytes": null },
        "consistency": "Leader",
        "delivery": "AtMostOnce",
        "durable": true,
    })
}

#[tokio::test(start_paused = true)]
async fn a_delete_answers_only_once_a_majority_of_the_group_stopped() {
    let (store, token) = placed().await;
    let delete = tokio::spawn(send(
        store.clone(),
        "DELETE",
        format!("{STREAM}/orders"),
        token.clone(),
        None,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!delete.is_finished(), "answered before any member stopped");

    // One of two voters is not a majority: the other could still lead.
    assert!(
        !store
            .record_stream_stopped("broker-x", ShardKind::Stream, &key(), 0)
            .await
            .unwrap()
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !delete.is_finished(),
        "answered with one of two voters stopped"
    );

    assert!(
        store
            .record_stream_stopped("broker-y", ShardKind::Stream, &key(), 0)
            .await
            .unwrap()
    );
    let (status, body) = delete.await.expect("delete");
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
}

#[tokio::test(start_paused = true)]
async fn the_name_is_held_until_the_fence_completes_and_a_retry_continues_it() {
    let (store, token) = placed().await;
    let (status, body) = send(
        store.clone(),
        "DELETE",
        &format!("{STREAM}/orders"),
        &token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "deleting");

    let (status, body) = send(store.clone(), "POST", STREAM, &token, Some(create_body())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "deleting");

    // A report from a broker no voter set names counts for nothing.
    store
        .record_stream_stopped("broker-q", ShardKind::Stream, &key(), 0)
        .await
        .unwrap();
    store
        .record_stream_stopped("broker-x", ShardKind::Stream, &key(), 0)
        .await
        .unwrap();
    let retry = tokio::spawn(send(
        store.clone(),
        "DELETE",
        format!("{STREAM}/orders"),
        token.clone(),
        None,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !retry.is_finished(),
        "a retry is not a 404 while the fence stands"
    );
    store
        .record_stream_stopped("broker-y", ShardKind::Stream, &key(), 0)
        .await
        .unwrap();
    let (status, body) = retry.await.expect("retry");
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");

    let (status, body) = send(store.clone(), "POST", STREAM, &token, Some(create_body())).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, _) = send(store, "DELETE", &format!("{STREAM}/missing"), &token, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_stream_with_no_group_is_deleted_at_once() {
    let (store, keys) = crate::test_support::one_shard_cluster().await;
    let token = crate::test_support::token(&keys, &["stream.manage:stream:t1/*/*"]);
    let (status, body) = send(
        store.clone(),
        "DELETE",
        &format!("{STREAM}/orders"),
        &token,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert!(store.stream_delete_fences().await.unwrap().is_empty());
}

/// `t1/ns/sessions`, a cache with shard 0 placed on `broker-x` and
/// `broker-y`, beside the stream of [`placed`].
async fn cache_placed(store: &Arc<MetadataStore>) -> StreamKey {
    store
        .create_cache(crate::model::Cache {
            tenant_id: "t1".to_string(),
            namespace: "ns".to_string(),
            cache: "sessions".to_string(),
            display_name: "Sessions".to_string(),
            shards: 1,
            replication_factor: 2,
            consistency: crate::model::ConsistencyLevel::Leader,
            incarnation: 0,
        })
        .await
        .expect("cache");
    let mut assignment = crate::store::reform::tests::shard();
    assignment.key = crate::model::ShardKey {
        stream: "sessions".to_string(),
        kind: ShardKind::Cache,
        ..crate::test_support::shard_zero()
    };
    assignment.leader = "broker-x".to_string();
    assignment.replicas = vec!["broker-y".to_string()];
    assignment.raft.set_target(None);
    assignment.raft.set_voters(None);
    assignment.raft.set_copy_ids(Default::default());
    let assignment = store
        .put_shard_assignment(assignment)
        .await
        .expect("assignment");
    targeted(store.as_ref(), &assignment).await;
    StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "sessions".to_string(),
    }
}

#[tokio::test(start_paused = true)]
async fn a_cache_delete_is_fenced_like_a_stream_delete() {
    let (store, keys) = placed_with_keys().await;
    let cache = cache_placed(&store).await;
    let token = crate::test_support::token(&keys, &["cache.manage:cache:t1/*/*"]);
    let uri = "/v1/tenants/t1/namespaces/ns/caches";
    let delete = tokio::spawn(send(
        store.clone(),
        "DELETE",
        format!("{uri}/sessions"),
        token.clone(),
        None,
    ));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!delete.is_finished(), "answered before any member stopped");
    let body = serde_json::json!({ "cache": "sessions", "display_name": "Sessions" });
    let (status, answer) = send(store.clone(), "POST", uri, &token, Some(body.clone())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
    assert_eq!(answer["code"], "deleting");
    // A stream's report does not stop a cache of another name, or this one.
    store
        .record_stream_stopped("broker-x", ShardKind::Stream, &cache, 0)
        .await
        .unwrap();
    for node in ["broker-x", "broker-y"] {
        store
            .record_stream_stopped(
                node,
                ShardKind::Cache,
                &cache,
                fenced_at(&store, &cache).await,
            )
            .await
            .unwrap();
    }
    let (status, answer) = delete.await.expect("delete");
    assert_eq!(status, StatusCode::NO_CONTENT, "{answer}");
    let (status, answer) = send(store, "POST", uri, &token, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{answer}");
}

#[tokio::test(start_paused = true)]
async fn a_namespace_delete_waits_for_its_streams_and_caches() {
    let (store, keys) = placed_with_keys().await;
    let cache = cache_placed(&store).await;
    let token = crate::test_support::token(&keys, &["ns.manage:namespace:t1/*"]);
    let delete = tokio::spawn(send(
        store.clone(),
        "DELETE",
        "/v1/tenants/t1/namespaces/ns",
        token,
        None,
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    for node in ["broker-x", "broker-y"] {
        store
            .record_stream_stopped(node, ShardKind::Stream, &key(), 0)
            .await
            .unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        !delete.is_finished(),
        "answered while the cache's group could commit"
    );
    for node in ["broker-x", "broker-y"] {
        store
            .record_stream_stopped(
                node,
                ShardKind::Cache,
                &cache,
                fenced_at(&store, &cache).await,
            )
            .await
            .unwrap();
    }
    let (status, answer) = delete.await.expect("delete");
    assert_eq!(status, StatusCode::NO_CONTENT, "{answer}");
}

#[tokio::test(start_paused = true)]
async fn a_voter_declared_dead_counts_as_stopped_and_a_deleted_node_does_not() {
    let (store, token) = placed().await;
    let delete = tokio::spawn(send(
        store.clone(),
        "DELETE",
        format!("{STREAM}/orders"),
        token.clone(),
        None,
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    store
        .record_stream_stopped("broker-x", ShardKind::Stream, &key(), 0)
        .await
        .unwrap();
    // Its record gone, broker-y's process may still run its member.
    store
        .set_node_lifecycle("broker-y", crate::model::NodeLifecycle::Down)
        .await
        .expect("down");
    let mut node = store.get_node("broker-y").await.expect("node");
    node.status.storage_id = Some("b".repeat(32));
    store.register_node(node).await.expect("storage id");
    store
        .set_node_lifecycle("broker-y", crate::model::NodeLifecycle::Down)
        .await
        .expect("down");
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!delete.is_finished(), "a down voter is not a stopped one");
    store
        .declare_node_dead("broker-y")
        .await
        .expect("declare dead");
    let (status, answer) = delete.await.expect("delete");
    assert_eq!(status, StatusCode::NO_CONTENT, "{answer}");
    assert!(store.stream_delete_fences().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_voters_node_record_goes_only_once_it_is_declared_dead() {
    let (store, _) = placed().await;
    store.delete_stream(&key()).await.expect("delete");
    store
        .record_stream_stopped("broker-x", ShardKind::Stream, &key(), 0)
        .await
        .unwrap();
    store
        .set_node_lifecycle("broker-y", crate::model::NodeLifecycle::Left)
        .await
        .expect("left");
    // Its record gone, broker-y could neither report nor be declared dead,
    // and its process may still run its member.
    assert!(matches!(
        store.delete_node("broker-y").await,
        Err(crate::store::StoreError::Conflict(_))
    ));
    assert_eq!(store.stream_delete_fences().await.unwrap().len(), 1);

    let mut node = store.get_node("broker-y").await.expect("node");
    node.status.storage_id = Some("b".repeat(32));
    store.register_node(node).await.expect("storage id");
    store
        .set_node_lifecycle("broker-y", crate::model::NodeLifecycle::Left)
        .await
        .expect("left");
    store
        .declare_node_dead("broker-y")
        .await
        .expect("declare dead");
    assert!(store.stream_delete_fences().await.unwrap().is_empty());
    store
        .delete_node("broker-y")
        .await
        .expect("delete the node");
}

#[tokio::test]
async fn an_in_memory_stream_delete_waits_for_its_placed_owner_and_holds_recreate() {
    let (store, token) = placed().await;
    let body = serde_json::json!({
        "stream": "scratch",
        "kind": "Stream",
        "shards": 1,
        "durable": false,
        "retention": { "max_age_seconds": null, "max_size_bytes": null },
        "consistency": "Leader",
        "delivery": "AtMostOnce",
    });
    let (status, created) = send(
        Arc::clone(&store),
        "POST",
        STREAM,
        &token,
        Some(body.clone()),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let incarnation = created["incarnation"].as_u64().expect("incarnation");
    assert_ne!(incarnation, 0);

    // Place the in-memory shard on broker-x with no Raft target.
    let mut assignment = crate::store::reform::tests::shard();
    assignment.key = crate::model::ShardKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "scratch".to_string(),
        shard: 0,
        kind: ShardKind::Stream,
    };
    assignment.incarnation = incarnation;
    assignment.leader = "broker-x".to_string();
    assignment.replicas.clear();
    assignment.raft.set_target(None);
    assignment.raft.set_voters(None);
    assignment.raft.set_formed(None);
    assignment.raft.set_bases(None);
    assignment.raft.set_seed(None);
    store
        .put_shard_assignment(assignment)
        .await
        .expect("assignment");

    let delete = tokio::spawn(send(
        Arc::clone(&store),
        "DELETE",
        format!("{STREAM}/scratch"),
        token.clone(),
        None,
    ));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !delete.is_finished(),
        "in-memory stream delete answered before its owner reported stopped"
    );

    // Recreate is refused while the old owner has not reported stopped.
    let (recreate_status, recreate_body) = send(
        Arc::clone(&store),
        "POST",
        STREAM,
        &token,
        Some(body.clone()),
    )
    .await;
    assert_eq!(
        recreate_status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{recreate_body}"
    );
    assert_eq!(recreate_body["code"], "deleting", "{recreate_body}");

    // Once broker-x reports stopped, the delete completes and recreate succeeds.
    let scratch_key = StreamKey {
        tenant_id: "t1".to_string(),
        namespace: "ns".to_string(),
        stream: "scratch".to_string(),
    };
    store
        .record_stream_stopped("broker-x", ShardKind::Stream, &scratch_key, incarnation)
        .await
        .expect("record stopped");
    let (status, answer) = delete.await.expect("join delete");
    assert_eq!(status, StatusCode::NO_CONTENT, "{answer}");

    let (status, recreated) = send(Arc::clone(&store), "POST", STREAM, &token, Some(body)).await;
    assert_eq!(status, StatusCode::CREATED, "{recreated}");
    assert!(
        recreated["incarnation"].as_u64().unwrap() > incarnation,
        "{recreated}"
    );
}
