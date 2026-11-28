//! A stream delete answers only once a majority of every deleted group's
//! voters stopped, and holds the name until then (#3433).
use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use tower::ServiceExt;

use crate::api::build_router;
use crate::model::StreamKey;
use crate::store::ControlPlaneStore;
use crate::store::memory::InMemoryStore;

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
async fn placed() -> (Arc<InMemoryStore>, String) {
    let (store, keys) = crate::test_support::one_shard_cluster().await;
    // So the name can be created again once the fence completes.
    let feature = felix_common::fleet::STREAM_INCARNATIONS.name();
    for id in ["broker-x", "broker-y"] {
        let mut node = store.get_node(id).await.expect("node");
        node.status.features = [feature.to_string()].into();
        store.register_node(node).await.expect("register");
    }
    store
        .finalize_fleet_feature(feature)
        .await
        .expect("finalize");
    let mut assignment = crate::store::reform::tests::shard();
    assignment.key = crate::test_support::shard_zero();
    assignment.leader = "broker-x".to_string();
    assignment.replicas = vec!["broker-y".to_string()];
    assignment.raft_target = None;
    assignment.raft_voters = None;
    assignment.raft_copy_ids = Default::default();
    store
        .put_shard_assignment(assignment)
        .await
        .expect("assignment");
    let token = crate::test_support::token(&keys, &["stream.manage:stream:t1/*/*"]);
    (store, token)
}

async fn send(
    store: Arc<InMemoryStore>,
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
            .record_stream_stopped("broker-x", &key(), 0)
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
            .record_stream_stopped("broker-y", &key(), 0)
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
        .record_stream_stopped("broker-q", &key(), 0)
        .await
        .unwrap();
    store
        .record_stream_stopped("broker-x", &key(), 0)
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
        .record_stream_stopped("broker-y", &key(), 0)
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
