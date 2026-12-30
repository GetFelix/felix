//! JSON API handlers behind `felixctl ui`.
//!
//! Every request runs through the active context's real broker and
//! control-plane credentials. No token or secret is ever returned in a
//! response.

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use bytes::Bytes;
use felix_client::{
    AckMode, CacheCondition, GroupClaims, RecordHeaders, StartPosition, SubscriptionFilter,
};
use serde::Deserialize;
use serde_json::{Value, json};

use super::sse::{encode_bytes, parse_start};
use super::state::AppState;
use crate::controlplane::{assignments, segment};
use crate::error::{Exit, exit_for};
use crate::inspect::{Target, shard_reports, subs_pages};

#[derive(Debug, Deserialize)]
pub(super) struct NamespaceQuery {
    pub(super) namespace: Option<String>,
}

#[derive(Debug, Deserialize)]
pub(super) struct InspectShardQuery {
    pub(super) kind: String,
    pub(super) namespace: Option<String>,
    pub(super) name: String,
    pub(super) shard: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub(super) struct InspectSubsQuery {
    pub(super) namespace: Option<String>,
    pub(super) stream: Option<String>,
    pub(super) shard: Option<u32>,
    pub(super) node: Option<String>,
    #[serde(default)]
    pub(super) dropping: bool,
    #[serde(default = "default_subs_limit")]
    pub(super) limit: u32,
}

#[derive(Debug, Deserialize)]
pub(super) struct ReadQuery {
    #[serde(default)]
    pub(super) shard: u32,
    #[serde(default)]
    pub(super) from: u64,
    #[serde(default = "default_read_limit")]
    pub(super) limit: u32,
}

#[derive(Debug, Deserialize)]
pub(super) struct OffsetTimeQuery {
    #[serde(default)]
    pub(super) shard: u32,
    pub(super) at_ms: u64,
}

#[derive(Debug, Deserialize)]
pub(super) struct PublishBody {
    pub(super) payload: String,
    #[serde(default = "default_utf8")]
    pub(super) encoding: String,
    pub(super) routing_key: Option<String>,
    pub(super) record_key: Option<String>,
    #[serde(default)]
    pub(super) headers: Vec<HeaderInput>,
    #[serde(default = "default_ack")]
    pub(super) ack: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct HeaderInput {
    pub(super) name: String,
    pub(super) value: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct KeyQuery {
    pub(super) key: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct CachePutBody {
    pub(super) value: String,
    #[serde(default = "default_utf8")]
    pub(super) encoding: String,
    pub(super) ttl_ms: Option<u64>,
    pub(super) if_absent: Option<bool>,
    pub(super) expected_version: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct CacheDeleteQuery {
    pub(super) key: String,
    pub(super) expected_version: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub(super) struct CounterAddBody {
    pub(super) delta: i64,
}

#[derive(Debug, Deserialize)]
pub(super) struct GroupPositionBody {
    #[serde(default = "default_earliest")]
    pub(super) from: String,
    pub(super) shard: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub(super) struct DeadLetterBody {
    pub(super) shard: u32,
    pub(super) offset: u64,
}

#[derive(Debug, Deserialize)]
pub(super) struct AuditQuery {
    #[serde(default)]
    pub(super) after: u64,
    #[serde(default = "default_audit_limit")]
    pub(super) limit: u32,
}

fn default_subs_limit() -> u32 {
    100
}

fn default_read_limit() -> u32 {
    50
}

fn default_utf8() -> String {
    "utf8".to_string()
}

fn default_ack() -> String {
    "per_message".to_string()
}

fn default_earliest() -> String {
    "earliest".to_string()
}

fn default_audit_limit() -> u32 {
    100
}

/// `GET /api/session`: non-secret context metadata and available namespaces.
pub(super) async fn session(State(state): State<Arc<AppState>>) -> Response {
    let tenant = state.settings.tenant.clone();
    let mut namespaces = vec![state.settings.namespace.clone()];
    let mut controlplane_error: Option<String> = None;

    if let (Ok(api), Some(tenant_id)) = (state.controlplane(), tenant.as_deref()) {
        match api
            .list(
                &format!("/v1/tenants/{}/namespaces", segment(tenant_id)),
                &[],
            )
            .await
        {
            Ok(list) => {
                let mut found: Vec<String> = list
                    .into_iter()
                    .filter_map(|item| item["namespace"].as_str().map(str::to_string))
                    .collect();
                if !found.contains(&state.settings.namespace) {
                    found.insert(0, state.settings.namespace.clone());
                }
                found.sort();
                found.dedup();
                namespaces = found;
            }
            Err(err) => controlplane_error = Some(format!("{err:#}")),
        }
    }

    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "context": state.settings.context,
        "tenant": tenant,
        "default_namespace": state.settings.namespace,
        "namespaces": namespaces,
        "brokers": state.settings.brokers,
        "broker_connected": state.broker_connected().await,
        "has_controlplane": state.has_controlplane(),
        "controlplane_url": state.settings.controlplane_url,
        "controlplane_error": controlplane_error,
        "bind": state.bind_addr.to_string(),
        "allow_remote": state.allow_remote,
        "metrics_port": state.metrics_port,
        "broker_metrics_overrides": state.broker_metrics_overrides,
    }))
    .into_response()
}

/// `GET /api/overview`: aggregated cluster view with graceful per-source errors.
pub(super) async fn overview(
    State(state): State<Arc<AppState>>,
    Query(query): Query<NamespaceQuery>,
) -> Response {
    let namespace = query
        .namespace
        .unwrap_or_else(|| state.settings.namespace.clone());
    let tenant = state.settings.tenant.clone();
    let mut errors: BTreeMap<String, String> = BTreeMap::new();

    let mut nodes: Vec<Value> = Vec::new();
    let mut shards: Vec<Value> = Vec::new();
    let mut streams: Vec<Value> = Vec::new();
    let mut caches: Vec<Value> = Vec::new();
    let mut moves: Vec<Value> = Vec::new();
    let mut replication: Option<Value> = None;
    let mut features: Option<Value> = None;
    let mut broker_endpoints: Vec<Value> = Vec::new();

    if let Ok(api) = state.controlplane() {
        match api.list("/v1/nodes", &[]).await {
            Ok(list) => nodes = list,
            Err(err) => {
                errors.insert("nodes".into(), format!("{err:#}"));
            }
        }
        match assignments(api, None).await {
            Ok(list) => shards = list,
            Err(err) => {
                errors.insert("shards".into(), format!("{err:#}"));
            }
        }
        match api.get("/v1/shard-moves", &[]).await {
            Ok(val) => {
                moves = val["items"].as_array().cloned().unwrap_or_default();
            }
            Err(err) => {
                errors.insert("moves".into(), format!("{err:#}"));
            }
        }
        match api.get("/v1/placement/replication", &[]).await {
            Ok(val) => replication = Some(val),
            Err(err) => {
                errors.insert("replication".into(), format!("{err:#}"));
            }
        }
        match api.get("/v1/fleet/features", &[]).await {
            Ok(val) => features = Some(val),
            Err(err) => {
                errors.insert("features".into(), format!("{err:#}"));
            }
        }
        if let Some(tenant_id) = tenant.as_deref() {
            let base = format!(
                "/v1/tenants/{}/namespaces/{}",
                segment(tenant_id),
                segment(&namespace)
            );
            match api.list(&format!("{base}/streams"), &[]).await {
                Ok(list) => streams = list,
                Err(err) => {
                    errors.insert("streams".into(), format!("{err:#}"));
                }
            }
            match api.list(&format!("{base}/caches"), &[]).await {
                Ok(list) => caches = list,
                Err(err) => {
                    errors.insert("caches".into(), format!("{err:#}"));
                }
            }
        }
    } else {
        errors.insert(
            "controlplane".into(),
            "no control-plane URL is configured in this context".into(),
        );
    }

    if !state.settings.brokers.is_empty() {
        match state.broker().await {
            Ok(client) => {
                let conn = client.client().await;
                if let Ok(endpoints) = conn.topology().await {
                    broker_endpoints = endpoints
                        .into_iter()
                        .map(|ep| json!({ "node_id": ep.node_id, "addr": ep.addr }))
                        .collect();
                }
            }
            Err(err) => {
                errors.insert("broker".into(), format!("{err:#}"));
            }
        }
    }

    Json(json!({
        "tenant": tenant,
        "namespace": namespace,
        "nodes": nodes,
        "shards": shards,
        "streams": streams,
        "caches": caches,
        "moves": moves,
        "replication": replication,
        "features": features,
        "broker_endpoints": broker_endpoints,
        "errors": errors,
    }))
    .into_response()
}

/// `GET /api/nodes`: registered brokers from the control plane.
pub(super) async fn nodes(State(state): State<Arc<AppState>>) -> Response {
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    match api.list("/v1/nodes", &[]).await {
        Ok(items) => Json(json!({ "nodes": items })).into_response(),
        Err(err) => err_response(&err),
    }
}

/// `GET /api/shards`: shard assignments from the control plane.
pub(super) async fn shards(State(state): State<Arc<AppState>>) -> Response {
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    match assignments(api, None).await {
        Ok(items) => Json(json!({ "shards": items })).into_response(),
        Err(err) => err_response(&err),
    }
}

/// `GET /api/inspect/shard`: live multi-broker shard & Raft inspection.
pub(super) async fn inspect_shard(
    State(state): State<Arc<AppState>>,
    Query(query): Query<InspectShardQuery>,
) -> Response {
    let cache = match query.kind.as_str() {
        "stream" => false,
        "cache" => true,
        other => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({ "error": format!("kind {other:?} must be stream or cache") })),
            )
                .into_response();
        }
    };
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let namespace = query
        .namespace
        .unwrap_or_else(|| state.settings.namespace.clone());
    let target = Target {
        tenant,
        namespace,
        name: query.name,
        cache,
    };
    match shard_reports(&target, query.shard, &state.settings).await {
        Ok(reports) => Json(json!({ "reports": reports })).into_response(),
        Err(err) => err_response(&err),
    }
}

/// `GET /api/inspect/subs`: live broker subscription queues and drop counts.
pub(super) async fn inspect_subs(
    State(state): State<Arc<AppState>>,
    Query(query): Query<InspectSubsQuery>,
) -> Response {
    let mut filter = SubscriptionFilter {
        shard: query.shard,
        dropping: query.dropping,
        ..SubscriptionFilter::default()
    };
    if let Some(stream) = query.stream.filter(|s| !s.is_empty()) {
        let tenant = match state.tenant() {
            Ok(t) => t.to_string(),
            Err(err) => return err_response(&err),
        };
        let namespace = query
            .namespace
            .unwrap_or_else(|| state.settings.namespace.clone());
        filter.tenant_id = Some(tenant);
        filter.namespace = Some(namespace);
        filter.stream = Some(stream);
    }
    let limit = query.limit.clamp(1, 500);
    match subs_pages(filter, query.node.as_deref(), limit, &state.settings).await {
        Ok(pages) => Json(json!({ "pages": pages })).into_response(),
        Err(err) => err_response(&err),
    }
}

/// `GET /api/streams/{namespace}/{stream}/read`: bounded history page read.
pub(super) async fn stream_read(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream)): Path<(String, String)>,
    Query(query): Query<ReadQuery>,
) -> Response {
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    let limit = query.limit.clamp(1, 500);
    match client
        .read(
            &tenant,
            &namespace,
            &stream,
            query.shard,
            query.from,
            None,
            limit,
        )
        .await
    {
        Ok(page) => {
            let records: Vec<Value> = page
                .records
                .iter()
                .map(|rec| {
                    let (utf8, b64) = encode_bytes(&rec.payload);
                    json!({
                        "shard": query.shard,
                        "offset": rec.offset,
                        "timestamp_ms": rec.timestamp_micros / 1000,
                        "publisher": rec.publisher,
                        "bytes": rec.payload.len(),
                        "payload_utf8": utf8,
                        "payload_b64": b64,
                    })
                })
                .collect();
            Json(json!({
                "shard": query.shard,
                "from": query.from,
                "next_offset": page.next_offset,
                "records": records,
            }))
            .into_response()
        }
        Err(err) => err_response(&err),
    }
}

/// `GET /api/streams/{namespace}/{stream}/offset-for-time`: resolve timestamp to offset.
pub(super) async fn stream_offset_for_time(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream)): Path<(String, String)>,
    Query(query): Query<OffsetTimeQuery>,
) -> Response {
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    let at_micros = query.at_ms.saturating_mul(1000);
    match client
        .offset_for_time(&tenant, &namespace, &stream, query.shard, at_micros)
        .await
    {
        Ok(offset) => Json(json!({
            "shard": query.shard,
            "at_ms": query.at_ms,
            "offset": offset,
        }))
        .into_response(),
        Err(err) => err_response(&err),
    }
}

/// `POST /api/streams/{namespace}/{stream}/publish`: publish one record.
pub(super) async fn stream_publish(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream)): Path<(String, String)>,
    Json(body): Json<PublishBody>,
) -> Response {
    let target = format!("{namespace}/{stream}");
    let payload = match decode_bytes(&body.payload, &body.encoding) {
        Ok(bytes) => bytes,
        Err(msg) => {
            state.record_activity("publish", &target, "refused", &msg);
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response();
        }
    };
    let ack = match body.ack.as_str() {
        "per_message" | "ack" | "" => AckMode::PerMessage,
        "none" => AckMode::None,
        other => {
            let msg = format!("ack {other:?} must be per_message or none");
            state.record_activity("publish", &target, "refused", &msg);
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response();
        }
    };
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => {
            state.record_activity("publish", &target, "error", &format!("{err:#}"));
            return err_response(&err);
        }
    };

    let bytes_len = payload.len();
    let has_headers =
        !body.headers.is_empty() || body.record_key.as_deref().is_some_and(|k| !k.is_empty());

    let result = if has_headers {
        let headers = RecordHeaders {
            key: body
                .record_key
                .filter(|k| !k.is_empty())
                .map(|k| Bytes::from(k.into_bytes())),
            headers: body
                .headers
                .into_iter()
                .map(|h| (h.name, Bytes::from(h.value.into_bytes())))
                .collect(),
        };
        client
            .publish_with_headers(&tenant, &namespace, &stream, headers, payload, ack)
            .await
    } else if let Some(key) = body.routing_key.filter(|k| !k.is_empty()) {
        client
            .publish_keyed(
                &tenant,
                &namespace,
                &stream,
                payload,
                Bytes::from(key.into_bytes()),
                ack,
            )
            .await
    } else {
        client
            .publish(&tenant, &namespace, &stream, payload, ack)
            .await
    };

    match result {
        Ok(offset) => {
            let detail = match offset {
                Some(off) => format!("offset {off}, {bytes_len} B"),
                None => format!("accepted, {bytes_len} B"),
            };
            state.record_activity("publish", &target, "ok", &detail);
            Json(json!({
                "namespace": namespace,
                "stream": stream,
                "offset": offset,
                "bytes": bytes_len,
            }))
            .into_response()
        }
        Err(err) => {
            state.record_activity("publish", &target, "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

/// `GET /api/caches/{namespace}/{cache}/key?key=...`: versioned cache get.
pub(super) async fn cache_get(
    State(state): State<Arc<AppState>>,
    Path((namespace, cache)): Path<(String, String)>,
    Query(query): Query<KeyQuery>,
) -> Response {
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    match client
        .cache_get_versioned(&tenant, &namespace, &cache, &query.key)
        .await
    {
        Ok(Some(found)) => {
            let (utf8, b64) = encode_bytes(&found.value);
            Json(json!({
                "found": true,
                "namespace": namespace,
                "cache": cache,
                "key": query.key,
                "version": found.version,
                "bytes": found.value.len(),
                "value_utf8": utf8,
                "value_b64": b64,
            }))
            .into_response()
        }
        Ok(None) => Json(json!({
            "found": false,
            "namespace": namespace,
            "cache": cache,
            "key": query.key,
        }))
        .into_response(),
        Err(err) => err_response(&err),
    }
}

/// `PUT /api/caches/{namespace}/{cache}/key?key=...`: unconditional or CAS put.
pub(super) async fn cache_put(
    State(state): State<Arc<AppState>>,
    Path((namespace, cache)): Path<(String, String)>,
    Query(query): Query<KeyQuery>,
    Json(body): Json<CachePutBody>,
) -> Response {
    let target = format!("{namespace}/{cache}/{}", query.key);
    let value = match decode_bytes(&body.value, &body.encoding) {
        Ok(bytes) => bytes,
        Err(msg) => {
            state.record_activity("cache.put", &target, "refused", &msg);
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response();
        }
    };
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };

    let bytes_len = value.len();
    let condition = if body.if_absent == Some(true) {
        Some(CacheCondition::Absent)
    } else {
        body.expected_version.map(CacheCondition::Version)
    };

    if let Some(cond) = condition {
        match client
            .cache_put_if(
                &tenant,
                &namespace,
                &cache,
                &query.key,
                value.into(),
                body.ttl_ms,
                cond,
            )
            .await
        {
            Ok(res) => {
                let outcome = if res.applied { "ok" } else { "conflict" };
                let detail = if res.applied {
                    format!("CAS applied, version {:?}, {bytes_len} B", res.version)
                } else {
                    format!("CAS mismatch, current version {:?}", res.version)
                };
                state.record_activity("cache.put_if", &target, outcome, &detail);
                Json(json!({
                    "applied": res.applied,
                    "version": res.version,
                    "bytes": bytes_len,
                }))
                .into_response()
            }
            Err(err) => {
                state.record_activity("cache.put_if", &target, "refused", &format!("{err:#}"));
                err_response(&err)
            }
        }
    } else {
        match client
            .cache_put(
                &tenant,
                &namespace,
                &cache,
                &query.key,
                value.into(),
                body.ttl_ms,
            )
            .await
        {
            Ok(()) => {
                state.record_activity("cache.put", &target, "ok", &format!("{bytes_len} B"));
                Json(json!({
                    "applied": true,
                    "bytes": bytes_len,
                    "ttl_ms": body.ttl_ms,
                }))
                .into_response()
            }
            Err(err) => {
                state.record_activity("cache.put", &target, "refused", &format!("{err:#}"));
                err_response(&err)
            }
        }
    }
}

/// `DELETE /api/caches/{namespace}/{cache}/key?key=...`: unconditional or CAS delete.
pub(super) async fn cache_delete(
    State(state): State<Arc<AppState>>,
    Path((namespace, cache)): Path<(String, String)>,
    Query(query): Query<CacheDeleteQuery>,
) -> Response {
    let target = format!("{namespace}/{cache}/{}", query.key);
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };

    if let Some(version) = query.expected_version {
        match client
            .cache_delete_if(&tenant, &namespace, &cache, &query.key, version)
            .await
        {
            Ok(res) => {
                let outcome = if res.applied { "ok" } else { "conflict" };
                let detail = if res.applied {
                    format!("CAS deleted version {version}")
                } else {
                    format!("CAS mismatch, current version {:?}", res.version)
                };
                state.record_activity("cache.del_if", &target, outcome, &detail);
                Json(json!({
                    "deleted": res.applied,
                    "version": res.version,
                }))
                .into_response()
            }
            Err(err) => {
                state.record_activity("cache.del_if", &target, "refused", &format!("{err:#}"));
                err_response(&err)
            }
        }
    } else {
        match client
            .cache_delete(&tenant, &namespace, &cache, &query.key)
            .await
        {
            Ok(prev) => {
                let deleted = prev.is_some();
                state.record_activity(
                    "cache.del",
                    &target,
                    "ok",
                    if deleted { "deleted" } else { "was not set" },
                );
                Json(json!({ "deleted": deleted })).into_response()
            }
            Err(err) => {
                state.record_activity("cache.del", &target, "refused", &format!("{err:#}"));
                err_response(&err)
            }
        }
    }
}

/// `GET /api/caches/{namespace}/{cache}/counter?key=...`: read counter sum.
pub(super) async fn counter_get(
    State(state): State<Arc<AppState>>,
    Path((namespace, cache)): Path<(String, String)>,
    Query(query): Query<KeyQuery>,
) -> Response {
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    match client
        .counter_get(&tenant, &namespace, &cache, &query.key)
        .await
    {
        Ok(value) => Json(json!({
            "namespace": namespace,
            "cache": cache,
            "key": query.key,
            "value": value,
        }))
        .into_response(),
        Err(err) => err_response(&err),
    }
}

/// `POST /api/caches/{namespace}/{cache}/counter?key=...`: add signed delta.
pub(super) async fn counter_add(
    State(state): State<Arc<AppState>>,
    Path((namespace, cache)): Path<(String, String)>,
    Query(query): Query<KeyQuery>,
    Json(body): Json<CounterAddBody>,
) -> Response {
    let target = format!("{namespace}/{cache}/{}", query.key);
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    match client
        .counter_add(&tenant, &namespace, &cache, &query.key, body.delta)
        .await
    {
        Ok(value) => {
            state.record_activity(
                "counter.add",
                &target,
                "ok",
                &format!("delta {:+}, sum {value}", body.delta),
            );
            Json(json!({
                "namespace": namespace,
                "cache": cache,
                "key": query.key,
                "delta": body.delta,
                "value": value,
            }))
            .into_response()
        }
        Err(err) => {
            state.record_activity("counter.add", &target, "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

/// `GET /api/groups/{namespace}/{stream}/{group}`: per-shard group status + dead letters.
pub(super) async fn group_describe(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream, group)): Path<(String, String, String)>,
) -> Response {
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    let shard_count = match client
        .client()
        .await
        .stream_shards(&tenant, &namespace, &stream)
        .await
    {
        Ok(0) => {
            return (
                StatusCode::NOT_FOUND,
                Json(json!({ "error": format!("unknown stream {namespace}/{stream}") })),
            )
                .into_response();
        }
        Ok(n) => n,
        Err(err) => return err_response(&err),
    };

    let mut shards = Vec::with_capacity(shard_count as usize);
    for shard in 0..shard_count {
        let info = match client
            .group_describe(&tenant, &namespace, &stream, shard, &group)
            .await
        {
            Ok(info) => info,
            Err(err) => return err_response(&err),
        };
        let dead_letters = client
            .group_dead_letters(&tenant, &namespace, &stream, shard, &group)
            .await
            .unwrap_or_default();
        let lag = info
            .committed
            .map_or(info.tail, |c| info.tail.saturating_sub(c));
        let claims = match info.claims {
            GroupClaims::Leader => "leader",
            GroupClaims::Durable => "durable",
        };
        shards.push(json!({
            "shard": shard,
            "committed": info.committed,
            "tail": info.tail,
            "lag": lag,
            "in_flight": info.in_flight,
            "owed": info.owed,
            "dead_letters_count": info.dead_letters,
            "dead_letters": dead_letters,
            "claims": claims,
        }));
    }

    Json(json!({
        "namespace": namespace,
        "stream": stream,
        "group": group,
        "shards": shards,
    }))
    .into_response()
}

/// `POST /api/groups/{namespace}/{stream}/{group}/create`: initialize group cursor.
pub(super) async fn group_create(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream, group)): Path<(String, String, String)>,
    Json(body): Json<GroupPositionBody>,
) -> Response {
    let target = format!("{namespace}/{stream}/{group}");
    let start = match parse_group_start(&body.from) {
        Ok(s) => s,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response();
        }
    };
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    let shards = match target_shards(&client, &tenant, &namespace, &stream, body.shard).await {
        Ok(s) => s,
        Err(err) => return err_response(&err),
    };
    for shard in &shards {
        if let Err(err) = client
            .group_create(&tenant, &namespace, &stream, *shard, &group, start)
            .await
        {
            state.record_activity("group.create", &target, "refused", &format!("{err:#}"));
            return err_response(&err);
        }
    }
    state.record_activity(
        "group.create",
        &target,
        "ok",
        &format!("from {}, {} shard(s)", body.from, shards.len()),
    );
    Json(json!({ "group": group, "shards": shards, "from": body.from })).into_response()
}

/// `POST /api/groups/{namespace}/{stream}/{group}/seek`: move group cursor.
pub(super) async fn group_seek(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream, group)): Path<(String, String, String)>,
    Json(body): Json<GroupPositionBody>,
) -> Response {
    let target = format!("{namespace}/{stream}/{group}");
    let start = match parse_group_start(&body.from) {
        Ok(s) => s,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response();
        }
    };
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    let shards = match target_shards(&client, &tenant, &namespace, &stream, body.shard).await {
        Ok(s) => s,
        Err(err) => return err_response(&err),
    };
    for shard in &shards {
        if let Err(err) = client
            .group_seek(&tenant, &namespace, &stream, *shard, &group, start)
            .await
        {
            state.record_activity("group.seek", &target, "refused", &format!("{err:#}"));
            return err_response(&err);
        }
    }
    state.record_activity(
        "group.seek",
        &target,
        "ok",
        &format!("to {}, {} shard(s)", body.from, shards.len()),
    );
    Json(json!({ "group": group, "shards": shards, "to": body.from })).into_response()
}

/// `POST /api/groups/{namespace}/{stream}/{group}/redrive`: redrive one dead letter.
pub(super) async fn group_redrive(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream, group)): Path<(String, String, String)>,
    Json(body): Json<DeadLetterBody>,
) -> Response {
    let target = format!(
        "{namespace}/{stream}/{group}#{}:{}",
        body.shard, body.offset
    );
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    match client
        .group_redrive(
            &tenant,
            &namespace,
            &stream,
            body.shard,
            &group,
            body.offset,
        )
        .await
    {
        Ok(()) => {
            state.record_activity("group.redrive", &target, "ok", "queued again");
            Json(json!({ "redriven": true, "shard": body.shard, "offset": body.offset }))
                .into_response()
        }
        Err(err) => {
            state.record_activity("group.redrive", &target, "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

/// `POST /api/groups/{namespace}/{stream}/{group}/discard`: discard one dead letter.
pub(super) async fn group_discard(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream, group)): Path<(String, String, String)>,
    Json(body): Json<DeadLetterBody>,
) -> Response {
    let target = format!(
        "{namespace}/{stream}/{group}#{}:{}",
        body.shard, body.offset
    );
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let client = match state.broker().await {
        Ok(c) => c,
        Err(err) => return err_response(&err),
    };
    match client
        .group_discard(
            &tenant,
            &namespace,
            &stream,
            body.shard,
            &group,
            body.offset,
        )
        .await
    {
        Ok(()) => {
            state.record_activity("group.discard", &target, "ok", "discarded");
            Json(json!({ "discarded": true, "shard": body.shard, "offset": body.offset }))
                .into_response()
        }
        Err(err) => {
            state.record_activity("group.discard", &target, "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

/// `GET /api/audit`: control-plane audit log records.
pub(super) async fn audit_list(
    State(state): State<Arc<AppState>>,
    Query(query): Query<AuditQuery>,
) -> Response {
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    let limit = query.limit.clamp(1, 500);
    match api
        .get(
            "/v1/audit",
            &[
                ("after", &query.after.to_string()),
                ("limit", &limit.to_string()),
            ],
        )
        .await
    {
        Ok(page) => Json(page).into_response(),
        Err(err) => err_response(&err),
    }
}

/// `GET /api/activity`: recent actions recorded by this console instance.
pub(super) async fn activity_list(State(state): State<Arc<AppState>>) -> Response {
    Json(json!({ "entries": state.activities() })).into_response()
}

/// `GET /api/placement`: plan, under-replicated shards and moves, each with
/// its own error so one refused source does not blank the others.
pub(super) async fn placement(State(state): State<Arc<AppState>>) -> Response {
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    let mut errors: BTreeMap<String, String> = BTreeMap::new();
    let mut section = |name: &str, result: anyhow::Result<Value>| match result {
        Ok(val) => val,
        Err(err) => {
            errors.insert(name.to_string(), format!("{err:#}"));
            Value::Null
        }
    };
    let plan = section("plan", api.get("/v1/placement/plan", &[]).await);
    let replication = section(
        "replication",
        api.get("/v1/placement/replication", &[("under_replicated", "true")])
            .await,
    );
    let moves = section("moves", api.get("/v1/shard-moves", &[]).await);
    let paused = plan["paused"]
        .as_bool()
        .or_else(|| moves["paused"].as_bool());
    Json(json!({
        "paused": paused,
        "plan": plan["items"].as_array().cloned().unwrap_or_default(),
        "under_replicated": replication["items"].as_array().cloned().unwrap_or_default(),
        "moves": moves["items"].as_array().cloned().unwrap_or_default(),
        "errors": errors,
    }))
    .into_response()
}

/// `POST /api/placement/pause`: placement starts no moves of its own.
pub(super) async fn placement_pause(State(state): State<Arc<AppState>>) -> Response {
    placement_toggle(&state, "pause").await
}

/// `POST /api/placement/resume`: placement starts moves again.
pub(super) async fn placement_resume(State(state): State<Arc<AppState>>) -> Response {
    placement_toggle(&state, "resume").await
}

async fn placement_toggle(state: &AppState, action: &str) -> Response {
    let verb = format!("placement.{action}");
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    match api
        .post(&format!("/v1/placement/{action}"), &[], None)
        .await
    {
        Ok(answer) => {
            state.record_activity(&verb, "cluster", "ok", "");
            Json(answer.body.unwrap_or(json!({}))).into_response()
        }
        Err(err) => {
            state.record_activity(&verb, "cluster", "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

#[derive(Debug, Deserialize)]
pub(super) struct ShardRefBody {
    pub(super) namespace: Option<String>,
    pub(super) name: String,
    pub(super) shard: u32,
    #[serde(default = "default_stream_kind")]
    pub(super) kind: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct ShardMoveBody {
    #[serde(flatten)]
    pub(super) shard: ShardRefBody,
    pub(super) destination: String,
    #[serde(default = "default_true")]
    pub(super) dry_run: bool,
}

fn default_stream_kind() -> String {
    "stream".to_string()
}

fn default_true() -> bool {
    true
}

/// Reject anything but the two shard kinds the control plane knows.
pub(super) fn shard_kind(raw: &str) -> Result<&'static str, String> {
    match raw {
        "stream" => Ok("stream"),
        "cache" => Ok("cache"),
        other => Err(format!("kind {other:?} must be stream or cache")),
    }
}

/// The control-plane body for `POST /v1/shard-moves`, the same one
/// `felixctl shard move` sends. A move is a dry run unless asked otherwise.
pub(super) fn shard_move_body(
    tenant: &str,
    default_namespace: &str,
    body: &ShardMoveBody,
) -> Result<Value, String> {
    let kind = shard_kind(&body.shard.kind)?;
    let destination = body.destination.trim();
    if destination.is_empty() {
        return Err("a move needs a destination broker".to_string());
    }
    Ok(json!({
        "tenant_id": tenant,
        "namespace": body.shard.namespace.as_deref().unwrap_or(default_namespace),
        "stream": body.shard.name,
        "shard": body.shard.shard,
        "kind": kind,
        "destination": destination,
        "dry_run": body.dry_run,
    }))
}

/// `tenant/namespace/name/shard` for activity entries.
fn shard_label(tenant: &str, default_namespace: &str, shard: &ShardRefBody) -> String {
    format!(
        "{tenant}/{}/{}/{}",
        shard.namespace.as_deref().unwrap_or(default_namespace),
        shard.name,
        shard.shard
    )
}

/// `POST /api/shard-moves`: preview (dry run) or start a shard move.
pub(super) async fn shard_move(
    State(state): State<Arc<AppState>>,
    Json(body): Json<ShardMoveBody>,
) -> Response {
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let request = match shard_move_body(&tenant, &state.settings.namespace, &body) {
        Ok(v) => v,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response();
        }
    };
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    let verb = if body.dry_run {
        "shard.move.preview"
    } else {
        "shard.move"
    };
    let target = shard_label(&tenant, &state.settings.namespace, &body.shard);
    match api.post("/v1/shard-moves", &[], Some(&request)).await {
        Ok(answer) => {
            state.record_activity(verb, &target, "ok", &format!("to {}", body.destination));
            Json(json!({
                "dry_run": body.dry_run,
                "started": answer.created,
                "result": answer.body,
            }))
            .into_response()
        }
        Err(err) => {
            state.record_activity(verb, &target, "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

/// `POST /api/shard-moves/cancel`: cancel a shard's move in progress.
pub(super) async fn shard_move_cancel(
    State(state): State<Arc<AppState>>,
    Json(body): Json<ShardRefBody>,
) -> Response {
    let kind = match shard_kind(&body.kind) {
        Ok(k) => k,
        Err(msg) => {
            return (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response();
        }
    };
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    let namespace = body
        .namespace
        .clone()
        .unwrap_or_else(|| state.settings.namespace.clone());
    let path = format!(
        "/v1/shard-moves/{}/{}/{}/{}",
        segment(&tenant),
        segment(&namespace),
        segment(&body.name),
        body.shard
    );
    let target = shard_label(&tenant, &state.settings.namespace, &body);
    match api.delete(&path, &[("kind", kind)]).await {
        Ok(answer) => {
            state.record_activity("shard.move.cancel", &target, "ok", "");
            Json(answer.body.unwrap_or(json!({}))).into_response()
        }
        Err(err) => {
            state.record_activity("shard.move.cancel", &target, "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

/// `POST /api/nodes/{node}/drain`: placement moves the broker's shards away.
pub(super) async fn node_drain(
    State(state): State<Arc<AppState>>,
    Path(node): Path<String>,
) -> Response {
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    match api
        .post(&format!("/v1/nodes/{}/drain", segment(&node)), &[], None)
        .await
    {
        Ok(answer) => {
            let body = answer.body.unwrap_or(Value::Null);
            let lifecycle = body
                .pointer("/status/lifecycle")
                .and_then(Value::as_str)
                .unwrap_or("draining")
                .to_string();
            state.record_activity("node.drain", &node, "ok", &lifecycle);
            Json(json!({ "node": node, "lifecycle": lifecycle, "result": body })).into_response()
        }
        Err(err) => {
            state.record_activity("node.drain", &node, "refused", &format!("{err:#}"));
            err_response(&err)
        }
    }
}

/// `GET /api/rbac`: the tenant's policies and groupings, read-only.
pub(super) async fn rbac(State(state): State<Arc<AppState>>) -> Response {
    let tenant = match state.tenant() {
        Ok(t) => t.to_string(),
        Err(err) => return err_response(&err),
    };
    let api = match state.controlplane() {
        Ok(api) => api,
        Err(err) => return err_response(&err),
    };
    let base = format!("/v1/tenants/{}/rbac", segment(&tenant));
    let policies = api.list(&format!("{base}/policies"), &[]).await;
    let groupings = api.list(&format!("{base}/groupings"), &[]).await;
    match (policies, groupings) {
        (Ok(policies), Ok(groupings)) => Json(json!({
            "tenant": tenant,
            "policies": policies,
            "groupings": groupings,
        }))
        .into_response(),
        (Err(err), _) | (_, Err(err)) => err_response(&err),
    }
}

/// `GET /api/metrics/snapshot`: current scraped cluster metrics and ring buffer.
pub(super) async fn metrics_snapshot(State(state): State<Arc<AppState>>) -> Response {
    if !state.metrics.has_samples() {
        state
            .metrics
            .scrape_once(&state.settings, state.controlplane_opt())
            .await;
    }
    Json(state.metrics.snapshot()).into_response()
}

/// `GET /api/bench`: active benchmark status and recent run comparison history.
pub(super) async fn bench_state(State(state): State<Arc<AppState>>) -> Response {
    Json(state.bench.snapshot()).into_response()
}

/// `POST /api/bench/start`: validate and start a `felix-loadgen` benchmark run.
pub(super) async fn bench_start(
    State(state): State<Arc<AppState>>,
    Json(body): Json<super::bench::StartBenchRequest>,
) -> Response {
    let state_for_cb = Arc::clone(&state);
    let on_done = Arc::new(move |run: &super::bench::BenchRun| {
        let target = format!("{}:{}/{}", run.scenario, run.namespace, run.target);
        if run.status == "completed" {
            let headline = run
                .summary
                .first()
                .and_then(|l| l.rate.map(|r| format!("{r:.0} {}", l.unit)))
                .unwrap_or_else(|| format!("{} ms", run.duration_ms));
            state_for_cb.record_activity("bench.finish", &target, "ok", &headline);
        } else {
            let err = run.error.as_deref().unwrap_or("failed");
            state_for_cb.record_activity("bench.finish", &target, "error", err);
        }
    });

    match state.bench.start(body, state.settings.clone(), on_done) {
        Ok(run) => {
            let target = format!("{}:{}/{}", run.scenario, run.namespace, run.target);
            state.record_activity(
                "bench.start",
                &target,
                "ok",
                &format!("run #{} ({} B payload)", run.id, run.params.payload_bytes),
            );
            (StatusCode::ACCEPTED, Json(run)).into_response()
        }
        Err(super::bench::StartError::BadRequest(msg)) => {
            (StatusCode::BAD_REQUEST, Json(json!({ "error": msg }))).into_response()
        }
        Err(super::bench::StartError::Conflict(msg)) => {
            (StatusCode::CONFLICT, Json(json!({ "error": msg }))).into_response()
        }
    }
}

/// `POST /api/bench/cancel`: abort an in-progress benchmark run.
pub(super) async fn bench_cancel(State(state): State<Arc<AppState>>) -> Response {
    match state.bench.cancel() {
        Some(run) => {
            let target = format!("{}:{}/{}", run.scenario, run.namespace, run.target);
            state.record_activity(
                "bench.cancel",
                &target,
                "ok",
                &format!("cancelled run #{} after {} ms", run.id, run.duration_ms),
            );
            Json(run).into_response()
        }
        None => (
            StatusCode::NOT_FOUND,
            Json(json!({ "error": "no benchmark is currently running" })),
        )
            .into_response(),
    }
}

pub(super) fn decode_bytes(raw: &str, encoding: &str) -> Result<Vec<u8>, String> {
    match encoding {
        "utf8" | "" => Ok(raw.as_bytes().to_vec()),
        "base64" => STANDARD
            .decode(raw.trim())
            .map_err(|err| format!("invalid base64 payload: {err}")),
        other => Err(format!("encoding {other:?} must be utf8 or base64")),
    }
}

fn parse_group_start(raw: &str) -> Result<StartPosition, String> {
    match parse_start(raw)? {
        None => Ok(StartPosition::Latest),
        Some(pos) => Ok(pos),
    }
}

async fn target_shards(
    client: &felix_client::Client,
    tenant: &str,
    namespace: &str,
    stream: &str,
    shard: Option<u32>,
) -> anyhow::Result<Vec<u32>> {
    if let Some(s) = shard {
        return Ok(vec![s]);
    }
    let count = client
        .client()
        .await
        .stream_shards(tenant, namespace, stream)
        .await?;
    anyhow::ensure!(
        count > 0,
        "the broker knows no stream {stream:?} in {tenant}/{namespace}"
    );
    Ok((0..count).collect())
}

fn err_response(err: &anyhow::Error) -> Response {
    let status = match exit_for(err) {
        Exit::Usage => StatusCode::BAD_REQUEST,
        Exit::NotFound => StatusCode::NOT_FOUND,
        Exit::Connection => StatusCode::BAD_GATEWAY,
        Exit::Unknown => StatusCode::GATEWAY_TIMEOUT,
        Exit::Server => {
            let msg = format!("{err:#}");
            if msg.contains("401") || msg.contains("unauthorized") {
                StatusCode::UNAUTHORIZED
            } else if msg.contains("403") || msg.contains("forbidden") || msg.contains("denied") {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::BAD_GATEWAY
            }
        }
        Exit::Failure => StatusCode::INTERNAL_SERVER_ERROR,
    };
    (status, Json(json!({ "error": format!("{err:#}") }))).into_response()
}
