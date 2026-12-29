//! Server-Sent Events (SSE) streams for live stream tailing and gap-free cache
//! watches.
//!
//! Each open SSE stream claims one slot from [`AppState::sse_slots`] and
//! releases it automatically when the browser disconnects and the receiver
//! drops.

use std::convert::Infallible;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use felix_client::{
    CacheChange, CacheWatchFilter, CacheWatchItem, ShardEvent, ShardedCacheWatchItem, StartPosition,
};
use futures_core::Stream;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::{OwnedSemaphorePermit, mpsc};

use super::state::AppState;

/// Bounded per-stream SSE queue so a slow browser tab never buffers unboundedly.
const SSE_BUFFER: usize = 128;

#[derive(Debug, Deserialize)]
pub(super) struct TailQuery {
    pub(super) shard: Option<u32>,
    #[serde(default = "default_latest")]
    pub(super) from: String,
}

#[derive(Debug, Deserialize)]
pub(super) struct WatchQuery {
    pub(super) key: Option<String>,
    pub(super) prefix: Option<String>,
    #[serde(default = "default_true")]
    pub(super) retained: bool,
    pub(super) from: Option<u64>,
}

fn default_latest() -> String {
    "latest".to_string()
}

fn default_true() -> bool {
    true
}

/// Minimal `futures_core::Stream` over a bounded `mpsc::Receiver` holding its
/// concurrency permit for the lifetime of the SSE response.
struct SseStream {
    rx: mpsc::Receiver<Result<Event, Infallible>>,
    _permit: OwnedSemaphorePermit,
}

impl Stream for SseStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// `GET /api/streams/{namespace}/{stream}/tail`: live stream tail over SSE.
pub(super) async fn stream_tail(
    State(state): State<Arc<AppState>>,
    Path((namespace, stream)): Path<(String, String)>,
    Query(query): Query<TailQuery>,
) -> Response {
    let Ok(permit) = Arc::clone(&state.sse_slots).try_acquire_owned() else {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "too many live streams open; close an existing tail or watch",
        );
    };
    let start = match parse_start(&query.from) {
        Ok(start) => start,
        Err(msg) => return json_error(StatusCode::BAD_REQUEST, &msg),
    };
    let tenant = match state.tenant() {
        Ok(tenant) => tenant.to_string(),
        Err(err) => return json_error(StatusCode::BAD_REQUEST, &format!("{err:#}")),
    };
    let client = match state.broker().await {
        Ok(client) => client,
        Err(err) => return json_error(StatusCode::BAD_GATEWAY, &format!("{err:#}")),
    };

    let (tx, rx) = mpsc::channel(SSE_BUFFER);
    let shard_filter = query.shard;
    tokio::spawn(async move {
        let _ = send_event(
            &tx,
            "status",
            json!({
                "state": "connected",
                "namespace": namespace,
                "stream": stream,
                "shard": shard_filter,
                "from": query.from,
            }),
        )
        .await;

        let result = if let Some(shard) = shard_filter {
            run_single_shard_tail(client, &tenant, &namespace, &stream, shard, start, &tx).await
        } else {
            run_sharded_tail(client, &tenant, &namespace, &stream, start, &tx).await
        };
        if let Err(err) = result {
            let _ = send_event(&tx, "error", json!({ "message": format!("{err:#}") })).await;
        }
    });

    Sse::new(SseStream {
        rx,
        _permit: permit,
    })
    .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
    .into_response()
}

/// `GET /api/caches/{namespace}/{cache}/watch`: live gap-free cache watch over SSE.
pub(super) async fn cache_watch(
    State(state): State<Arc<AppState>>,
    Path((namespace, cache)): Path<(String, String)>,
    Query(query): Query<WatchQuery>,
) -> Response {
    let Ok(permit) = Arc::clone(&state.sse_slots).try_acquire_owned() else {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "too many live streams open; close an existing tail or watch",
        );
    };
    let tenant = match state.tenant() {
        Ok(tenant) => tenant.to_string(),
        Err(err) => return json_error(StatusCode::BAD_REQUEST, &format!("{err:#}")),
    };
    let client = match state.broker().await {
        Ok(client) => client,
        Err(err) => return json_error(StatusCode::BAD_GATEWAY, &format!("{err:#}")),
    };

    let (tx, rx) = mpsc::channel(SSE_BUFFER);
    tokio::spawn(async move {
        let mode = if let Some(key) = query.key.as_deref().filter(|k| !k.is_empty()) {
            format!("key:{key}")
        } else {
            format!("prefix:{}", query.prefix.as_deref().unwrap_or(""))
        };
        let _ = send_event(
            &tx,
            "status",
            json!({
                "state": "watching",
                "namespace": namespace,
                "cache": cache,
                "filter": mode,
                "retained": query.retained,
            }),
        )
        .await;

        let result = if let Some(key) = query.key.filter(|k| !k.is_empty()) {
            run_key_watch(
                client,
                &tenant,
                &namespace,
                &cache,
                key,
                query.retained,
                query.from,
                &tx,
            )
            .await
        } else {
            let prefix = query.prefix.unwrap_or_default();
            run_prefix_watch(
                client,
                &tenant,
                &namespace,
                &cache,
                prefix,
                query.retained,
                &tx,
            )
            .await
        };
        if let Err(err) = result {
            let _ = send_event(&tx, "error", json!({ "message": format!("{err:#}") })).await;
        }
    });

    Sse::new(SseStream {
        rx,
        _permit: permit,
    })
    .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
    .into_response()
}

async fn run_single_shard_tail(
    client: Arc<felix_client::Client>,
    tenant: &str,
    namespace: &str,
    stream: &str,
    shard: u32,
    start: Option<StartPosition>,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
) -> anyhow::Result<()> {
    let mut sub = client
        .subscribe_shard(tenant, namespace, stream, shard, start)
        .await?;
    while let Some(event) = sub.next_event().await? {
        if !send_event(tx, "record", event_json(shard, &event)).await {
            break;
        }
    }
    Ok(())
}

async fn run_sharded_tail(
    client: Arc<felix_client::Client>,
    tenant: &str,
    namespace: &str,
    stream: &str,
    start: Option<StartPosition>,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
) -> anyhow::Result<()> {
    let shards = client
        .client()
        .await
        .stream_shards(tenant, namespace, stream)
        .await?;
    if shards == 0 {
        anyhow::bail!("the broker knows no stream {stream:?} in {tenant}/{namespace}");
    }
    if shards == 1 {
        return run_single_shard_tail(client, tenant, namespace, stream, 0, start, tx).await;
    }
    let mut sub = client
        .subscribe_sharded(tenant, namespace, stream, start)
        .await?;
    while let Some(item) = sub.next().await {
        let keep_going = match item {
            ShardEvent::Record { shard, event } => {
                send_event(tx, "record", event_json(shard, &event)).await
            }
            ShardEvent::ShardMoved { shard, moved } => {
                send_event(
                    tx,
                    "status",
                    json!({
                        "state": "moved",
                        "shard": shard,
                        "leader": moved.node_id,
                    }),
                )
                .await
            }
            ShardEvent::ShardLost { shard, error } => {
                send_event(
                    tx,
                    "status",
                    json!({
                        "state": "reconnecting",
                        "shard": shard,
                        "message": error.to_string(),
                    }),
                )
                .await
            }
            ShardEvent::ShardRecovered { shard } => {
                send_event(
                    tx,
                    "status",
                    json!({
                        "state": "recovered",
                        "shard": shard,
                    }),
                )
                .await
            }
            _ => true,
        };
        if !keep_going {
            break;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_key_watch(
    client: Arc<felix_client::Client>,
    tenant: &str,
    namespace: &str,
    cache: &str,
    key: String,
    retained: bool,
    from: Option<u64>,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
) -> anyhow::Result<()> {
    let filter = CacheWatchFilter::Key(key);
    let mut watch = if retained {
        client
            .watch_cache_retained(tenant, namespace, cache, filter)
            .await?
    } else {
        client
            .watch_cache(tenant, namespace, cache, filter, from)
            .await?
    };
    while let Some(item) = watch.recv().await {
        let keep_going = match item {
            CacheWatchItem::Change(change) => {
                send_event(tx, "change", change_json(None, &change)).await
            }
            CacheWatchItem::Lagged { resume_from } => {
                send_event(
                    tx,
                    "status",
                    json!({ "state": "lagged", "resume_from": resume_from }),
                )
                .await
            }
            CacheWatchItem::ShardMoved(moved) => {
                send_event(
                    tx,
                    "status",
                    json!({ "state": "moved", "leader": moved.node_id }),
                )
                .await
            }
        };
        if !keep_going {
            break;
        }
    }
    Ok(())
}

async fn run_prefix_watch(
    client: Arc<felix_client::Client>,
    tenant: &str,
    namespace: &str,
    cache: &str,
    prefix: String,
    retained: bool,
    tx: &mpsc::Sender<Result<Event, Infallible>>,
) -> anyhow::Result<()> {
    let mut watch = if retained {
        client
            .watch_cache_sharded_retained(tenant, namespace, cache, &prefix)
            .await?
    } else {
        client
            .watch_cache_sharded(tenant, namespace, cache, &prefix, None)
            .await?
    };
    while let Some(item) = watch.recv().await {
        let keep_going = match item {
            ShardedCacheWatchItem::Change { shard, change } => {
                send_event(tx, "change", change_json(Some(shard), &change)).await
            }
            ShardedCacheWatchItem::StateComplete => {
                send_event(tx, "status", json!({ "state": "state_complete" })).await
            }
            ShardedCacheWatchItem::Lagged { shard, resume_from } => {
                send_event(
                    tx,
                    "status",
                    json!({
                        "state": "lagged",
                        "shard": shard,
                        "resume_from": resume_from,
                    }),
                )
                .await
            }
            ShardedCacheWatchItem::ShardMoved { shard, moved } => {
                send_event(
                    tx,
                    "status",
                    json!({
                        "state": "moved",
                        "shard": shard,
                        "leader": moved.node_id,
                    }),
                )
                .await
            }
            ShardedCacheWatchItem::ShardClosed { shard, error } => {
                send_event(
                    tx,
                    "error",
                    json!({
                        "shard": shard,
                        "message": error.unwrap_or_else(|| "watch ended".to_string()),
                    }),
                )
                .await
            }
        };
        if !keep_going {
            break;
        }
    }
    Ok(())
}

fn change_json(shard: Option<u32>, change: &CacheChange) -> Value {
    match &change.value {
        Some(value) => {
            let (utf8, b64) = encode_bytes(value);
            json!({
                "op": "put",
                "shard": shard,
                "key": change.key,
                "offset": change.offset,
                "bytes": value.len(),
                "value_utf8": utf8,
                "value_b64": b64,
            })
        }
        None => json!({
            "op": "delete",
            "shard": shard,
            "key": change.key,
            "offset": change.offset,
        }),
    }
}

fn event_json(shard: u32, event: &felix_client::Event) -> Value {
    let (utf8, b64) = encode_bytes(&event.payload);
    let headers: Vec<Value> = event
        .headers
        .as_ref()
        .map(|h| {
            h.headers
                .iter()
                .map(|(k, v)| {
                    let (v_utf8, v_b64) = encode_bytes(v);
                    json!({ "name": k, "value_utf8": v_utf8, "value_b64": v_b64 })
                })
                .collect()
        })
        .unwrap_or_default();
    let key = event
        .headers
        .as_ref()
        .and_then(|h| h.key.as_ref())
        .map(|k| encode_bytes(k));
    json!({
        "shard": shard,
        "offset": event.offset,
        "timestamp_ms": event.timestamp_micros.map(|us| us / 1000),
        "publisher": event.publisher.as_deref(),
        "key_utf8": key.as_ref().and_then(|(u, _)| u.clone()),
        "key_b64": key.as_ref().map(|(_, b)| b.clone()),
        "headers": headers,
        "bytes": event.payload.len(),
        "payload_utf8": utf8,
        "payload_b64": b64,
    })
}

pub(super) fn encode_bytes(bytes: &[u8]) -> (Option<String>, String) {
    let utf8 = std::str::from_utf8(bytes).ok().map(str::to_string);
    let b64 = STANDARD.encode(bytes);
    (utf8, b64)
}

pub(super) fn parse_start(raw: &str) -> Result<Option<StartPosition>, String> {
    match raw.trim() {
        "" | "latest" => Ok(None),
        "earliest" => Ok(Some(StartPosition::Earliest)),
        other => other
            .parse::<u64>()
            .map(|offset| Some(StartPosition::Offset(offset)))
            .map_err(|_| format!("{raw:?} must be latest, earliest, or an offset")),
    }
}

/// `GET /api/metrics/stream`: live 1 Hz cluster metrics feed over SSE.
pub(super) async fn metrics_stream(State(state): State<Arc<AppState>>) -> Response {
    let Ok(permit) = Arc::clone(&state.sse_slots).try_acquire_owned() else {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "too many live streams open; close an existing tail, watch, or metrics stream",
        );
    };

    if !state.metrics.has_samples() {
        state
            .metrics
            .scrape_once(&state.settings, state.controlplane_opt())
            .await;
    }

    let (tx, rx) = mpsc::channel(SSE_BUFFER);
    let mut sub = state.metrics.subscribe();
    let initial = state.metrics.snapshot();

    tokio::spawn(async move {
        if let Ok(val) = serde_json::to_value(&initial)
            && !send_event(&tx, "snapshot", val).await
        {
            return;
        }
        loop {
            match sub.recv().await {
                Ok(tick) => {
                    if let Ok(val) = serde_json::to_value(&tick)
                        && !send_event(&tx, "sample", val).await
                    {
                        break;
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => continue,
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    });

    Sse::new(SseStream {
        rx,
        _permit: permit,
    })
    .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
    .into_response()
}

/// `GET /api/bench/stream`: live benchmark runner status and completion feed over SSE.
pub(super) async fn bench_stream(State(state): State<Arc<AppState>>) -> Response {
    let Ok(permit) = Arc::clone(&state.sse_slots).try_acquire_owned() else {
        return json_error(
            StatusCode::TOO_MANY_REQUESTS,
            "too many live streams open; close an existing stream first",
        );
    };

    let (tx, rx) = mpsc::channel(SSE_BUFFER);
    let mut sub = state.bench.subscribe();
    let bench = Arc::clone(&state.bench);

    tokio::spawn(async move {
        if let Ok(val) = serde_json::to_value(bench.snapshot())
            && !send_event(&tx, "state", val).await
        {
            return;
        }
        let mut tick = tokio::time::interval(Duration::from_millis(500));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                ev = sub.recv() => {
                    match ev {
                        Ok(event) => {
                            if let Ok(val) = serde_json::to_value(&event)
                                && !send_event(&tx, event.kind, val).await
                            {
                                break;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                            if let Ok(val) = serde_json::to_value(bench.snapshot())
                                && !send_event(&tx, "state", val).await
                            {
                                break;
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                    }
                }
                _ = tick.tick() => {
                    let snap = bench.snapshot();
                    if let Some(active) = snap.active
                        && let Ok(val) = serde_json::to_value(&active)
                        && !send_event(&tx, "tick", val).await
                    {
                        break;
                    }
                }
            }
        }
    });

    Sse::new(SseStream {
        rx,
        _permit: permit,
    })
    .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
    .into_response()
}

async fn send_event(tx: &mpsc::Sender<Result<Event, Infallible>>, name: &str, data: Value) -> bool {
    let Ok(payload) = serde_json::to_string(&data) else {
        return true;
    };
    let event = Event::default().event(name).data(payload);
    tx.send(Ok(event)).await.is_ok()
}

fn json_error(status: StatusCode, message: &str) -> Response {
    (status, axum::Json(json!({ "error": message }))).into_response()
}
