//! Test HTTP helpers to avoid hangs:
//! - strict client timeouts and no_proxy to prevent localhost hijacking
//! - readiness polling instead of sleep
//! - graceful shutdown so servers don't linger between tests

pub(crate) mod fake_link;
pub(crate) mod leader;
#[cfg(feature = "raft")]
pub(crate) mod memory_groups;
pub(crate) mod served_engine;

use std::net::SocketAddr;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use reqwest::{Client, Response, redirect::Policy};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

pub(crate) fn build_test_client() -> Result<Client> {
    Client::builder()
        .timeout(Duration::from_secs(1))
        .no_proxy()
        .redirect(Policy::none())
        .build()
        .context("build test http client")
}

pub(crate) async fn wait_for_listen(addr: SocketAddr) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(1);
    loop {
        match tokio::net::TcpStream::connect(addr).await {
            Ok(_) => return Ok(()),
            Err(err) => {
                if Instant::now() >= deadline {
                    return Err(anyhow::anyhow!("server not ready at {addr}: {err}"));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }
}

pub(crate) fn spawn_axum_with_shutdown(
    listener: TcpListener,
    router: axum::Router,
) -> (oneshot::Sender<()>, JoinHandle<()>) {
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let serve = axum::serve(listener, router.into_make_service());
        let _ = serve
            .with_graceful_shutdown(async move {
                let _ = shutdown_rx.await;
            })
            .await;
    });
    (shutdown_tx, handle)
}

#[allow(dead_code)]
pub(crate) async fn get_with_context(client: &Client, url: &str, phase: &str) -> Result<Response> {
    client
        .get(url)
        .send()
        .await
        .with_context(|| format!("{phase} GET {url}"))
}

#[cfg(test)]
mod tests;

/// Write a generation-start record at the tail of a record log, the entry a
/// new Raft term's leader leaves, and return its offset. Nothing tells a
/// stream about it: a caller with a live stream follows with
/// [`generation_start`].
pub(crate) async fn write_generation_start(log: &felix_broker::StreamLog, generation: u64) -> u64 {
    use felix_storage::log::{AppendOnlyLog, AppendRecord, RecordMark};
    let record = AppendRecord {
        payload: bytes::Bytes::copy_from_slice(&generation.to_be_bytes()),
        timestamp_micros: felix_broker::append_time_now(),
        mark: RecordMark::GenerationStart,
        publisher: None,
        headers: None,
    };
    log.disk_log()
        .expect("a record log")
        .append(std::slice::from_ref(&record))
        .await
        .expect("generation start")
        .first_offset
}

/// [`write_generation_start`] on a stream's shard 0, then tell the stream the
/// offset is taken, as replication does for records it writes to the log.
pub(crate) async fn generation_start(
    broker: &felix_broker::Broker,
    tenant: &str,
    namespace: &str,
    stream: &str,
    generation: u64,
) -> u64 {
    let log = broker
        .shard_log(felix_broker::LogKind::Stream, tenant, namespace, stream, 0)
        .await
        .expect("log");
    let offset = write_generation_start(&log, generation).await;
    broker
        .adopt_replicated(tenant, namespace, stream, 0, offset + 1)
        .await
        .expect("adopt");
    offset
}

/// Leave generation-start records at the tail of a stream's log and reopen
/// the broker over the same directory, as a restart does: the new term's
/// entry ends the log and nothing is live yet. `broker` must be the only
/// holder of its storage.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn restart_after_generation_starts(
    broker: std::sync::Arc<felix_broker::Broker>,
    dir: &std::path::Path,
    config: felix_storage::log::LogConfig,
    tenant: &str,
    namespace: &str,
    stream: &str,
    metadata: felix_broker::StreamMetadata,
    generations: &[u64],
) -> std::sync::Arc<felix_broker::Broker> {
    let log = broker
        .shard_log(felix_broker::LogKind::Stream, tenant, namespace, stream, 0)
        .await
        .expect("log");
    for generation in generations {
        write_generation_start(&log, *generation).await;
    }
    drop(log);
    drop(broker);
    let storage = felix_broker::DurableStorage::open(dir, config).expect("reopen storage");
    let broker = felix_broker::Broker::new(felix_storage::EphemeralCache::new().into())
        .with_durable_storage(storage);
    broker.register_tenant(tenant).await.expect("tenant");
    broker
        .register_namespace(tenant, namespace)
        .await
        .expect("namespace");
    broker
        .register_stream(tenant, namespace, stream, metadata)
        .await
        .expect("stream");
    std::sync::Arc::new(broker)
}
