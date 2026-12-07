//! The Raft group of one a standalone broker runs each durable shard as. A
//! durable stream has no other way to be served, so every broker the suite
//! builds over durable storage starts these before anything registers.

use std::sync::Arc;

use anyhow::{Context, Result};
use felix_broker::Broker;
use felix_broker_service::config::BrokerConfig;
use felix_broker_service::node::{StandaloneEngine, start_standalone_engine};
use felix_broker_service::serving::limits::ListenerLimits;
use felix_broker_service::serving::quic::{self, ClusterContext, ConnectionLimit};
use felix_storage::log::{FsyncMode, LogConfig};
use felix_storage::{LogCache, log};
use felix_transport::QuicServer;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// The log-backed cache a Raft broker needs under `root`; it refuses one that
/// keeps no logs.
pub(crate) fn log_cache(root: &std::path::Path) -> Result<Box<LogCache>> {
    let cache = LogCache::open(
        root.join("caches"),
        LogConfig {
            fsync_mode: FsyncMode::None,
            preallocate_segments: false,
            ..log::LogConfig::default()
        },
    )
    .context("open the cache log")?;
    Ok(Box::new(cache))
}

/// The groups of one broker. Dropping it stops what feeds them.
pub(crate) struct Groups {
    stop: CancellationToken,
    writers: TaskTracker,
    engine: StandaloneEngine,
}

impl Groups {
    /// Start the groups for `broker`; call before anything registers.
    pub(crate) fn start(broker: &Arc<Broker>) -> Result<Self> {
        // A lone broker has no older peer to hold these back.
        broker.allow_raft_follower_reads_when(|| true);
        broker.allow_raft_record_headers_when(|| true);
        broker.allow_raft_conditional_batches_when(|| true);
        let stop = CancellationToken::new();
        let writers = TaskTracker::new();
        let engine = start_standalone_engine(broker, None, None, &stop, &writers)?;
        Ok(Self {
            stop,
            writers,
            engine,
        })
    }

    /// Serve `broker` over `server`, with these groups behind its durable
    /// streams.
    pub(crate) fn serve(
        &self,
        server: Arc<QuicServer>,
        broker: Arc<Broker>,
        config: BrokerConfig,
        auth: Arc<felix_broker_service::serving::auth::BrokerAuth>,
    ) -> tokio::task::JoinHandle<Result<()>> {
        let limit = ConnectionLimit::new(config.max_client_connections);
        let limits = ListenerLimits::from_config(&config);
        let cluster = ClusterContext {
            engine: Arc::clone(&self.engine.engine),
            ..Default::default()
        };
        tokio::spawn(quic::serve_with_shutdown(
            server,
            broker,
            config,
            auth,
            self.stop.clone(),
            TaskTracker::new(),
            cluster,
            limit,
            limits,
        ))
    }
}

impl Drop for Groups {
    fn drop(&mut self) {
        self.stop.cancel();
        self.writers.close();
    }
}

/// Wait until the group behind a cache or a stream has a leader. Until then
/// the broker refuses its operations as retryable, as it does at startup, and
/// a check's first call would fail on it.
pub(crate) async fn await_served(
    client: &felix_client::Connection,
    tenant: &str,
    target: Target<'_>,
) -> Result<()> {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let served = match target {
            Target::Cache(cache) => client
                .cache_get(tenant, "default", cache, "warmup")
                .await
                .map(|_| ()),
            Target::Stream(stream) => client
                .read(tenant, "default", stream, 0, 0, None, 1)
                .await
                .map(|_| ()),
        };
        match served {
            Ok(()) => return Ok(()),
            Err(err) if tokio::time::Instant::now() >= deadline => {
                return Err(err.context(format!("{target:?} never served")));
            }
            Err(_) => tokio::time::sleep(std::time::Duration::from_millis(20)).await,
        }
    }
}

/// What [`await_served`] probes.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Target<'a> {
    Cache(&'a str),
    Stream(&'a str),
}

/// [`await_served`] for the suite's cache and `streams`, over a connection of
/// its own.
pub(crate) async fn await_leaders(
    addr: std::net::SocketAddr,
    cert: rustls::pki_types::CertificateDer<'static>,
    auth: &super::fixture::AuthFixture,
    cache: Option<&str>,
    streams: &[&str],
) -> Result<()> {
    let client = felix_client::Connection::connect(
        addr,
        "localhost",
        super::fixture::build_client_config(cert, auth)?,
    )
    .await?;
    let targets = cache
        .map(Target::Cache)
        .into_iter()
        .chain(streams.iter().map(|s| Target::Stream(s)));
    for target in targets {
        await_served(&client, &auth.tenant_id, target).await?;
    }
    Ok(())
}
