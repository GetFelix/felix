//! The Raft group of one a standalone broker runs each durable shard as, for
//! tests that hand-build a broker over durable storage and serve it directly.
//! Production never serves a durable stream without a Raft member.

use std::time::Duration;

use anyhow::Result;
use felix_broker::Broker;
use felix_broker_service::node::{StandaloneEngine, start_standalone_engine};
use felix_broker_service::serving::quic::ClusterContext;
use std::sync::Arc;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

/// The log-backed cache a broker with durable storage keeps under `root`; a
/// Raft broker refuses a cache that has no log.
#[allow(dead_code)] // Not every fixture needs a cache of its own.
pub(crate) fn log_cache(root: &std::path::Path) -> Result<Box<felix_storage::LogCache>> {
    let cache = felix_storage::LogCache::open(
        root.join("caches"),
        felix_storage::log::LogConfig {
            fsync_mode: felix_storage::log::FsyncMode::None,
            preallocate_segments: false,
            ..Default::default()
        },
    )?;
    Ok(Box::new(cache))
}

/// The groups of a broker and what feeds them.
pub(crate) struct Standalone {
    stop: CancellationToken,
    writers: TaskTracker,
    engine: StandaloneEngine,
}

impl Standalone {
    /// Start the groups for `broker`. Call it before anything registers.
    pub(crate) fn start(broker: &Arc<Broker>) -> Result<Self> {
        Self::start_routed(broker, None)
    }

    /// [`Self::start`] for a broker that routes by shard, as a cluster member
    /// does. A bare standalone broker takes every stream as one shard wide.
    #[allow(dead_code)] // Only the multi-shard fixtures.
    pub(crate) fn start_routed(
        broker: &Arc<Broker>,
        serving: Option<Arc<felix_broker_service::shards::routing::IngressRouter>>,
    ) -> Result<Self> {
        // A lone broker has no older peer to hold these back, as the binary
        // starts it.
        broker.allow_raft_follower_reads_when(|| true);
        broker.allow_raft_record_headers_when(|| true);
        broker.allow_raft_conditional_batches_when(|| true);
        let stop = CancellationToken::new();
        let writers = TaskTracker::new();
        let engine = start_standalone_engine(broker, serving, None, &stop, &writers)?;
        Ok(Self {
            stop,
            writers,
            engine,
        })
    }

    /// The cluster context that serves the shards with these groups.
    pub(crate) fn cluster(&self) -> ClusterContext {
        ClusterContext {
            engine: Arc::clone(&self.engine.engine),
            ..Default::default()
        }
    }

    /// Stop the groups and close their logs, so the directory can be opened
    /// again. Call it before `Broker::shutdown_storage`.
    #[allow(dead_code)] // Only the fixtures that restart on a directory.
    pub(crate) async fn shutdown(&self) {
        self.stop.cancel();
        self.writers.close();
        self.writers.wait().await;
        self.engine.shutdown().await;
    }
}

/// Dropping the groups stops what feeds them, so a fixture that ends by
/// aborting its server does not leave them running.
impl Drop for Standalone {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

/// Wait until `probe` succeeds and return what it answered: before the groups
/// lead, the broker refuses operations as retryable, as it does at startup.
#[allow(dead_code)] // Not every fixture needs to wait on a probe.
pub(crate) async fn until<T, F, Fut>(what: &str, wait: Duration, mut probe: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match probe().await {
            Ok(value) => return Ok(value),
            Err(err) if tokio::time::Instant::now() >= deadline => {
                return Err(err.context(format!("{what} never served")));
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
}
