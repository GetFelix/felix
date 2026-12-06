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

/// The groups of a broker and what feeds them.
pub(crate) struct Standalone {
    stop: CancellationToken,
    writers: TaskTracker,
    engine: StandaloneEngine,
}

impl Standalone {
    /// Start the groups for `broker`. Call it before anything registers.
    pub(crate) fn start(broker: &Arc<Broker>) -> Result<Self> {
        let stop = CancellationToken::new();
        let writers = TaskTracker::new();
        let engine = start_standalone_engine(broker, None, &stop, &writers)?;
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
    pub(crate) async fn shutdown(self) {
        self.stop.cancel();
        self.writers.close();
        self.writers.wait().await;
        self.engine.shutdown().await;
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
