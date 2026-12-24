//! The Raft group of one a standalone broker runs each durable shard as, for
//! tests that hand-build a broker over durable storage and serve it directly.
//! Production never serves a durable stream without a Raft member.

use std::time::Duration;

use anyhow::Result;
pub(crate) use felix_broker_service::node::StandaloneGroups as Standalone;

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
