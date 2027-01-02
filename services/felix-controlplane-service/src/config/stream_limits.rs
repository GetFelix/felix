//! Bounds on stream creation requests to prevent unbounded placement and
//! metadata store load (#2948).

use anyhow::{Context, Result, anyhow};

/// Default maximum shards permitted on a single stream.
pub const DEFAULT_MAX_SHARDS_PER_STREAM: u32 = 1024;
/// Default maximum replication factor permitted on a single stream.
pub const DEFAULT_MAX_REPLICATION_FACTOR: u32 = 7;
/// Default maximum number of streams permitted for a single tenant across all
/// namespaces.
pub const DEFAULT_MAX_STREAMS_PER_TENANT: u64 = 10_000;

/// Ceilings enforced by the control-plane stream create APIs (single and batch).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamLimitsConfig {
    pub max_shards_per_stream: u32,
    pub max_replication_factor: u32,
    pub max_streams_per_tenant: u64,
}

impl Default for StreamLimitsConfig {
    fn default() -> Self {
        Self {
            max_shards_per_stream: DEFAULT_MAX_SHARDS_PER_STREAM,
            max_replication_factor: DEFAULT_MAX_REPLICATION_FACTOR,
            max_streams_per_tenant: DEFAULT_MAX_STREAMS_PER_TENANT,
        }
    }
}

impl StreamLimitsConfig {
    /// Reject zero ceilings: a limit must allow at least one shard, replica,
    /// and stream.
    pub fn validate(&self) -> Result<()> {
        if self.max_shards_per_stream == 0 {
            return Err(anyhow!(
                "FELIX_CONTROLPLANE_MAX_SHARDS_PER_STREAM / stream_limits.max_shards_per_stream must be at least 1"
            ));
        }
        if self.max_replication_factor == 0 {
            return Err(anyhow!(
                "FELIX_CONTROLPLANE_MAX_REPLICATION_FACTOR / stream_limits.max_replication_factor must be at least 1"
            ));
        }
        if self.max_streams_per_tenant == 0 {
            return Err(anyhow!(
                "FELIX_CONTROLPLANE_MAX_STREAMS_PER_TENANT / stream_limits.max_streams_per_tenant must be at least 1"
            ));
        }
        Ok(())
    }
}

pub(super) fn stream_limits_from_env() -> Result<StreamLimitsConfig> {
    let mut limits = StreamLimitsConfig::default();
    if let Ok(raw) = std::env::var("FELIX_CONTROLPLANE_MAX_SHARDS_PER_STREAM") {
        limits.max_shards_per_stream = raw
            .parse::<u32>()
            .with_context(|| "parse FELIX_CONTROLPLANE_MAX_SHARDS_PER_STREAM")?;
    }
    if let Ok(raw) = std::env::var("FELIX_CONTROLPLANE_MAX_REPLICATION_FACTOR") {
        limits.max_replication_factor = raw
            .parse::<u32>()
            .with_context(|| "parse FELIX_CONTROLPLANE_MAX_REPLICATION_FACTOR")?;
    }
    if let Ok(raw) = std::env::var("FELIX_CONTROLPLANE_MAX_STREAMS_PER_TENANT") {
        limits.max_streams_per_tenant = raw
            .parse::<u64>()
            .with_context(|| "parse FELIX_CONTROLPLANE_MAX_STREAMS_PER_TENANT")?;
    }
    Ok(limits)
}
