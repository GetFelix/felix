//! Environment configuration for the broker's durable storage.
//!
//! A module of its own because the rest of `config` owns transport, batching and
//! queue tuning, and durability is a separate concern with its own failure modes.
//! The one thing they share is the `FELIX_*` naming convention.
//!
//! Durability is opt-in. With `FELIX_DURABLE_STORAGE_DIR` unset the broker runs
//! in memory only, and any stream the control plane marks `durable: true` is
//! rejected at registration rather than silently downgraded to a guarantee the
//! broker cannot keep.

use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use felix_storage::log::{FsyncMode, LogConfig, SealedFileCache};

/// Sealed segments kept open at once across every log the broker opens
/// (`FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS`). A read that misses costs an
/// open and a sparse index load, so catch-up readers walking many shards
/// want room. A slot costs one descriptor and, at the default segment size,
/// up to about 1 MiB of loaded sparse index.
pub(crate) const DEFAULT_MAX_OPEN_SEALED_SEGMENTS: usize = 1024;

/// Durable storage settings resolved from the environment.
#[derive(Debug, Clone)]
pub struct DurableStorageConfig {
    /// Root directory holding one subdirectory per stream shard.
    pub root: PathBuf,
    /// Segment, index and fsync policy passed to every log.
    pub log: LogConfig,
}

impl DurableStorageConfig {
    /// Read the configuration, or `None` when durable storage is not enabled.
    ///
    /// # Errors
    /// When a value does not parse, or when `FELIX_DURABLE_OFFLOAD_DIR` is
    /// set: no log a broker opens offloads.
    pub fn from_env() -> Result<Option<Self>> {
        refuse_offload_dir()?;
        let Some(root) = std::env::var("FELIX_DURABLE_STORAGE_DIR")
            .ok()
            .filter(|value| !value.trim().is_empty())
        else {
            return Ok(None);
        };

        let max_open_sealed_segments = parse_env("FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS")?
            .unwrap_or(DEFAULT_MAX_OPEN_SEALED_SEGMENTS);
        let log = LogConfig {
            segment_size_bytes: parse_env("FELIX_DURABLE_SEGMENT_BYTES")?
                .unwrap_or(LogConfig::default().segment_size_bytes),
            index_spacing_bytes: parse_env("FELIX_DURABLE_INDEX_SPACING_BYTES")?
                .unwrap_or(LogConfig::default().index_spacing_bytes),
            fsync_mode: fsync_mode_from_env()?,
            max_records_per_read: parse_env("FELIX_DURABLE_MAX_RECORDS_PER_READ")?
                .unwrap_or(LogConfig::default().max_records_per_read),
            preallocate_segments: parse_bool_env("FELIX_DURABLE_PREALLOCATE")?
                .unwrap_or(LogConfig::default().preallocate_segments),
            verify_all_on_open: parse_bool_env("FELIX_DURABLE_VERIFY_ALL_ON_OPEN")?
                .unwrap_or(LogConfig::default().verify_all_on_open),
            repair_checksum_tail: parse_bool_env("FELIX_DURABLE_REPAIR_CHECKSUM_TAIL")?
                .unwrap_or(LogConfig::default().repair_checksum_tail),
            // Off by default: rolling segments in the background measured worse
            // than rolling them inline, because a device-level flush does not
            // overlap with concurrent writes. Exposed anyway, since that is a
            // property of the platform's fsync rather than of the design.
            rollover_threshold_percent: parse_env("FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT")?
                .unwrap_or(LogConfig::default().rollover_threshold_percent),
            max_overshoot_percent: parse_env("FELIX_DURABLE_MAX_OVERSHOOT_PERCENT")?
                .unwrap_or(LogConfig::default().max_overshoot_percent),
            // Unset means unbounded growth
            retention_bytes: parse_env("FELIX_DURABLE_RETENTION_BYTES")?,
            retention_age: parse_env::<u64>("FELIX_DURABLE_RETENTION_SECONDS")?
                .map(Duration::from_secs),
            retention_check_interval: parse_env::<u64>("FELIX_DURABLE_RETENTION_INTERVAL_SECONDS")?
                .map(Duration::from_secs)
                .unwrap_or(LogConfig::default().retention_check_interval),
            max_open_sealed_segments,
            // One cache for the stream, cache, counter and group logs: each
            // store clones this config, so they all share it.
            sealed_cache: Some(SealedFileCache::new(max_open_sealed_segments)),
            // Raft logs do not offload; see `refuse_offload_dir`.
            offload: None,
            // Set from the broker's cluster configuration when the stores open.
            retention_hold: LogConfig::default().retention_hold,
            // The broker's own logs are stream, cache and counter logs.
            raft_log: false,
            keys: None,
            // Set when the broker has tenant keys to open shards under.
            keyrings: None,
            // Set per Raft shard as its copy opens.
            tenant: None,
        };
        // Fail at startup rather than at the first durable publish.
        log.validate()
            .map_err(|err| anyhow::anyhow!("invalid durable storage configuration: {err}"))?;

        Ok(Some(Self {
            root: PathBuf::from(root),
            log,
        }))
    }

    /// One-line summary for the startup log.
    pub fn summary(&self) -> String {
        let durability = match self.log.fsync_mode {
            FsyncMode::None => "no fsync (data at risk until the OS flushes)".to_string(),
            FsyncMode::Periodic { interval } => {
                format!("fsync every {}ms", interval.as_millis())
            }
            FsyncMode::OnCommit => "fsync before every acknowledgement".to_string(),
        };
        let retention = match (self.log.retention_bytes, self.log.retention_age) {
            (None, None) => " retention=off (log grows unbounded)".to_string(),
            (bytes, age) => {
                let mut parts = Vec::new();
                if let Some(bytes) = bytes {
                    parts.push(format!("{bytes}B"));
                }
                if let Some(age) = age {
                    parts.push(format!("{}s", age.as_secs()));
                }
                format!(" retention={}", parts.join("/"))
            }
        };
        format!(
            "root={} segment={}B index_spacing={}B {durability}{retention}",
            self.root.display(),
            self.log.segment_size_bytes,
            self.log.index_spacing_bytes,
        )
    }
}

/// Refuse `FELIX_DURABLE_OFFLOAD_DIR`. Every durable shard is a Raft log,
/// which copies nothing, and retention does not wait for a copy. An operator
/// who set it expects an archive, and would find it empty only once the
/// records were gone.
fn refuse_offload_dir() -> Result<()> {
    let set = std::env::var_os("FELIX_DURABLE_OFFLOAD_DIR")
        .is_some_and(|value| !value.to_string_lossy().trim().is_empty());
    if set {
        bail!(
            "FELIX_DURABLE_OFFLOAD_DIR is set, but shards on Raft cannot offload segments yet \
             (https://github.com/GetFelix/felix/issues/2285): nothing would be copied, and \
             retention would delete the only copy of each segment. Unset \
             FELIX_DURABLE_OFFLOAD_DIR to start"
        );
    }
    Ok(())
}

/// `none` | `periodic` | `on_commit`, defaulting to the `LogConfig` default.
///
/// `periodic` reads its interval from `FELIX_DURABLE_FSYNC_INTERVAL_MS`.
fn fsync_mode_from_env() -> Result<FsyncMode> {
    let interval = parse_env::<u64>("FELIX_DURABLE_FSYNC_INTERVAL_MS")?.map(Duration::from_millis);
    let Some(raw) = std::env::var("FELIX_DURABLE_FSYNC_MODE").ok() else {
        // No mode given: keep the default policy but honour an explicit
        // interval, since setting only the interval clearly means "periodic".
        return Ok(match (LogConfig::default().fsync_mode, interval) {
            (FsyncMode::Periodic { .. }, Some(interval)) => FsyncMode::Periodic { interval },
            (mode, _) => mode,
        });
    };

    match raw.trim().to_ascii_lowercase().as_str() {
        "none" | "off" => Ok(FsyncMode::None),
        "on_commit" | "on-commit" | "commit" => Ok(FsyncMode::OnCommit),
        "periodic" => Ok(FsyncMode::Periodic {
            interval: interval.unwrap_or(Duration::from_millis(250)),
        }),
        other => bail!(
            "FELIX_DURABLE_FSYNC_MODE must be one of none, periodic, on_commit (got {other:?})"
        ),
    }
}

fn parse_env<T: std::str::FromStr>(name: &str) -> Result<Option<T>>
where
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Err(_) => Ok(None),
        Ok(raw) if raw.trim().is_empty() => Ok(None),
        Ok(raw) => raw
            .trim()
            .parse::<T>()
            .map(Some)
            .map_err(|err| anyhow::anyhow!("{err}"))
            .with_context(|| format!("parse {name}")),
    }
}

fn parse_bool_env(name: &str) -> Result<Option<bool>> {
    match std::env::var(name) {
        Err(_) => Ok(None),
        Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "" => Ok(None),
            "1" | "true" | "yes" | "on" => Ok(Some(true)),
            "0" | "false" | "no" | "off" => Ok(Some(false)),
            other => bail!("{name} must be a boolean (got {other:?})"),
        },
    }
}

#[cfg(test)]
mod tests;
