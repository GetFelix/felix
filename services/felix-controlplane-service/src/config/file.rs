//! The YAML config file, and how it overrides the environment.
use std::str::FromStr;

use anyhow::{Context, Result};
use serde::Deserialize;

use super::{
    ApiTlsConfig, BootstrapTlsConfig, ControlPlaneConfig, StorageBackend,
    parse_oidc_allowed_algorithms,
};

/// The settings a config file may override.
///
/// `deny_unknown_fields`, here and on every nested override, because a key
/// nobody reads is a lie: an operator who writes `bind_adrr` gets the default,
/// no error, and an instance listening somewhere they did not ask for. A typo
/// inside a nested block is just as silent, which is why the nested ones carry
/// it too.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ControlPlaneConfigOverride {
    bind_addr: Option<String>,
    tls: Option<ApiTlsConfig>,
    api_ui: Option<String>,
    api_ui_path: Option<String>,
    metrics_bind: Option<String>,
    region_id: Option<String>,
    storage: Option<StorageOverride>,
    shard_engine: Option<String>,
    changes_limit: Option<u64>,
    change_retention_max_rows: Option<i64>,
    oidc_allowed_algorithms: Option<Vec<String>>,
    bootstrap: Option<BootstrapOverride>,
    node_liveness: Option<NodeLivenessOverride>,
    /// Retired with the hybrid: read so an old file still loads, and
    /// reported at start ([`RETIRED_KEYS`]).
    shard_move_fence_max_lag_records: Option<serde::de::IgnoredAny>,
    shard_fence_timeout_ms: Option<serde::de::IgnoredAny>,
    shard_pending_set_timeout_ms: Option<serde::de::IgnoredAny>,
    shard_election_hold_ms: Option<serde::de::IgnoredAny>,
    shard_stuck_leader_ms: Option<serde::de::IgnoredAny>,
    max_concurrent_shard_moves: Option<serde::de::IgnoredAny>,
    max_shard_moves_per_node: Option<serde::de::IgnoredAny>,
    shard_move_timeout_ms: Option<serde::de::IgnoredAny>,
    shard_restore_stall_ms: Option<serde::de::IgnoredAny>,
    shard_restore_after_ms: Option<u64>,
    shutdown_drain_timeout_ms: Option<u64>,
    shutdown_predrain_ms: Option<u64>,
    encryption_root_public_key_file: Option<std::path::PathBuf>,
    stream_limits: Option<StreamLimitsOverride>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamLimitsOverride {
    max_shards_per_stream: Option<u32>,
    max_replication_factor: Option<u32>,
    max_streams_per_tenant: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeLivenessOverride {
    heartbeat_interval_ms: Option<u64>,
    expiry_timeout_ms: Option<u64>,
    regrant_margin_ms: Option<u64>,
    sweep_interval_ms: Option<u64>,
    shard_reconcile_interval_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct StorageOverride {
    backend: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BootstrapOverride {
    enabled: Option<bool>,
    bind_addr: Option<String>,
    token: Option<String>,
    previous_token: Option<String>,
    tls: Option<BootstrapTlsConfig>,
    dev_tokens: Option<bool>,
}

/// Config keys retired with the hybrid, in the order `apply` checks them.
/// The move limits and timeouts paced the hybrid's copies; a Raft group
/// changes its own members.
/// Still read, so a file that sets one loads, and each is reported once.
const RETIRED_KEYS: [&str; 9] = [
    "shard_move_fence_max_lag_records",
    "shard_fence_timeout_ms",
    "shard_pending_set_timeout_ms",
    "shard_election_hold_ms",
    "shard_stuck_leader_ms",
    "max_concurrent_shard_moves",
    "max_shard_moves_per_node",
    "shard_move_timeout_ms",
    "shard_restore_stall_ms",
];

impl ControlPlaneConfig {
    /// Fold a parsed config file over the values already taken from the
    /// environment.
    ///
    /// Separate from the read so the precedence rules are testable without a file on disk.
    pub(super) fn apply(&mut self, override_cfg: ControlPlaneConfigOverride) -> Result<()> {
        let config = self;

        let retired = [
            override_cfg.shard_move_fence_max_lag_records.is_some(),
            override_cfg.shard_fence_timeout_ms.is_some(),
            override_cfg.shard_pending_set_timeout_ms.is_some(),
            override_cfg.shard_election_hold_ms.is_some(),
            override_cfg.shard_stuck_leader_ms.is_some(),
            override_cfg.max_concurrent_shard_moves.is_some(),
            override_cfg.max_shard_moves_per_node.is_some(),
            override_cfg.shard_move_timeout_ms.is_some(),
            override_cfg.shard_restore_stall_ms.is_some(),
        ];
        for (key, set) in RETIRED_KEYS.iter().zip(retired) {
            if set {
                tracing::warn!(
                    key,
                    "config key is retired with the hybrid and has no effect"
                );
            }
        }
        if let Some(value) = override_cfg.bind_addr {
            config.bind_addr = value.parse().with_context(|| "parse bind_addr")?;
        }
        if let Some(value) = override_cfg.metrics_bind {
            config.metrics_bind = value.parse().with_context(|| "parse metrics_bind")?;
        }
        if let Some(value) = override_cfg.region_id {
            config.region_id = value;
        }
        if let Some(value) = override_cfg.encryption_root_public_key_file {
            config.encryption_root_public_key_file = Some(value);
        }
        if let Some(value) = override_cfg.shard_engine {
            super::shard_engine::refuse_retired_shard_engine(&value)?;
        }
        if let Some(value) = override_cfg.changes_limit {
            config.changes_limit = value;
        }
        if let Some(value) = override_cfg.change_retention_max_rows {
            config.change_retention_max_rows = Some(value);
        }
        if let Some(liveness) = override_cfg.node_liveness {
            if let Some(value) = liveness.heartbeat_interval_ms {
                config.node_liveness.heartbeat_interval_ms = value;
            }
            if let Some(value) = liveness.expiry_timeout_ms {
                config.node_liveness.expiry_timeout_ms = value;
            }
            if let Some(value) = liveness.regrant_margin_ms {
                config.node_liveness.regrant_margin_ms = Some(value);
            }
            if let Some(value) = liveness.sweep_interval_ms {
                config.node_liveness.sweep_interval_ms = value;
            }
            if let Some(value) = liveness.shard_reconcile_interval_ms {
                config.node_liveness.shard_reconcile_interval_ms = value;
            }
        }
        if let Some(value) = override_cfg.shard_restore_after_ms {
            config.shard_moves.restore_after_millis = (value > 0).then_some(value);
        }
        if let Some(value) = override_cfg.shutdown_drain_timeout_ms
            && value > 0
        {
            config.shutdown_drain_timeout_ms = value;
        }
        if let Some(value) = override_cfg.shutdown_predrain_ms {
            config.shutdown_predrain_ms = value;
        }
        if let Some(values) = override_cfg.oidc_allowed_algorithms {
            config.oidc_allowed_algorithms = parse_oidc_allowed_algorithms(values)?;
        }
        if let Some(storage_override) = override_cfg.storage
            && let Some(backend) = storage_override.backend
        {
            config.storage = StorageBackend::from_str(&backend)?;
        }
        if let Some(value) = override_cfg.api_ui {
            config.api_ui = value.parse()?;
        }
        if let Some(value) = override_cfg.api_ui_path {
            config.api_ui_path = value.trim().to_string();
        }
        if let Some(mut tls) = override_cfg.tls {
            // Per field: a client CA or binding set in the environment must
            // not vanish because the file names the certificate, or the API
            // would quietly serve without client certificates.
            if let Some(env) = config.api_tls.take() {
                tls.client_ca_path = tls.client_ca_path.or(env.client_ca_path);
                tls.bind_subject |= env.bind_subject;
            }
            config.api_tls = Some(tls);
        }
        if let Some(bootstrap_override) = override_cfg.bootstrap {
            if let Some(enabled) = bootstrap_override.enabled {
                config.bootstrap.enabled = enabled;
            }
            if let Some(value) = bootstrap_override.bind_addr {
                config.bootstrap.bind_addr = value.parse().with_context(|| "parse bind_addr")?;
            }
            if let Some(token) = bootstrap_override.token {
                config.bootstrap.token = Some(token);
            }
            if let Some(token) = bootstrap_override.previous_token {
                config.bootstrap.previous_token = Some(token);
            }
            if let Some(tls) = bootstrap_override.tls {
                config.bootstrap.tls = Some(tls);
            }
            if let Some(dev_tokens) = bootstrap_override.dev_tokens {
                config.bootstrap.dev_tokens = dev_tokens;
            }
        }
        if let Some(limits) = override_cfg.stream_limits {
            if let Some(value) = limits.max_shards_per_stream {
                config.stream_limits.max_shards_per_stream = value;
            }
            if let Some(value) = limits.max_replication_factor {
                config.stream_limits.max_replication_factor = value;
            }
            if let Some(value) = limits.max_streams_per_tenant {
                config.stream_limits.max_streams_per_tenant = value;
            }
        }
        Ok(())
    }
}
