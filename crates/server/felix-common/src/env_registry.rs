//! Every `FELIX_*` variable this workspace reads, and a check that a set one is
//! actually read.
//!
//! Configuration is the environment variables listed in `KNOWN_VARS` below,
//! which the check script holds to what the code reads. They are individually
//! parsed, so a name nobody reads does not fail — it is simply absent, and
//! the default takes effect. An operator who writes `FELIX_METRICS_BNID` gets a broker
//! listening somewhere they did not ask for, with no error and nothing in the
//! log to explain it.
//!
//! This is the same rule the wire protocol applies to unknown flag bits and the
//! config file now applies to unknown keys: a thing not understood is reported,
//! never ignored.
//!
//! The list is checked against the source by `scripts/check_env_registry.py`,
//! which CI runs — a new variable that is read but not listed fails there
//! rather than becoming a warning nobody can explain.

/// Every `FELIX_*` name any crate in this workspace reads.
///
/// Workspace-wide rather than per-binary on purpose. The failure worth catching
/// is a *typo*, and a name no code anywhere reads is a typo whichever process
/// it was set on. A control-plane variable set on a broker is a deployment
/// question, not a spelling one, and flagging it would train operators to
/// ignore the warning.
pub const KNOWN_VARS: &[&str] = &[
    "FELIX_ACK_ELICITING_THRESHOLD",
    "FELIX_ACK_FREQ_DISABLE",
    "FELIX_ACK_ON_COMMIT",
    "FELIX_ACK_WAIT_TIMEOUT_MS",
    "FELIX_AUTH_TENANT",
    "FELIX_AUTH_TIMEOUT_MS",
    "FELIX_AUTH_TOKEN",
    "FELIX_AUTH_TOKEN_FILE",
    "FELIX_BENCH_EMBED_TS",
    "FELIX_BOOTSTRAP_BIND_ADDR",
    "FELIX_BOOTSTRAP_DEV_TOKENS",
    "FELIX_BOOTSTRAP_ENABLED",
    "FELIX_BOOTSTRAP_TLS_CERT",
    "FELIX_BOOTSTRAP_TLS_CLIENT_CA",
    "FELIX_BOOTSTRAP_TLS_KEY",
    "FELIX_BOOTSTRAP_TOKEN",
    "FELIX_BOOTSTRAP_TOKEN_PREVIOUS",
    "FELIX_BROKERS",
    "FELIX_BROKER_BIN",
    "FELIX_BROKER_CONFIG",
    "FELIX_BROKER_METRICS_BIND",
    "FELIX_BROKER_PUBLISH_CONN_INFLIGHT_BYTES",
    "FELIX_BROKER_PUBLISH_CONN_TOTAL_INFLIGHT_BYTES",
    "FELIX_BROKER_PUBLISH_INFLIGHT_BYTES",
    "FELIX_BROKER_PUBLISH_WINDOW",
    "FELIX_BROKER_PUB_CONN_RECV_WINDOW",
    "FELIX_BROKER_PUB_FLUSH_CONCURRENCY",
    "FELIX_BROKER_PUB_QUEUE_DEPTH",
    "FELIX_BROKER_PUB_STREAM_RECV_WINDOW",
    "FELIX_BROKER_PUB_WORKERS_PER_CONN",
    "FELIX_BROKER_WRAPPER",
    "FELIX_CACHE_BENCH_CONCURRENCY",
    "FELIX_CACHE_BENCH_CONN_STATS",
    "FELIX_CACHE_BENCH_KEYS",
    "FELIX_CACHE_BENCH_OPS",
    "FELIX_CACHE_BENCH_PAYLOADS",
    "FELIX_CACHE_BENCH_SAMPLES",
    "FELIX_CACHE_BENCH_TIMINGS",
    "FELIX_CACHE_BENCH_TTL_MS",
    "FELIX_CACHE_BENCH_VALIDATE_EACH",
    "FELIX_CACHE_BENCH_WARMUP",
    "FELIX_CACHE_CONN_POOL",
    "FELIX_CACHE_CONN_RECV_WINDOW",
    "FELIX_CACHE_SEND_WINDOW",
    "FELIX_CACHE_STREAMS_PER_CONN",
    "FELIX_CACHE_STREAM_RECV_WINDOW",
    "FELIX_CACHE_WATCH_MAX_BYTES",
    "FELIX_CACHE_WATCH_MAX_BYTES_TOTAL",
    "FELIX_CA_FILE",
    "FELIX_CLIENT_ADVERTISE_ADDR",
    "FELIX_CLIENT_CERT_FILE",
    "FELIX_CLIENT_CONFIG",
    "FELIX_CLIENT_KEY_FILE",
    "FELIX_CLIENT_SUB_QUEUE_CAPACITY",
    "FELIX_CLIENT_SUB_QUEUE_POLICY",
    "FELIX_CLI_CONFIG",
    "FELIX_CLOCK_FAULT_FILE",
    "FELIX_CLUSTER_CONN_POOL",
    "FELIX_CLUSTER_STREAMS_PER_CONN",
    "FELIX_CLUSTER_VERBOSE",
    "FELIX_CONNECT_TIMEOUT_MS",
    "FELIX_CONN_STATS_MS",
    "FELIX_CONTEXT",
    "FELIX_CONTROLPLANE_API_UI",
    "FELIX_CONTROLPLANE_API_UI_PATH",
    "FELIX_CONTROLPLANE_BIND",
    "FELIX_CONTROLPLANE_CA",
    "FELIX_CONTROLPLANE_CHANGES_LIMIT",
    "FELIX_CONTROLPLANE_CHANGE_RETENTION_MAX_ROWS",
    "FELIX_CONTROLPLANE_CLIENT_CERT",
    "FELIX_CONTROLPLANE_CLIENT_KEY",
    "FELIX_CONTROLPLANE_CONFIG",
    "FELIX_CONTROLPLANE_METRICS_BIND",
    "FELIX_CONTROLPLANE_OIDC_ALLOWED_ALGORITHMS",
    "FELIX_CONTROLPLANE_OIDC_ALLOW_INSECURE_HTTP",
    "FELIX_CONTROLPLANE_OIDC_ALLOW_PRIVATE_IDP",
    "FELIX_CONTROLPLANE_POSTGRES_URL",
    "FELIX_CONTROLPLANE_STARTUP_WAIT_MS",
    "FELIX_CONTROLPLANE_STORAGE_BACKEND",
    "FELIX_CONTROLPLANE_SYNC_INTERVAL_MS",
    "FELIX_CONTROLPLANE_TLS_CERT",
    "FELIX_CONTROLPLANE_TLS_CLIENT_CA",
    "FELIX_CONTROLPLANE_TLS_CLIENT_CERT_BIND_SUBJECT",
    "FELIX_CONTROLPLANE_TLS_KEY",
    "FELIX_CONTROLPLANE_TOKEN",
    "FELIX_CONTROLPLANE_TOKEN_FILE",
    "FELIX_CONTROLPLANE_URL",
    "FELIX_CONTROL_STREAM_DRAIN_TIMEOUT_MS",
    "FELIX_CORE_SHARDS",
    "FELIX_CP_SYNC_INTERVAL_MS",
    "FELIX_CP_URL",
    "FELIX_DEMO_LOG_CAPACITY",
    "FELIX_DISABLE_TIMINGS",
    "FELIX_DURABLE_FSYNC_INTERVAL_MS",
    "FELIX_DURABLE_FSYNC_MODE",
    "FELIX_DURABLE_INDEX_SPACING_BYTES",
    "FELIX_DURABLE_MAX_OPEN_SEALED_SEGMENTS",
    "FELIX_DURABLE_MAX_OVERSHOOT_PERCENT",
    "FELIX_DURABLE_MAX_RECORDS_PER_READ",
    "FELIX_DURABLE_OFFLOAD_DIR",
    "FELIX_DURABLE_PREALLOCATE",
    "FELIX_DURABLE_REPAIR_CHECKSUM_TAIL",
    "FELIX_DURABLE_RETENTION_BYTES",
    "FELIX_DURABLE_RETENTION_INTERVAL_SECONDS",
    "FELIX_DURABLE_RETENTION_SECONDS",
    "FELIX_DURABLE_ROLLOVER_THRESHOLD_PERCENT",
    "FELIX_DURABLE_SEGMENT_BYTES",
    "FELIX_DURABLE_STORAGE_DIR",
    "FELIX_DURABLE_VERIFY_ALL_ON_OPEN",
    "FELIX_EVENT_BATCH_MAX_BYTES",
    "FELIX_EVENT_BATCH_MAX_DELAY_US",
    "FELIX_EVENT_BATCH_MAX_EVENTS",
    "FELIX_EVENT_CONN_POOL",
    "FELIX_EVENT_CONN_RECV_WINDOW",
    "FELIX_EVENT_ROUTER_MAX_PENDING",
    "FELIX_EVENT_SEND_WINDOW",
    "FELIX_EVENT_STREAM_RECV_WINDOW",
    "FELIX_EXCHANGE_TOKEN_TTL_SECONDS",
    "FELIX_FANOUT_BATCH",
    "FELIX_FINISH_TIMEOUT_MS",
    "FELIX_GROUP_MAX_ATTEMPTS",
    "FELIX_GROUP_MAX_IN_FLIGHT",
    "FELIX_GROUP_MAX_VISIBILITY_MS",
    "FELIX_GROUP_MAX_WAIT_MS",
    "FELIX_GROUP_VISIBILITY_TIMEOUT_MS",
    "FELIX_HISTORY_DURATION_SECS",
    "FELIX_HISTORY_NEMESIS",
    "FELIX_HISTORY_SEED",
    "FELIX_HOP_TRACE",
    "FELIX_INITIAL_CWND",
    "FELIX_INITIAL_MTU",
    "FELIX_INTERNAL_ALLOW_UNAUTHENTICATED",
    "FELIX_INTERNAL_BIND",
    "FELIX_INTERNAL_CONNS_PER_PEER",
    "FELIX_INTERNAL_HANDSHAKE_TIMEOUT_MS",
    "FELIX_INTERNAL_IDLE_TIMEOUT_MS",
    "FELIX_INTERNAL_MAX_INBOUND_CONNECTIONS",
    "FELIX_INTERNAL_MAX_INBOUND_PER_SOURCE",
    "FELIX_INTERNAL_MAX_INFLIGHT",
    "FELIX_INTERNAL_MAX_SERVED_FORWARDS",
    "FELIX_INTERNAL_RECONNECT_BASE_MS",
    "FELIX_INTERNAL_RECONNECT_MAX_MS",
    "FELIX_INTERNAL_REQUEST_TIMEOUT_MS",
    "FELIX_INTERNAL_STREAMS_PER_CONN",
    "FELIX_INTERNAL_TLS_CA",
    "FELIX_INTERNAL_TLS_CERT",
    "FELIX_INTERNAL_TLS_KEY",
    "FELIX_IO_RUNTIME_THREADS",
    "FELIX_KAFKA_ADVERTISE_ADDR",
    "FELIX_KAFKA_ANONYMOUS_TENANT",
    "FELIX_KAFKA_AUTH_TIMEOUT_MS",
    "FELIX_KAFKA_DEFAULT_NAMESPACE",
    "FELIX_KAFKA_LISTEN",
    "FELIX_KAFKA_MAX_CONNECTIONS",
    "FELIX_KAFKA_MAX_CONNECTIONS_PER_IP",
    "FELIX_KAFKA_RECORD_HEADERS",
    "FELIX_KAFKA_TLS",
    "FELIX_KEEPALIVE_MS",
    "FELIX_LATENCY_DEMO_FAST",
    "FELIX_LEASE_TOKEN_KEY_FILE",
    "FELIX_LEASE_TOKEN_MAX_TTL_SECONDS",
    "FELIX_MAX_CLIENT_CONNECTIONS",
    "FELIX_MAX_CONNECTIONS_PER_IP",
    "FELIX_MAX_FRAME_BYTES",
    "FELIX_MAX_IDLE_TIMEOUT_MS",
    "FELIX_MAX_SUBSCRIPTIONS_PER_CONN",
    "FELIX_MAX_SUBSCRIPTIONS_PER_CONN_TOTAL",
    "FELIX_MAX_SUB_WRITER_LANES",
    "FELIX_MAX_UDP_PAYLOAD",
    "FELIX_MQTT_ANONYMOUS_TENANT",
    "FELIX_MQTT_AUTH_TIMEOUT_MS",
    "FELIX_MQTT_CONNECT_RATE",
    "FELIX_MQTT_KEEPALIVE_MAX_SECS",
    "FELIX_MQTT_LISTEN",
    "FELIX_MQTT_MAX_CONNECTIONS",
    "FELIX_MQTT_MAX_CONNECTIONS_PER_IP",
    "FELIX_MQTT_MAX_INFLIGHT",
    "FELIX_MQTT_MAX_PACKET_BYTES",
    "FELIX_MQTT_MAX_READERS",
    "FELIX_MQTT_MAX_SUBSCRIPTIONS",
    "FELIX_MQTT_MAX_TOPIC_BYTES",
    "FELIX_MQTT_MAX_TOPIC_LEVELS",
    "FELIX_MQTT_TLS",
    "FELIX_MQTT_WORKER_THREADS",
    "FELIX_MQTT_WS_ALLOWED_ORIGINS",
    "FELIX_MQTT_WS_LISTEN",
    "FELIX_MQTT_WS_MAX_HEADER_BYTES",
    "FELIX_MQTT_WS_UPGRADE_TIMEOUT_MS",
    "FELIX_MTU_BLACK_HOLE_COOLDOWN_MS",
    "FELIX_MTU_UPPER_BOUND",
    "FELIX_NAMESPACE",
    "FELIX_NODE_ADVERTISE_ADDR",
    "FELIX_NODE_EXPIRY_SWEEP_INTERVAL_MS",
    "FELIX_NODE_EXPIRY_TIMEOUT_MS",
    "FELIX_NODE_HEARTBEAT_INTERVAL_MS",
    "FELIX_NODE_ID",
    "FELIX_NODE_REFRESH_TOKEN",
    "FELIX_NODE_REFRESH_TOKEN_FILE",
    "FELIX_NODE_REGRANT_MARGIN_MS",
    "FELIX_NODE_ROLE",
    "FELIX_NODE_TOKEN",
    "FELIX_NODE_TOKEN_FILE",
    "FELIX_NODE_ZONE",
    "FELIX_OPERATOR_TOKEN_SHA256",
    // Read only by fault-injection builds (felix-replication's
    // `peer/partition.rs`), so a release broker warns that it ignores it.
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    "FELIX_PEER_PARTITION_FILE",
    "FELIX_PLACEMENT_SETTLE_MS",
    "FELIX_PREAUTH_MAX_FRAME_BYTES",
    "FELIX_PREAUTH_MAX_STREAMS_PER_CONN",
    "FELIX_PUBLISH_CHUNK_BYTES",
    "FELIX_PUBLISH_INFLIGHT_BYTES",
    "FELIX_PUBLISH_QUEUE_DEPTH",
    "FELIX_PUBLISH_QUEUE_WAIT_MS",
    "FELIX_PUBLISH_QUORUM_TIMEOUT_MS",
    "FELIX_PUBLISH_SHARDING",
    "FELIX_PUB_CONN_POOL",
    "FELIX_PUB_INGRESS_WAIT",
    "FELIX_PUB_SHARDING",
    "FELIX_PUB_SHARD_STREAMS",
    "FELIX_PUB_STREAMS_PER_CONN",
    "FELIX_PUMP_COLOCATE",
    "FELIX_QUIC_BIND",
    "FELIX_QUIC_LISTENERS",
    "FELIX_QUORUM_READS",
    "FELIX_RAFT_BIND_ADDR",
    "FELIX_RAFT_CLUSTER_ID",
    "FELIX_RAFT_DATA_DIR",
    "FELIX_RAFT_ELECTION_TIMEOUT_MAX_MS",
    "FELIX_RAFT_ELECTION_TIMEOUT_MIN_MS",
    "FELIX_RAFT_FLOOR_REPORT_AFTER_MS",
    "FELIX_RAFT_HEARTBEAT_MS",
    "FELIX_RAFT_INITIAL_CLUSTER_STATE",
    "FELIX_RAFT_INSECURE_PEERS",
    "FELIX_RAFT_LOGS_KEPT_BEHIND_SNAPSHOT",
    "FELIX_RAFT_NODE_ID",
    "FELIX_RAFT_PEERS",
    "FELIX_RAFT_PEER_TOKEN",
    "FELIX_RAFT_PEER_TOKEN_NEXT",
    "FELIX_RAFT_PEER_TOKEN_PREVIOUS",
    "FELIX_RAFT_SNAPSHOT_LOGS_SINCE_LAST",
    "FELIX_RAFT_SNAPSHOT_MAX_BYTES",
    "FELIX_RAFT_TLS_CA",
    "FELIX_RAFT_TLS_CERT",
    "FELIX_RAFT_TLS_KEY",
    "FELIX_RAFT_TLS_REVOKED",
    "FELIX_RAFT_TLS_REVOKED_FILE",
    // Read only by fault-injection builds (felix-replication's
    // `raft/withhold.rs`), like `FELIX_PEER_PARTITION_FILE`.
    #[cfg(any(debug_assertions, test, feature = "fault-injection"))]
    "FELIX_RAFT_WITHHOLD_FILE",
    "FELIX_RAFT_WRITE_TIMEOUT_MS",
    "FELIX_READINESS_CACHE_TTL_MS",
    "FELIX_READINESS_TIMEOUT_MS",
    "FELIX_RECORD_HEADERS",
    "FELIX_RECORD_PUBLISHERS",
    "FELIX_REFRESH_REUSE_GRACE_SECONDS",
    "FELIX_REFRESH_TOKEN_TTL_SECONDS",
    "FELIX_REGION_BRIDGES",
    "FELIX_REGION_ID",
    "FELIX_REPLAY_RING_MAX_BYTES",
    "FELIX_REPLAY_RING_MAX_BYTES_TOTAL",
    "FELIX_SERVER_NAME",
    "FELIX_SERVICE_INSTANCE_ID",
    "FELIX_SHARD_MOVE_HOLD_MAX",
    "FELIX_SHARD_MOVE_HOLD_MS",
    "FELIX_SHARD_RAFT_CACHE_LOG_KEEP",
    "FELIX_SHARD_RAFT_CACHE_SNAPSHOT_EVERY",
    "FELIX_SHARD_RAFT_ELECTIONS_AT_ONCE",
    "FELIX_SHARD_RAFT_LEASE_MS",
    "FELIX_SHARD_RECONCILE_INTERVAL_MS",
    "FELIX_SHARD_RESTORE_AFTER_MS",
    "FELIX_SHUTDOWN_DRAIN_TIMEOUT_MS",
    "FELIX_SHUTDOWN_HANDOFF_TIMEOUT_MS",
    "FELIX_SHUTDOWN_PREDRAIN_MS",
    "FELIX_START_WITHOUT_CONTROLPLANE",
    "FELIX_STORAGE_BOOT_ID_FILE",
    "FELIX_STORAGE_COMPACTION_BYTES_PER_SEC",
    "FELIX_STORAGE_FAULT_FILE",
    "FELIX_STORAGE_IO_URING",
    "FELIX_STORAGE_POWER_LOSS_ROOT",
    "FELIX_SUBSCRIBER_QUEUE_CAPACITY",
    "FELIX_SUBSCRIBER_QUEUE_CAPACITY_MAX",
    "FELIX_SUB_CONNS",
    "FELIX_SUB_DEDICATED_QUEUE_CAPACITY",
    "FELIX_SUB_DEDICATED_THREAD",
    "FELIX_SUB_DELIVERY_SHAPING",
    "FELIX_SUB_EGRESS_CONNS",
    "FELIX_SUB_EGRESS_LANES",
    "FELIX_SUB_EGRESS_MAX_BYTES",
    "FELIX_SUB_FLUSH_MAX_DELAY_US",
    "FELIX_SUB_FLUSH_MAX_ITEMS",
    "FELIX_SUB_LANE_QUEUE_DEPTH",
    "FELIX_SUB_LANE_QUEUE_POLICY",
    "FELIX_SUB_LANE_SHARD",
    "FELIX_SUB_MAX_BYTES_PER_WRITE",
    "FELIX_SUB_QUEUE_BOUND",
    "FELIX_SUB_QUEUE_CAPACITY",
    "FELIX_SUB_QUEUE_MAX_BYTES",
    "FELIX_SUB_QUEUE_MAX_BYTES_TOTAL",
    "FELIX_SUB_QUEUE_MODE",
    "FELIX_SUB_QUEUE_POLICY",
    "FELIX_SUB_SINGLE_WRITER_PER_CONN",
    "FELIX_SUB_STREAMS_PER_CONN",
    "FELIX_SUB_STREAM_MODE",
    "FELIX_SUB_WRITER_LANES",
    "FELIX_TENANT_METRICS_MAX",
    "FELIX_TENANT_PUBLISH_BURST_MS",
    "FELIX_TENANT_PUBLISH_BYTES_PER_SEC",
    "FELIX_TENANT_PUBLISH_MSGS_PER_SEC",
    "FELIX_TENANT_PUBLISH_QUOTAS",
    "FELIX_TEST_BROKER_OUTPUT",
    "FELIX_TEST_CLUSTER_LOG_DIR",
    "FELIX_TEST_FLEET_FEATURES",
    "FELIX_TEST_RAFT_ELECTION_MAX_MS",
    "FELIX_TEST_RAFT_GROUP_THREADS",
    "FELIX_TEST_RAFT_PLACED_PERMITS",
    "FELIX_TEST_RAFT_PLACED_STARTS_PER_SEC",
    "FELIX_TEST_REQUIRE_IO_URING",
    "FELIX_TEST_SHARD_ENGINE",
    "FELIX_TEST_TIMEOUT_SCALE",
    "FELIX_TIMING_SAMPLE_EVERY",
    "FELIX_TLS_CERT",
    "FELIX_TLS_CERT_EXPORT",
    "FELIX_TLS_CLIENT_CA",
    "FELIX_TLS_CLIENT_CERT_BIND_SUBJECT",
    "FELIX_TLS_KEY",
    "FELIX_TLS_REQUIRE_ALPN",
    "FELIX_TLS_REQUIRE_CERT",
    "FELIX_TOKEN",
    "FELIX_UDP_RECV_BUFFER",
    "FELIX_UDP_SEND_BUFFER",
    "FELIX_WORKER_THREADS",
];

/// Variables the hybrid shard engine read, retired with it
/// (`docs/hybrid-retirement.md`). Set, each is reported at start by name and
/// changes nothing, so an old manifest still starts. The one exception is
/// `FELIX_SHARD_ENGINE=hybrid`, which brokers and control planes refuse.
pub const RETIRED_VARS: &[&str] = &[
    "FELIX_ELECTION_DEFER_FOR_MS",
    "FELIX_INTERNAL_ELECTION",
    "FELIX_INTERNAL_FENCE",
    "FELIX_LEADER_SUSPECT_AFTER_MS",
    "FELIX_REPLICATION_REBUILD_BYTES_PER_SEC",
    "FELIX_REPLICATION_REBUILD_MAX_CONCURRENT",
    "FELIX_SHARD_ELECTION_HOLD_MS",
    "FELIX_SHARD_ENGINE",
    "FELIX_SHARD_FENCE_TIMEOUT_MS",
    "FELIX_SHARD_MOVES_MAX_CONCURRENT",
    "FELIX_SHARD_MOVES_MAX_PER_NODE",
    "FELIX_SHARD_MOVE_BYTES_PER_SEC",
    "FELIX_SHARD_MOVE_FENCE_MAX_LAG_RECORDS",
    "FELIX_SHARD_MOVE_TIMEOUT_MS",
    "FELIX_SHARD_PENDING_SET_TIMEOUT_MS",
    "FELIX_SHARD_RESTORE_STALL_MS",
    "FELIX_SHARD_STUCK_LEADER_MS",
    "FELIX_SHARD_SUSPECT_AFTER_MS",
    "FELIX_UNIFIED_FENCE",
];

/// Switches that kept a peer or caller from before the 0.8 baseline working,
/// retired with it (`docs/control-plane.md`, "The 0.8 API baseline"). Set,
/// each is reported at start by name and changes nothing: the secure
/// behaviour it relaxed always applies.
pub const RETIRED_AT_BASELINE: &[&str] = &[
    "FELIX_CONTROLPLANE_ACCEPT_BROKER_AUDIENCE",
    "FELIX_CONTROLPLANE_DELEGATE_UNBOUND_TOKENS",
    "FELIX_CONTROLPLANE_LEGACY_UNSCOPED_GROUPS",
];

/// Known names worth suggesting for `name`, best first.
///
/// Empty when nothing is close enough — suggesting the nearest arbitrary string
/// sends the reader after a setting that has no bearing on what they were doing.
///
/// Two ways of being close, because names get got wrong in two ways.
///
/// A **missing segment** is checked first: a name whose segments appear in
/// order within a known one. `FELIX_METRICS_BIND` reads like the obvious name
/// for the metrics listener and is not one — the broker's is
/// `FELIX_BROKER_METRICS_BIND` and the control plane's is
/// `FELIX_CONTROLPLANE_METRICS_BIND`. Both are returned, because the guess is
/// genuinely ambiguous and picking one would be inventing certainty.
///
/// A **misspelling** is caught by edit distance, budgeted at a third of the
/// name's length. It is checked second and only when the first finds nothing:
/// every segment matching exactly is the stronger signal, and trusting distance
/// first produced actively misleading answers — `FELIX_METRICS_BIND` is inside
/// the budget for `FELIX_QUIC_BIND`, a different listener entirely.
pub fn suggestions(name: &str) -> Vec<&'static str> {
    let wanted: Vec<&str> = name.split('_').collect();
    let by_segment: Vec<&'static str> = KNOWN_VARS
        .iter()
        .filter(|known| is_subsequence(&wanted, &known.split('_').collect::<Vec<_>>()))
        .copied()
        .collect();
    if !by_segment.is_empty() {
        return by_segment;
    }

    let budget = (name.len() / 3).max(1);
    KNOWN_VARS
        .iter()
        .map(|known| (distance(name, known), *known))
        .filter(|(d, _)| *d <= budget)
        .min_by_key(|(d, _)| *d)
        .map(|(_, known)| vec![known])
        .unwrap_or_default()
}

/// `FELIX_*` variables that are set in the environment and read by nothing,
/// each with a suggestion when there is a plausible one.
pub fn unrecognised() -> Vec<(String, Vec<&'static str>)> {
    let mut found: Vec<(String, Vec<&'static str>)> = std::env::vars()
        .map(|(name, _)| name)
        .filter(|name| name.starts_with("FELIX_"))
        .filter(|name| !KNOWN_VARS.contains(&name.as_str()))
        .filter(|name| !RETIRED_VARS.contains(&name.as_str()))
        .filter(|name| !RETIRED_AT_BASELINE.contains(&name.as_str()))
        .map(|name| {
            let suggestions = suggestions(&name);
            (name, suggestions)
        })
        .collect();
    found.sort();
    found
}

/// A line per unrecognised variable, ready to log.
///
/// Returned rather than logged here: this crate stays free of a logging
/// dependency so a library consumer that never runs a process does not pull
/// one in, the same reason `lifecycle` is feature-gated. The binaries log.
pub fn unrecognised_warnings() -> Vec<String> {
    let retired = std::env::vars().filter_map(|(name, _)| {
        let with = if RETIRED_VARS.contains(&name.as_str()) {
            "the hybrid shard engine"
        } else if RETIRED_AT_BASELINE.contains(&name.as_str()) {
            "the 0.8 API baseline"
        } else {
            return None;
        };
        Some(format!(
            "{name} is retired with {with} and has no effect; unset it"
        ))
    });
    let mut found: Vec<String> = retired.collect();
    found.sort();
    found.extend(unrecognised().into_iter().map(
        |(name, suggestions)| match suggestions.as_slice() {
            [] => format!("{name} is set and nothing reads it"),
            [known] => format!(
                "{name} is set and nothing reads it — did you mean {known}? \
                 That setting is using its default"
            ),
            many => format!(
                "{name} is set and nothing reads it — did you mean one of {}? \
                 Those settings are using their defaults",
                many.join(", "),
            ),
        },
    ));
    found
}

/// Levenshtein distance, bounded — only used to suggest a name for a typo.
fn distance(a: &str, b: &str) -> usize {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut current = vec![0usize; b.len() + 1];
    for (i, &ca) in a.iter().enumerate() {
        current[0] = i + 1;
        for (j, &cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            current[j + 1] = (prev[j] + cost).min(prev[j + 1] + 1).min(current[j] + 1);
        }
        std::mem::swap(&mut prev, &mut current);
    }
    prev[b.len()]
}

/// Whether every element of `needle` appears in `haystack`, in order.
fn is_subsequence(needle: &[&str], haystack: &[&str]) -> bool {
    let mut it = haystack.iter();
    needle
        .iter()
        .all(|segment| it.any(|candidate| candidate == segment))
}

#[cfg(test)]
mod tests;
