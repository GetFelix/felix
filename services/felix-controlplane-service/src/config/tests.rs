use std::env;
use std::fs;

use serial_test::serial;
use tempfile::TempDir;

use super::*;

/// Clears the config environment for the life of the returned guard.
///
/// Restoring matters beyond tidiness: other tests in the process read
/// `FELIX_*` variables, and clearing without restoring would change what they
/// see.
#[must_use]
fn clear_felix_env() -> EnvRestore {
    let mut cleared = Vec::new();
    for (key, value) in env::vars() {
        if key.starts_with("FELIX_") {
            unsafe {
                env::remove_var(&key);
            }
            cleared.push((key, value));
        }
    }
    EnvRestore { cleared }
}

/// Puts back everything [`clear_felix_env`] removed, and anything the test
/// set afterwards is removed for the same reason.
struct EnvRestore {
    cleared: Vec<(String, String)>,
}

impl Drop for EnvRestore {
    fn drop(&mut self) {
        for (key, _) in env::vars() {
            if key.starts_with("FELIX_") {
                unsafe {
                    env::remove_var(&key);
                }
            }
        }
        for (key, value) in &self.cleared {
            unsafe {
                env::set_var(key, value);
            }
        }
    }
}

/// A timeout at or below the interval expires brokers that are heartbeating
/// exactly as configured, which takes the cluster down.
#[test]
fn a_liveness_timeout_must_outlast_the_heartbeat_interval() {
    let too_short = NodeLivenessConfig {
        heartbeat_interval_ms: 5_000,
        expiry_timeout_ms: 5_000,
        regrant_margin_ms: None,
        sweep_interval_ms: 1_000,
        shard_reconcile_interval_ms: 5_000,
    };
    let err = too_short.validate().expect_err("equal should be rejected");
    assert!(err.to_string().contains("must exceed"), "{err}");

    let inverted = NodeLivenessConfig {
        expiry_timeout_ms: 1_000,
        regrant_margin_ms: None,
        ..too_short.clone()
    };
    assert!(inverted.validate().is_err());

    let ok = NodeLivenessConfig {
        expiry_timeout_ms: 5_001,
        regrant_margin_ms: None,
        ..too_short
    };
    assert!(ok.validate().is_ok());
}

/// The control plane's regrant margin is half of the safety interval the
/// model checks; below a quarter of the timeout it finds two leaders.
#[test]
fn the_regrant_margin_defaults_to_a_quarter_and_cannot_go_below_it() {
    let defaults = NodeLivenessConfig::default();
    assert_eq!(defaults.regrant_margin_ms(), defaults.expiry_timeout_ms / 4);
    assert_eq!(
        defaults.silence_before_down_ms(),
        defaults.expiry_timeout_ms + defaults.expiry_timeout_ms / 4
    );

    let thin = NodeLivenessConfig {
        regrant_margin_ms: Some(defaults.expiry_timeout_ms / 4 - 1),
        ..NodeLivenessConfig::default()
    };
    let err = thin
        .validate()
        .expect_err("a thin margin should be rejected");
    assert!(err.to_string().contains("regrant_margin_ms"), "{err}");

    let wide = NodeLivenessConfig {
        regrant_margin_ms: Some(defaults.expiry_timeout_ms),
        ..NodeLivenessConfig::default()
    };
    assert!(wide.validate().is_ok());
}

#[test]
fn zero_liveness_intervals_are_rejected() {
    for zeroed in [
        NodeLivenessConfig {
            heartbeat_interval_ms: 0,
            ..NodeLivenessConfig::default()
        },
        NodeLivenessConfig {
            sweep_interval_ms: 0,
            ..NodeLivenessConfig::default()
        },
        NodeLivenessConfig {
            shard_reconcile_interval_ms: 0,
            ..NodeLivenessConfig::default()
        },
    ] {
        assert!(zeroed.validate().is_err(), "{zeroed:?} should be rejected");
    }
}

#[test]
fn the_default_liveness_config_is_valid() {
    assert!(NodeLivenessConfig::default().validate().is_ok());
}

/// An unparsable or zero value falls back to the default rather than
/// disabling the timer.
#[serial]
#[test]
fn bad_liveness_env_values_fall_back_to_defaults() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_NODE_HEARTBEAT_INTERVAL_MS", "not-a-number");
        env::set_var("FELIX_NODE_EXPIRY_SWEEP_INTERVAL_MS", "0");
        env::set_var("FELIX_NODE_EXPIRY_TIMEOUT_MS", "30000");
    }

    let config = ControlPlaneConfig::from_env().expect("config");
    assert_eq!(
        config.node_liveness.heartbeat_interval_ms,
        DEFAULT_NODE_HEARTBEAT_INTERVAL_MS
    );
    assert_eq!(
        config.node_liveness.sweep_interval_ms,
        DEFAULT_NODE_EXPIRY_SWEEP_INTERVAL_MS
    );
    assert_eq!(config.node_liveness.expiry_timeout_ms, 30_000);
}

/// A config whose liveness timings cannot work must fail at startup, not
/// after it has taken the cluster down.
#[serial]
#[test]
fn an_unworkable_liveness_config_fails_startup() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_NODE_HEARTBEAT_INTERVAL_MS", "10000");
        env::set_var("FELIX_NODE_EXPIRY_TIMEOUT_MS", "5000");
    }

    let err = ControlPlaneConfig::from_env().expect_err("should fail");
    assert!(err.to_string().contains("must exceed"), "{err}");
}

#[serial]
#[test]
fn api_tls_is_both_paths_or_neither() {
    let _env = clear_felix_env();
    assert!(
        ControlPlaneConfig::from_env()
            .expect("none")
            .api_tls
            .is_none()
    );

    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_CERT", "/etc/felix/api/tls.crt");
    }
    let err = ControlPlaneConfig::from_env().expect_err("cert without key");
    assert!(
        err.to_string().contains("FELIX_CONTROLPLANE_TLS_KEY"),
        "{err}"
    );

    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_KEY", "/etc/felix/api/tls.key");
    }
    let tls = ControlPlaneConfig::from_env()
        .expect("both")
        .api_tls
        .expect("api tls");
    assert_eq!(tls.cert_path, "/etc/felix/api/tls.crt");
    assert_eq!(tls.key_path, "/etc/felix/api/tls.key");
}

/// **A key without its certificate names the certificate as missing.**
#[serial]
#[test]
fn api_tls_key_without_a_cert_names_the_cert() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_KEY", "/etc/felix/api/tls.key");
    }
    let err = ControlPlaneConfig::from_env().expect_err("key without cert");
    assert!(
        err.to_string()
            .contains("FELIX_CONTROLPLANE_TLS_CERT is not set"),
        "{err}"
    );
}

/// **Client certificates need a TLS listener and a token binding needs client
/// certificates**: each half-configuration is refused rather than read as a
/// control that checks nothing.
#[serial]
#[test]
fn api_client_certs_need_tls_and_binding_needs_client_certs() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_CLIENT_CA", "/etc/felix/api/ca.crt");
    }
    let err = ControlPlaneConfig::from_env().expect_err("ca without tls");
    assert!(
        err.to_string()
            .contains("client certificates can only be verified"),
        "{err}"
    );

    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_CLIENT_CERT_BIND_SUBJECT", "true");
    }
    let err = ControlPlaneConfig::from_env().expect_err("bind without anything");
    assert!(
        err.to_string()
            .contains("clients present no certificate to bind"),
        "{err}"
    );

    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_CERT", "/etc/felix/api/tls.crt");
        env::set_var("FELIX_CONTROLPLANE_TLS_KEY", "/etc/felix/api/tls.key");
    }
    let err = ControlPlaneConfig::from_env().expect_err("bind without a ca");
    assert!(
        err.to_string()
            .contains("without FELIX_CONTROLPLANE_TLS_CLIENT_CA"),
        "{err}"
    );

    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_CLIENT_CA", "/etc/felix/api/ca.crt");
    }
    let tls = ControlPlaneConfig::from_env()
        .expect("complete")
        .api_tls
        .expect("api tls");
    assert_eq!(tls.client_ca_path.as_deref(), Some("/etc/felix/api/ca.crt"));
    assert!(tls.bind_subject);
}

/// **The binding switch takes booleans and refuses anything else.**
#[serial]
#[test]
fn api_bind_subject_refuses_a_value_that_is_not_a_boolean() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_CLIENT_CERT_BIND_SUBJECT", "strict");
    }
    let err = ControlPlaneConfig::from_env().expect_err("not a boolean");
    assert!(err.to_string().contains("\"strict\""), "{err}");

    unsafe {
        env::set_var("FELIX_CONTROLPLANE_TLS_CLIENT_CERT_BIND_SUBJECT", "no");
    }
    assert!(
        ControlPlaneConfig::from_env()
            .expect("off")
            .api_tls
            .is_none(),
        "binding off with nothing else set is plain HTTP"
    );
}

#[serial]
#[test]
fn api_ui_is_off_unless_asked_for_and_rejects_unknown_values() {
    let _env = clear_felix_env();
    let config = ControlPlaneConfig::from_env().expect("defaults");
    assert_eq!(config.api_ui, ApiUi::Off);
    assert_eq!(config.api_ui_path, "/api");

    unsafe {
        env::set_var("FELIX_CONTROLPLANE_API_UI", "Scalar");
        env::set_var("FELIX_CONTROLPLANE_API_UI_PATH", "/reference");
    }
    let config = ControlPlaneConfig::from_env().expect("scalar");
    assert_eq!(config.api_ui, ApiUi::Scalar);
    assert_eq!(config.api_ui_path, "/reference");

    unsafe {
        env::set_var("FELIX_CONTROLPLANE_API_UI", "scaler");
    }
    let err = ControlPlaneConfig::from_env().expect_err("typo");
    assert!(err.to_string().contains("off, scalar"), "{err}");

    // Empty is unset: templated deployments pass `${VAR:-}`.
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_API_UI", "");
    }
    assert_eq!(
        ControlPlaneConfig::from_env().expect("empty").api_ui,
        ApiUi::Off
    );
}

#[serial]
#[test]
fn api_ui_path_must_not_shadow_the_api() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_API_UI", "scalar");
    }
    for bad in [
        "api",
        "/",
        "/api/",
        "/v1",
        "/v1/docs",
        "/a b",
        "/internal/x",
    ] {
        unsafe {
            env::set_var("FELIX_CONTROLPLANE_API_UI_PATH", bad);
        }
        assert!(
            ControlPlaneConfig::from_env().is_err(),
            "{bad} was accepted"
        );
    }
    // A bad path is only a problem when the page is on.
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_API_UI", "off");
        env::set_var("FELIX_CONTROLPLANE_API_UI_PATH", "api");
    }
    ControlPlaneConfig::from_env().expect("off ignores the path");
}

#[serial]
#[test]
fn the_shard_engine_is_raft_and_the_hybrid_is_refused() {
    let _env = clear_felix_env();
    ControlPlaneConfig::from_env().expect("from_env");

    unsafe {
        env::set_var("FELIX_SHARD_ENGINE", " Raft ");
    }
    ControlPlaneConfig::from_env().expect("raft is accepted");

    // The hybrid is gone: asked for, the control plane does not start.
    unsafe {
        env::set_var("FELIX_SHARD_ENGINE", "hybrid");
    }
    let err = ControlPlaneConfig::from_env().expect_err("hybrid");
    assert!(
        err.to_string()
            .contains("FELIX_SHARD_ENGINE=hybrid is refused"),
        "{err}"
    );

    unsafe {
        env::set_var("FELIX_SHARD_ENGINE", "paxos");
    }
    let err = ControlPlaneConfig::from_env().expect_err("unknown engine");
    assert!(err.to_string().contains("FELIX_SHARD_ENGINE"), "{err}");
}

#[serial]
#[test]
fn from_env_uses_defaults() {
    let _env = clear_felix_env();
    let config = ControlPlaneConfig::from_env().expect("from_env");
    assert_eq!(config.bind_addr.to_string(), "0.0.0.0:8443");
    assert_eq!(config.metrics_bind.to_string(), "0.0.0.0:8080");
    assert_eq!(config.region_id, "local");
    assert_eq!(config.changes_limit, DEFAULT_CHANGES_LIMIT);
    assert_eq!(
        config.oidc_allowed_algorithms,
        vec![Algorithm::ES256, Algorithm::RS256]
    );
    assert!(matches!(config.storage, StorageBackend::Memory));
    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_respects_env_vars() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_BIND", "127.0.0.1:9443");
        env::set_var("FELIX_CONTROLPLANE_METRICS_BIND", "127.0.0.1:9090");
        env::set_var("FELIX_REGION_ID", "us-west-2");
        env::set_var("FELIX_CONTROLPLANE_CHANGES_LIMIT", "5000");
        env::set_var("FELIX_ENCRYPTION_ROOT_PUBLIC_KEY_FILE", "/keys/root.pub");
        env::set_var(
            "FELIX_CONTROLPLANE_OIDC_ALLOWED_ALGORITHMS",
            "ES256,RS256,PS256,RS256",
        );
    }

    let config = ControlPlaneConfig::from_env().expect("from_env");
    assert_eq!(config.bind_addr.to_string(), "127.0.0.1:9443");
    assert_eq!(config.metrics_bind.to_string(), "127.0.0.1:9090");
    assert_eq!(config.region_id, "us-west-2");
    assert_eq!(config.changes_limit, 5000);
    assert_eq!(
        config.encryption_root_public_key_file.as_deref(),
        Some(std::path::Path::new("/keys/root.pub"))
    );
    assert_eq!(
        config.oidc_allowed_algorithms,
        vec![Algorithm::ES256, Algorithm::RS256, Algorithm::PS256]
    );

    let _env = clear_felix_env();
}

/// The minimum a Raft member needs besides its peer credentials.
fn set_raft_basics() {
    unsafe {
        env::set_var("FELIX_RAFT_NODE_ID", "1");
        env::set_var("FELIX_RAFT_DATA_DIR", "/tmp/felix-raft-config-test");
        env::set_var("FELIX_RAFT_PEERS", "1=127.0.0.1:9444");
        env::set_var("FELIX_RAFT_BIND_ADDR", "127.0.0.1:9444");
        env::set_var("FELIX_RAFT_CLUSTER_ID", "test-cluster");
    }
}

const PEER_TOKEN: &str = "0123456789abcdef0123456789abcdef";

#[serial]
#[test]
fn raft_refuses_to_start_without_a_peer_token() {
    let _env = clear_felix_env();
    set_raft_basics();
    let err = ControlPlaneConfig::from_env().expect_err("no peer token");
    assert!(err.to_string().contains("FELIX_RAFT_PEER_TOKEN"), "{err}");

    unsafe { env::set_var("FELIX_RAFT_PEER_TOKEN", "short") };
    let err = ControlPlaneConfig::from_env().expect_err("short peer token");
    assert!(err.to_string().contains("at least"), "{err}");

    unsafe { env::set_var("FELIX_RAFT_PEER_TOKEN", PEER_TOKEN) };
    let config = ControlPlaneConfig::from_env().expect("token set");
    let raft = config.raft.expect("raft config");
    assert_eq!(raft.security.token.as_deref(), Some(PEER_TOKEN));
    assert_eq!(raft.peer_bind_addr.to_string(), "127.0.0.1:9444");
    assert_eq!(
        raft.initial_cluster_state,
        crate::raft::InitialClusterState::Existing,
        "an empty member must not form a group unless told to"
    );
    assert!(
        !format!("{:?}", raft.security).contains(PEER_TOKEN),
        "the peer token must not reach Debug output"
    );
}

const NEXT_PEER_TOKEN: &str = "fedcba9876543210fedcba9876543210";

#[serial]
#[test]
fn raft_rotation_tokens_are_read_checked_and_redacted() {
    let _env = clear_felix_env();
    set_raft_basics();
    unsafe {
        env::set_var("FELIX_RAFT_PEER_TOKEN", PEER_TOKEN);
        env::set_var("FELIX_RAFT_PEER_TOKEN_NEXT", NEXT_PEER_TOKEN);
    }
    let raft = ControlPlaneConfig::from_env()
        .expect("next token")
        .raft
        .expect("raft config");
    assert_eq!(raft.security.next_token.as_deref(), Some(NEXT_PEER_TOKEN));
    assert!(
        !format!("{:?}", raft.security).contains(NEXT_PEER_TOKEN),
        "a rotation token must not reach Debug output"
    );

    unsafe { env::set_var("FELIX_RAFT_PEER_TOKEN_PREVIOUS", "short") };
    let err = ControlPlaneConfig::from_env().expect_err("short previous token");
    assert!(
        err.to_string().contains("FELIX_RAFT_PEER_TOKEN_PREVIOUS"),
        "{err}"
    );

    unsafe {
        env::remove_var("FELIX_RAFT_PEER_TOKEN");
        env::set_var("FELIX_RAFT_INSECURE_PEERS", "true");
    }
    let err = ControlPlaneConfig::from_env().expect_err("rotation token without a current one");
    assert!(
        err.to_string().contains("without FELIX_RAFT_PEER_TOKEN"),
        "{err}"
    );
}

#[serial]
#[test]
fn raft_runs_without_a_peer_token_only_when_told_to() {
    let _env = clear_felix_env();
    set_raft_basics();
    unsafe { env::set_var("FELIX_RAFT_INSECURE_PEERS", "true") };
    let config = ControlPlaneConfig::from_env().expect("explicit opt-out");
    assert!(config.raft.expect("raft config").security.token.is_none());
}

#[serial]
#[test]
fn raft_needs_a_cluster_id_and_its_own_listener() {
    let _env = clear_felix_env();
    set_raft_basics();
    unsafe {
        env::set_var("FELIX_RAFT_PEER_TOKEN", PEER_TOKEN);
        env::remove_var("FELIX_RAFT_CLUSTER_ID");
    }
    let err = ControlPlaneConfig::from_env().expect_err("no cluster id");
    assert!(err.to_string().contains("FELIX_RAFT_CLUSTER_ID"), "{err}");

    unsafe {
        env::set_var("FELIX_RAFT_CLUSTER_ID", "test-cluster");
        env::remove_var("FELIX_RAFT_BIND_ADDR");
    }
    let err = ControlPlaneConfig::from_env().expect_err("no peer listener");
    assert!(err.to_string().contains("FELIX_RAFT_BIND_ADDR"), "{err}");
}

/// One address under two ids would answer `standing` for both, and a first
/// start would form without the member the second id stands for.
#[serial]
#[test]
fn raft_peers_sharing_an_address_are_refused() {
    let _env = clear_felix_env();
    set_raft_basics();
    unsafe { env::set_var("FELIX_RAFT_PEER_TOKEN", PEER_TOKEN) };
    for peers in [
        "1=cp-0:9444,2=cp-1:9444,3=cp-1:9444",
        // This member's own address under another id.
        "1=cp-0:9444,2=cp-1:9444,3=CP-0:9444",
    ] {
        unsafe { env::set_var("FELIX_RAFT_PEERS", peers) };
        let err = ControlPlaneConfig::from_env().expect_err("a shared address");
        assert!(err.to_string().contains("the same address"), "{err}");
    }
    unsafe { env::set_var("FELIX_RAFT_PEERS", "1=cp-0:9444,2=cp-1:9444,3=cp-2:9444") };
    ControlPlaneConfig::from_env().expect("distinct addresses");
}

#[serial]
#[test]
fn raft_initial_cluster_state_and_peer_tls_parse_strictly() {
    let _env = clear_felix_env();
    set_raft_basics();
    unsafe {
        env::set_var("FELIX_RAFT_PEER_TOKEN", PEER_TOKEN);
        env::set_var("FELIX_RAFT_INITIAL_CLUSTER_STATE", "new");
    }
    let config = ControlPlaneConfig::from_env().expect("new");
    assert_eq!(
        config.raft.expect("raft").initial_cluster_state,
        crate::raft::InitialClusterState::New
    );

    unsafe { env::set_var("FELIX_RAFT_INITIAL_CLUSTER_STATE", "bootstrap") };
    let err = ControlPlaneConfig::from_env().expect_err("unknown state");
    assert!(err.to_string().contains("'new' or 'existing'"), "{err}");

    unsafe {
        env::remove_var("FELIX_RAFT_INITIAL_CLUSTER_STATE");
        env::set_var("FELIX_RAFT_TLS_CERT", "/etc/felix/raft.crt");
    }
    let err = ControlPlaneConfig::from_env().expect_err("partial TLS");
    assert!(err.to_string().contains("FELIX_RAFT_TLS_CA"), "{err}");
}

/// Move pacing from the environment. Zero means "no limit" for the per-node
/// cap, "never" for the timeout, and no wait for the settle window, and a
/// move limit of zero holds every move.
#[serial]
#[test]
fn shard_move_pacing_comes_from_the_environment() {
    let _env = clear_felix_env();
    let defaults = ControlPlaneConfig::from_env()
        .expect("from_env")
        .shard_moves;
    assert_eq!(defaults, crate::cluster::placement::MovePolicy::default());

    unsafe {
        env::set_var("FELIX_PLACEMENT_SETTLE_MS", "0");
    }
    let config = ControlPlaneConfig::from_env()
        .expect("from_env")
        .shard_moves;
    assert_eq!(config.settle_millis, None);

    unsafe {
        env::set_var("FELIX_PLACEMENT_SETTLE_MS", "2500");
    }
    let config = ControlPlaneConfig::from_env()
        .expect("from_env")
        .shard_moves;
    assert_eq!(config.settle_millis, Some(2_500));
    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_rejects_invalid_socket_addr() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_BIND", "not-a-valid-address");
    }
    let result = ControlPlaneConfig::from_env();
    assert!(result.is_err());
    let _env = clear_felix_env();
}

/// A leftover Postgres setting must stop startup, not fall back to an empty
/// in-memory store.
#[serial]
#[test]
fn from_env_refuses_the_removed_postgres_settings() {
    for (key, value) in [
        (
            "FELIX_CONTROLPLANE_POSTGRES_URL",
            "postgres://localhost/test",
        ),
        ("FELIX_CONTROLPLANE_STORAGE_BACKEND", "postgres"),
    ] {
        let _env = clear_felix_env();
        unsafe {
            env::set_var(key, value);
        }
        let err = ControlPlaneConfig::from_env().expect_err(key);
        assert!(err.to_string().contains("Postgres"), "{key}: {err}");
    }
}

#[serial]
#[test]
fn from_env_or_yaml_no_file_uses_defaults() {
    let _env = clear_felix_env();
    let config = ControlPlaneConfig::from_env_or_yaml().expect("from_env_or_yaml");
    assert_eq!(config.bind_addr.to_string(), "0.0.0.0:8443");
    assert_eq!(config.region_id, "local");
    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_or_yaml_file_not_found_fails() {
    let _env = clear_felix_env();
    let tmpdir = TempDir::new().unwrap();
    let nonexistent = tmpdir.path().join("nonexistent.yml");
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_CONFIG", nonexistent.to_str().unwrap());
    }
    let result = ControlPlaneConfig::from_env_or_yaml();
    assert!(result.is_err());
    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_or_yaml_overrides_with_valid_yaml() {
    let _env = clear_felix_env();
    let tmpdir = TempDir::new().unwrap();
    let config_path = tmpdir.path().join("config.yml");
    fs::write(
        &config_path,
        r#"
bind_addr: "127.0.0.1:7443"
metrics_bind: "127.0.0.1:7070"
region_id: "eu-central-1"
changes_limit: 2000
oidc_allowed_algorithms: ["ES256", "RS384", "PS512"]
encryption_root_public_key_file: "/etc/felix/root.pub"
storage:
  backend: "memory"
"#,
    )
    .unwrap();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_CONFIG", config_path.to_str().unwrap());
    }

    let config = ControlPlaneConfig::from_env_or_yaml().expect("from_env_or_yaml");
    assert_eq!(config.bind_addr.to_string(), "127.0.0.1:7443");
    assert_eq!(config.metrics_bind.to_string(), "127.0.0.1:7070");
    assert_eq!(config.region_id, "eu-central-1");
    assert_eq!(config.changes_limit, 2000);
    assert_eq!(
        config.encryption_root_public_key_file.as_deref(),
        Some(std::path::Path::new("/etc/felix/root.pub"))
    );
    assert_eq!(
        config.oidc_allowed_algorithms,
        vec![Algorithm::ES256, Algorithm::RS384, Algorithm::PS512]
    );

    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_or_yaml_invalid_yaml_fails() {
    let _env = clear_felix_env();
    let tmpdir = TempDir::new().unwrap();
    let config_path = tmpdir.path().join("bad.yml");
    fs::write(&config_path, "this is not: valid: yaml:").unwrap();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_CONFIG", config_path.to_str().unwrap());
    }

    let result = ControlPlaneConfig::from_env_or_yaml();
    assert!(result.is_err());

    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_or_yaml_invalid_socket_in_yaml_fails() {
    let _env = clear_felix_env();
    let tmpdir = TempDir::new().unwrap();
    let config_path = tmpdir.path().join("config.yml");
    fs::write(&config_path, "bind_addr: \"not-a-socket\"").unwrap();
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_CONFIG", config_path.to_str().unwrap());
    }

    let result = ControlPlaneConfig::from_env_or_yaml();
    assert!(result.is_err());

    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_reads_region_bridges() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_REGION_BRIDGES", "eu>us");
    }
    let regions = ControlPlaneConfig::from_env()
        .expect("from_env")
        .shard_moves
        .regions;
    assert!(regions.can_route(&"eu".to_string(), &"us".to_string()));
    assert!(!regions.can_route(&"us".to_string(), &"eu".to_string()));

    unsafe {
        env::set_var("FELIX_REGION_BRIDGES", "eu-us");
    }
    assert!(ControlPlaneConfig::from_env().is_err());
    let _env = clear_felix_env();
}

#[serial]
#[test]
fn from_env_rejects_invalid_oidc_algorithm() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var(
            "FELIX_CONTROLPLANE_OIDC_ALLOWED_ALGORITHMS",
            "ES256,INVALID",
        );
    }
    let result = ControlPlaneConfig::from_env();
    assert!(result.is_err());
    let _env = clear_felix_env();
}

/// The YAML config file, folded over what the environment already gave.
///
/// Driven through `apply` so the precedence table is one test rather than
/// one per key: an override that parses but is never assigned is invisible
/// until an operator sets it and nothing happens.
mod yaml_overrides {
    use super::*;

    fn parse(yaml: &str) -> ControlPlaneConfigOverride {
        felix_common::yaml::from_str(yaml).expect("parse the override")
    }

    /// A base taken from an empty environment, which is what a config file
    /// is folded over in production.
    fn base() -> (ControlPlaneConfig, EnvRestore) {
        let restore = clear_felix_env();
        (ControlPlaneConfig::from_env().expect("config"), restore)
    }

    /// A file `tls` block naming only the certificate keeps the client CA
    /// and binding the environment set.
    #[serial]
    #[test]
    fn a_file_tls_block_keeps_the_environment_client_ca() {
        let _restore = clear_felix_env();
        unsafe {
            env::set_var("FELIX_CONTROLPLANE_TLS_CERT", "/env/tls.crt");
            env::set_var("FELIX_CONTROLPLANE_TLS_KEY", "/env/tls.key");
            env::set_var("FELIX_CONTROLPLANE_TLS_CLIENT_CA", "/env/clients.pem");
            env::set_var("FELIX_CONTROLPLANE_TLS_CLIENT_CERT_BIND_SUBJECT", "true");
        }
        let mut config = ControlPlaneConfig::from_env().expect("config");
        config
            .apply(parse(
                "tls:\n  cert_path: /file/tls.crt\n  key_path: /file/tls.key\n",
            ))
            .expect("apply");
        let tls = config.api_tls.expect("api tls");
        assert_eq!(tls.cert_path, "/file/tls.crt");
        assert_eq!(tls.client_ca_path.as_deref(), Some("/env/clients.pem"));
        assert!(tls.bind_subject);
    }

    /// **Every key in the file has to reach the config**, nested ones
    /// included — the liveness and bootstrap blocks are the settings an
    /// operator is most likely to tune, and a dropped assignment there
    /// looks like a broker that never expires.
    #[serial]
    #[test]
    fn every_key_in_the_file_reaches_the_config() {
        let (mut config, _restore) = base();
        config
            .apply(parse(
                r#"
bind_addr: "127.0.0.1:9443"
tls:
  cert_path: "/etc/felix/api/tls.crt"
  key_path: "/etc/felix/api/tls.key"
metrics_bind: "127.0.0.1:9444"
region_id: "eu-west-1"
changes_limit: 4096
change_retention_max_rows: 100000
shutdown_drain_timeout_ms: 12000
max_concurrent_shard_moves: 3
max_shard_moves_per_node: 2
shard_move_timeout_ms: 60000
shard_restore_after_ms: 90000
shard_restore_stall_ms: 45000
oidc_allowed_algorithms: ["ES256", "RS256"]
node_liveness:
  heartbeat_interval_ms: 1100
  expiry_timeout_ms: 4400
  sweep_interval_ms: 2200
  shard_reconcile_interval_ms: 3300
bootstrap:
  enabled: true
  bind_addr: "127.0.0.1:9445"
  token: "a-bootstrap-token"
"#,
            ))
            .expect("apply");

        assert_eq!(config.bind_addr, "127.0.0.1:9443".parse().unwrap());
        assert_eq!(
            config.api_tls.as_ref().map(|tls| tls.key_path.as_str()),
            Some("/etc/felix/api/tls.key")
        );
        assert_eq!(config.metrics_bind, "127.0.0.1:9444".parse().unwrap());
        assert_eq!(config.region_id, "eu-west-1");
        assert_eq!(config.changes_limit, 4096);
        assert_eq!(config.change_retention_max_rows, Some(100000));
        assert_eq!(config.shutdown_drain_timeout_ms, 12000);
        assert_eq!(config.oidc_allowed_algorithms.len(), 2);
        assert_eq!(config.node_liveness.heartbeat_interval_ms, 1100);
        assert_eq!(config.node_liveness.expiry_timeout_ms, 4400);
        assert_eq!(config.node_liveness.sweep_interval_ms, 2200);
        assert_eq!(config.node_liveness.shard_reconcile_interval_ms, 3300);
        assert!(config.bootstrap.enabled);
        assert_eq!(
            config.bootstrap.bind_addr,
            "127.0.0.1:9445".parse().unwrap()
        );
        assert_eq!(config.bootstrap.token.as_deref(), Some("a-bootstrap-token"));
        assert_eq!(
            config.shard_moves,
            crate::cluster::placement::MovePolicy {
                restore_after_millis: Some(90_000),
                paused: false,
                ..Default::default()
            }
        );
    }

    /// A file that names no keys changes nothing. Absent is not zero: what
    /// the environment set has to survive a file that says nothing about it.
    #[serial]
    #[test]
    fn an_empty_file_leaves_the_config_alone() {
        let (mut config, _restore) = base();
        let before = config.region_id.clone();
        let changes_limit = config.changes_limit;

        config.apply(parse("{}")).expect("apply");

        assert_eq!(config.region_id, before);
        assert_eq!(config.changes_limit, changes_limit);
    }

    /// A `postgres:` block is an unknown key, so a config written for the
    /// removed backend is refused rather than starting an empty store.
    #[test]
    fn a_postgres_block_is_refused() {
        assert!(
            felix_common::yaml::from_str::<ControlPlaneConfigOverride>(
                "postgres:\n  url: \"postgres://localhost/felix\"\n"
            )
            .is_err()
        );
    }

    #[serial]
    #[test]
    fn the_shard_engine_key_accepts_raft_and_refuses_unknown_values() {
        let (mut config, _restore) = base();
        config.apply(parse("shard_engine: raft")).expect("apply");
        let err = config
            .apply(parse("shard_engine: paxos"))
            .expect_err("unknown engine");
        assert!(err.to_string().contains("FELIX_SHARD_ENGINE"), "{err}");
    }

    #[serial]
    #[test]
    fn the_postgres_backend_name_is_refused() {
        let (mut config, _restore) = base();
        let err = config
            .apply(parse("storage:\n  backend: \"postgres\"\n"))
            .expect_err("removed backend");
        assert!(err.to_string().contains("Postgres"), "{err}");
    }

    /// A zero drain budget means "cancel everything immediately", which is
    /// not a shorter graceful shutdown but the absence of one.
    #[serial]
    #[test]
    fn a_zero_drain_timeout_is_ignored() {
        let (mut config, _restore) = base();
        let before = config.shutdown_drain_timeout_ms;

        config
            .apply(parse("shutdown_drain_timeout_ms: 0"))
            .expect("apply");

        assert_eq!(config.shutdown_drain_timeout_ms, before);
    }

    #[serial]
    #[test]
    fn the_api_ui_keys_reach_the_config_and_unknown_values_fail() {
        let (mut config, _restore) = base();
        config
            .apply(parse("api_ui: scalar\napi_ui_path: /reference"))
            .expect("apply");
        assert_eq!(config.api_ui, ApiUi::Scalar);
        assert_eq!(config.api_ui_path, "/reference");
        assert!(config.apply(parse("api_ui: swagger")).is_err());
    }

    /// The file wins over the environment, and a bad path from the file is
    /// refused by the same validation.
    #[serial]
    #[test]
    fn the_file_overrides_the_environment_for_the_api_ui() {
        let (_config, _restore) = base();
        unsafe {
            env::set_var("FELIX_CONTROLPLANE_API_UI", "scalar");
            env::set_var("FELIX_CONTROLPLANE_API_UI_PATH", "/from-env");
        }
        let mut config = ControlPlaneConfig::from_env().expect("env");
        config
            .apply(parse("api_ui: off\napi_ui_path: /from-file"))
            .expect("apply");
        assert_eq!(config.api_ui, ApiUi::Off);
        assert_eq!(config.api_ui_path, "/from-file");

        config
            .apply(parse("api_ui: scalar\napi_ui_path: /v1/x"))
            .expect("apply");
        assert!(config.validate().is_err(), "a path under /v1 was accepted");
    }

    /// An address that does not parse fails the load and names the key, so
    /// the control plane does not come up bound somewhere unasked for.
    #[serial]
    #[test]
    fn an_unparseable_address_names_the_key_it_came_from() {
        let (mut config, _restore) = base();
        let err = config
            .apply(parse("bind_addr: not-an-address"))
            .expect_err("an unparseable address should fail");
        assert!(err.to_string().contains("bind_addr"), "{err}");
    }

    /// An unknown signing algorithm is refused rather than dropped: a
    /// control plane silently accepting fewer algorithms than the operator
    /// listed would reject tokens it was configured to trust.
    #[serial]
    #[test]
    fn an_unknown_signing_algorithm_is_refused() {
        let (mut config, _restore) = base();
        assert!(
            config
                .apply(parse(r#"oidc_allowed_algorithms: ["ES256", "MD5"]"#))
                .is_err()
        );
    }
}

/// `Debug` on the config is what ends up in a startup log or a panic message,
/// so it must not carry the bootstrap tokens.
#[serial]
#[test]
fn debug_hides_the_bootstrap_tokens() {
    let restore = clear_felix_env();
    let mut config = ControlPlaneConfig::from_env().expect("config");
    drop(restore);
    config.bootstrap.token = Some("boot-current-token".into());
    config.bootstrap.previous_token = Some("boot-previous-token".into());

    let printed = format!("{config:?}");
    for (what, secret) in [
        ("the bootstrap token", "boot-current-token"),
        ("the previous bootstrap token", "boot-previous-token"),
    ] {
        // Name the field, not the value: a failure message is a log too.
        assert!(!printed.contains(secret), "{what} leaked into Debug");
    }
}

/// Development tokens are minted for any principal without an identity
/// provider, so they are only served by a loopback bootstrap listener.
#[serial]
#[test]
fn dev_tokens_need_a_loopback_bootstrap_listener() {
    let _env = clear_felix_env();
    unsafe {
        env::set_var("FELIX_BOOTSTRAP_DEV_TOKENS", "true");
    }
    let err = ControlPlaneConfig::from_env().expect_err("bootstrap off");
    assert!(
        err.to_string().contains("FELIX_BOOTSTRAP_DEV_TOKENS"),
        "{err}"
    );

    unsafe {
        env::set_var("FELIX_BOOTSTRAP_ENABLED", "true");
        env::set_var("FELIX_BOOTSTRAP_TOKEN", "secret");
        env::set_var("FELIX_BOOTSTRAP_BIND_ADDR", "0.0.0.0:9095");
    }
    let err = ControlPlaneConfig::from_env().expect_err("not loopback");
    assert!(err.to_string().contains("loopback"), "{err}");

    unsafe {
        env::set_var("FELIX_BOOTSTRAP_BIND_ADDR", "127.0.0.1:9095");
    }
    assert!(
        ControlPlaneConfig::from_env()
            .expect("loopback")
            .bootstrap
            .dev_tokens
    );
}

/// What the file meant before the YAML parser changed: a YAML 1.1 boolean
/// spelling is refused, `<<` is an unknown key rather than a merge, and a
/// null where a path is required is refused instead of becoming the path
/// `~`.
#[test]
fn yaml_1_1_spellings_merge_keys_and_null_paths_are_refused() {
    for text in [
        "bootstrap:\n  enabled: on\n",
        "bootstrap:\n  dev_tokens: yes\n",
        "<<: {changes_limit: 5}\n",
        "tls:\n  cert_path: ~\n  key_path: k\n",
        "tls:\n  cert_path:\n  key_path: k\n",
        "storage:\n  backend: memory\n  backend: postgres\n",
    ] {
        assert!(
            felix_common::yaml::from_str::<ControlPlaneConfigOverride>(text).is_err(),
            "{text:?} was accepted"
        );
    }
}

/// A quoted empty path still parses, as it did; it is a bare or null one that
/// is refused.
#[test]
fn a_quoted_empty_cert_path_still_parses() {
    assert!(
        felix_common::yaml::from_str::<ControlPlaneConfigOverride>(
            "tls:\n  cert_path: ''\n  key_path: k\n"
        )
        .is_ok()
    );
}

#[test]
fn operator_token_digests_must_be_sha256_hex() {
    use super::bootstrap::parse_operator_token_digests;
    let digest = "ab".repeat(32);
    let parsed = parse_operator_token_digests(&format!("{digest}, {digest}")).expect("two");
    assert_eq!(parsed, vec![[0xab; 32], [0xab; 32]]);
    assert!(parse_operator_token_digests("").expect("empty").is_empty());
    assert!(parse_operator_token_digests("abcd").is_err(), "too short");
    assert!(
        parse_operator_token_digests(&"zz".repeat(32)).is_err(),
        "not hex"
    );
}

#[serial]
#[test]
fn stream_limits_config_from_env_yaml_and_validation() {
    let _restore = clear_felix_env();
    // Defaults when unset.
    let defaults = ControlPlaneConfig::from_env().expect("defaults");
    assert_eq!(defaults.stream_limits.max_shards_per_stream, 1024);
    assert_eq!(defaults.stream_limits.max_replication_factor, 7);
    assert_eq!(defaults.stream_limits.max_streams_per_tenant, 10_000);

    // Env overrides.
    unsafe {
        env::set_var("FELIX_CONTROLPLANE_MAX_SHARDS_PER_STREAM", "64");
        env::set_var("FELIX_CONTROLPLANE_MAX_REPLICATION_FACTOR", "5");
        env::set_var("FELIX_CONTROLPLANE_MAX_STREAMS_PER_TENANT", "250");
    }
    let mut from_env = ControlPlaneConfig::from_env().expect("env");
    assert_eq!(from_env.stream_limits.max_shards_per_stream, 64);
    assert_eq!(from_env.stream_limits.max_replication_factor, 5);
    assert_eq!(from_env.stream_limits.max_streams_per_tenant, 250);

    // YAML override folds over env.
    let yaml: ControlPlaneConfigOverride = felix_common::yaml::from_str(
        "stream_limits:\n  max_shards_per_stream: 32\n  max_replication_factor: 3\n  max_streams_per_tenant: 100\n",
    )
    .expect("yaml");
    from_env.apply(yaml).expect("apply");
    from_env.validate().expect("valid");
    assert_eq!(from_env.stream_limits.max_shards_per_stream, 32);
    assert_eq!(from_env.stream_limits.max_replication_factor, 3);
    assert_eq!(from_env.stream_limits.max_streams_per_tenant, 100);

    // Zero is refused for any ceiling.
    for key in [
        "FELIX_CONTROLPLANE_MAX_SHARDS_PER_STREAM",
        "FELIX_CONTROLPLANE_MAX_REPLICATION_FACTOR",
        "FELIX_CONTROLPLANE_MAX_STREAMS_PER_TENANT",
    ] {
        unsafe {
            env::set_var("FELIX_CONTROLPLANE_MAX_SHARDS_PER_STREAM", "64");
            env::set_var("FELIX_CONTROLPLANE_MAX_REPLICATION_FACTOR", "5");
            env::set_var("FELIX_CONTROLPLANE_MAX_STREAMS_PER_TENANT", "250");
            env::set_var(key, "0");
        }
        assert!(
            ControlPlaneConfig::from_env().is_err(),
            "{key}=0 should be rejected"
        );
    }
}
