//! Pairs that are each fine alone and wrong together.
//!
//! The defaults are all correctly ordered, so these only fire for someone
//! who inverted one — which is exactly the case that produced behaviour
//! nobody configured and no error to explain it.

use base64::Engine;

use super::*;

#[test]
fn the_defaults_are_valid() {
    // If this ever fails, a default was changed into a contradiction
    // and every broker would refuse to start.
    BrokerConfig::default().validate().expect("defaults");
}

/// The pair this module exists for, in its newest form: each setting
/// is fine alone, and together they put four listeners on one thread.
#[test]
fn an_io_runtime_pool_too_small_for_the_listeners_is_refused() {
    let config = BrokerConfig {
        quic_listeners: 4,
        io_runtime_threads: Some(1),
        ..BrokerConfig::default()
    };
    let err = config
        .validate()
        .expect_err("1 runtime cannot serve 4 listeners");
    let message = format!("{err:#}");
    assert!(message.contains("FELIX_IO_RUNTIME_THREADS"), "{message}");
    assert!(message.contains("FELIX_QUIC_LISTENERS"), "{message}");
    // Says what to use instead, rather than only what is wrong.
    assert!(message.contains("Use 5"), "{message}");
}

/// Zero is the documented way to turn the pool off and put drivers back
/// on the app runtime, where tokio spreads them. Not a conflict.
#[test]
fn turning_the_pool_off_is_not_a_conflict() {
    BrokerConfig {
        quic_listeners: 8,
        io_runtime_threads: Some(0),
        ..BrokerConfig::default()
    }
    .validate()
    .expect("0 disables the pool");
}

/// Unset is the ordinary case: nothing to disagree with, because the
/// pool is derived from the listener count.
#[test]
fn an_underived_pool_is_not_a_conflict() {
    BrokerConfig {
        quic_listeners: 8,
        io_runtime_threads: None,
        ..BrokerConfig::default()
    }
    .validate()
    .expect("unset derives");
}

/// A pool sized exactly right is accepted, so the error names a number
/// that actually works.
#[test]
fn a_pool_sized_for_the_listeners_is_accepted() {
    let config = BrokerConfig {
        quic_listeners: 4,
        io_runtime_threads: Some(5),
        ..BrokerConfig::default()
    };
    assert_eq!(config.server_endpoints(), 4);
    config.validate().expect("5 runtimes serve 4 listeners");
}

#[test]
fn a_batch_larger_than_a_frame_is_refused() {
    let config = BrokerConfig {
        max_frame_bytes: 64 * 1024,
        event_batch_max_bytes: 128 * 1024,
        ..BrokerConfig::default()
    };
    let err = config
        .validate()
        .expect_err("a batch cannot exceed a frame");
    let message = format!("{err:#}");
    assert!(message.contains("event_batch_max_bytes"), "{message}");
    assert!(message.contains("max_frame_bytes"), "{message}");
}

#[test]
fn a_per_connection_limit_above_the_broker_wide_one_is_refused() {
    let config = BrokerConfig {
        pub_inflight_bytes: 1024,
        pub_conn_inflight_bytes: 2048,
        ..BrokerConfig::default()
    };
    assert!(config.validate().is_err());
}

/// Unset, a connection holds four identities' worth in all, never more than
/// the broker-wide budget and never less than one identity's.
#[test]
fn a_connection_ceiling_follows_the_per_identity_limits() {
    let defaults = BrokerConfig::default();
    assert_eq!(defaults.conn_publish_ceiling(), defaults.pub_inflight_bytes);
    assert_eq!(
        defaults.conn_subscription_ceiling(),
        defaults.max_subscriptions_per_conn * 4
    );
    let config = BrokerConfig {
        pub_inflight_bytes: 1024,
        pub_conn_inflight_bytes: 1024,
        ..BrokerConfig::default()
    };
    assert_eq!(config.conn_publish_ceiling(), 1024);
}

#[test]
fn a_connection_ceiling_below_one_identitys_limit_is_refused() {
    let publish = BrokerConfig {
        pub_conn_total_inflight_bytes: Some(1024),
        pub_conn_inflight_bytes: 2048,
        ..BrokerConfig::default()
    };
    let message = format!("{:#}", publish.validate().expect_err("below one identity"));
    assert!(
        message.contains("pub_conn_total_inflight_bytes"),
        "{message}"
    );
    let above = BrokerConfig {
        pub_conn_total_inflight_bytes: Some(BrokerConfig::default().pub_inflight_bytes + 1),
        ..BrokerConfig::default()
    };
    assert!(above.validate().is_err());
    let subscriptions = BrokerConfig {
        max_subscriptions_per_conn_total: Some(1),
        max_subscriptions_per_conn: 2,
        ..BrokerConfig::default()
    };
    let message = format!(
        "{:#}",
        subscriptions.validate().expect_err("below one identity")
    );
    assert!(
        message.contains("max_subscriptions_per_conn_total"),
        "{message}"
    );
}

#[test]
fn a_stream_window_above_the_connection_window_is_refused() {
    let config = BrokerConfig {
        pub_conn_recv_window: Some(32 * 1024 * 1024),
        pub_stream_recv_window: Some(64 * 1024 * 1024),
        ..BrokerConfig::default()
    };
    let message = format!("{:#}", config.validate().expect_err("stream above conn"));
    assert!(
        message.contains("exceeds pub_conn_recv_window"),
        "{message}"
    );
}

#[test]
fn a_connection_window_smaller_than_a_frame_is_refused() {
    let frame = 16 * 1024 * 1024;
    let conn = BrokerConfig {
        max_frame_bytes: frame,
        pub_conn_recv_window: Some(frame as u64 - 1),
        ..BrokerConfig::default()
    };
    let message = format!("{:#}", conn.validate().expect_err("conn below a frame"));
    assert!(message.contains("pub_conn_recv_window"), "{message}");
    assert!(message.contains("max_frame_bytes"), "{message}");
}

/// The broker reads a frame as it arrives, so a stream window below the frame
/// limit only costs a large frame extra window updates.
#[test]
fn a_stream_window_smaller_than_a_frame_is_allowed() {
    let frame = 16 * 1024 * 1024;
    let stream = BrokerConfig {
        max_frame_bytes: frame,
        pub_stream_recv_window: Some(frame as u64 - 1),
        ..BrokerConfig::default()
    };
    stream.validate().expect("stream below a frame");
}

/// A small budget does not shrink the derived stream window to a few packets.
#[test]
fn the_derived_stream_window_has_a_floor() {
    let config = BrokerConfig {
        max_frame_bytes: 64 * 1024,
        event_batch_max_bytes: 64 * 1024,
        pub_conn_inflight_bytes: 2 * 1024 * 1024,
        ..BrokerConfig::default()
    };
    assert_eq!(config.pub_recv_windows(), (2 * 1024 * 1024, 1024 * 1024));

    let tiny = BrokerConfig {
        pub_conn_recv_window: Some(512 * 1024),
        ..config
    };
    assert_eq!(tiny.pub_recv_windows(), (512 * 1024, 512 * 1024));
}

/// Unset, the windows follow the per-connection publish budget rather than
/// buffering many budgets' worth of unread publishes, and a stream gets a
/// quarter of its connection's window.
#[test]
fn receive_windows_default_to_the_publish_budget() {
    let config = BrokerConfig::default();
    let budget = config.pub_conn_inflight_bytes as u64;
    assert_eq!(budget, 16 * 1024 * 1024);
    assert_eq!(config.pub_recv_windows(), (budget, budget / 4));
    config.validate().expect("defaults validate");

    // A larger budget moves both windows with it.
    let larger = BrokerConfig {
        pub_conn_inflight_bytes: 32 * 1024 * 1024,
        ..BrokerConfig::default()
    };
    assert_eq!(
        larger.pub_recv_windows(),
        (32 * 1024 * 1024, 8 * 1024 * 1024)
    );

    // A frame limit above the budget raises the connection window's floor, so
    // derived values never fail validation.
    let big_frames = BrokerConfig {
        max_frame_bytes: 64 * 1024 * 1024,
        event_batch_max_bytes: 64 * 1024,
        ..BrokerConfig::default()
    };
    assert_eq!(
        big_frames.pub_recv_windows(),
        (64 * 1024 * 1024, 16 * 1024 * 1024)
    );
    big_frames
        .validate()
        .expect("derived windows cover the frame limit");
}

#[test]
fn an_explicit_connection_window_keeps_the_stream_window_at_the_budget() {
    let config = BrokerConfig {
        pub_conn_recv_window: Some(256 * 1024 * 1024),
        ..BrokerConfig::default()
    };
    assert_eq!(
        config.pub_recv_windows(),
        (256 * 1024 * 1024, 16 * 1024 * 1024)
    );
    config.validate().expect("explicit conn window");
}

fn expiring_token(exp: i64) -> String {
    let encode = |value: &serde_json::Value| {
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value.to_string())
    };
    format!(
        "{}.{}.{}",
        encode(&serde_json::json!({"alg": "EdDSA", "typ": "JWT"})),
        encode(&serde_json::json!({"tid": "acme", "exp": exp, "sub": "node-1"})),
        "not-a-real-signature",
    )
}

fn joining_with(token: &str, refresh: bool, token_file: bool) -> BrokerConfig {
    BrokerConfig {
        controlplane_token: token.to_string(),
        node_refresh_token_file: refresh.then(|| "/run/felix/refresh".into()),
        node_token_file: token_file.then(|| "/run/felix/node.token".into()),
        membership: Some(MembershipConfig {
            node_id: "broker-a".to_string(),
            advertise_addr: "10.0.0.1:5000".to_string(),
            client_advertise_addr: None,
            kafka_advertise_addr: None,
            region: "us-west-2".to_string(),
            zone: None,
            internal: false,
            durable_storage: true,
            region_bridges: Vec::new(),
            features: Default::default(),
        }),
        ..BrokerConfig::default()
    }
}

/// The outage this check exists to move forward in time.
///
/// The heartbeat carries this token and the heartbeat is the lease
/// renewal, so an expiring credential nothing can renew is a broker
/// that stops serving its shards at a time already determined. Saying
/// so at startup costs a failed rollout; not saying so costs an
/// incident an hour later with no change to blame.
#[test]
fn an_expiring_credential_with_no_way_to_renew_it_is_refused() {
    let config = joining_with(&expiring_token(1_700_000_900), false, false);
    let err = config.validate().expect_err("should refuse");
    let message = err.to_string();
    assert!(message.contains("nothing can renew it"), "{message}");
    // Names both ways out, because the error is the only place an
    // operator meets this.
    assert!(
        message.contains("FELIX_NODE_REFRESH_TOKEN_FILE"),
        "{message}"
    );
    assert!(message.contains("FELIX_NODE_TOKEN_FILE"), "{message}");
}

#[test]
fn a_refresh_file_makes_an_expiring_credential_fine() {
    joining_with(&expiring_token(1_700_000_900), true, false)
        .validate()
        .expect("refresh renews it");
}

/// A file is a seam something else can write; a value is not. That is
/// the whole distinction the check turns on, so it is asserted rather
/// than implied.
#[test]
fn a_token_file_makes_an_expiring_credential_fine() {
    joining_with(&expiring_token(1_700_000_900), false, true)
        .validate()
        .expect("an external rotator can renew it");
}

#[test]
fn a_credential_that_never_expires_is_left_alone() {
    // Not a Felix token, so there is no `exp` to act on. Guessing would
    // refuse a deployment whose credential this broker cannot read and
    // has no business judging.
    joining_with("opaque-token", false, false)
        .validate()
        .expect("nothing to schedule against");
}

#[test]
fn a_broker_not_joining_a_cluster_is_left_alone() {
    // No membership means no heartbeat and no lease, so an expiring
    // credential costs it nothing.
    let config = BrokerConfig {
        controlplane_token: expiring_token(1_700_000_900),
        membership: None,
        ..BrokerConfig::default()
    };
    config.validate().expect("no cluster to fall out of");
}

/// Equal is fine everywhere. The limits bound each other; they do not
/// have to differ, and refusing equality would fail a configuration
/// that behaves exactly as written.
#[test]
fn equal_limits_are_allowed() {
    let config = BrokerConfig {
        max_frame_bytes: 64 * 1024,
        event_batch_max_bytes: 64 * 1024,
        pub_inflight_bytes: 4096,
        pub_conn_inflight_bytes: 4096,
        pub_conn_recv_window: Some(64 * 1024),
        pub_stream_recv_window: Some(64 * 1024),
        ..BrokerConfig::default()
    };
    config.validate().expect("equal limits");
}

fn transit() -> felix_keys::TransitSettings {
    felix_keys::TransitSettings {
        address: "https://bao.example:8200".to_string(),
        mount: "transit".to_string(),
        key: "felix-root".to_string(),
        token_file: "/run/bao/token".into(),
        ca_file: None,
        allow_classical_tls: false,
        proxy_url: None,
    }
}

/// Earlier root keys only open, so they need a current root to replace
/// them; a KMS root can replace a file one.
#[test]
fn previous_root_keys_need_a_current_root() {
    let alone = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_previous_root_key_files: vec!["old.key".into()],
        ..BrokerConfig::default()
    };
    let message = format!("{:#}", alone.validate().expect_err("no current root"));
    assert!(message.contains("without a current root key"), "{message}");

    let onto_transit = BrokerConfig {
        encryption_transit: Some(transit()),
        ..alone
    };
    onto_transit
        .validate()
        .expect("a file root moving to a KMS root");
}

/// The root key is in one place: a file or a KMS, never both, and either
/// needs the control plane that stores the tenant keys it opens.
#[test]
fn a_root_key_is_held_in_one_place_and_needs_a_control_plane() {
    let both = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_root_key_file: Some("root.key".into()),
        encryption_transit: Some(transit()),
        ..BrokerConfig::default()
    };
    let message = format!("{:#}", both.validate().expect_err("both"));
    assert!(message.contains("both set"), "{message}");

    let alone = BrokerConfig {
        encryption_transit: Some(transit()),
        ..BrokerConfig::default()
    };
    let message = format!("{:#}", alone.validate().expect_err("no control plane"));
    assert!(message.contains("FELIX_CONTROLPLANE_URL"), "{message}");

    let transit_only = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_transit: Some(transit()),
        ..BrokerConfig::default()
    };
    transit_only
        .validate()
        .expect("a KMS root with a control plane");
    assert!(transit_only.encrypts());
}

/// A tenant key is retired only once every node reports its keyrings, and a
/// broker reports only as a registered node.
#[test]
fn an_encrypting_broker_with_durable_storage_needs_a_node_id() {
    let encrypting = BrokerConfig {
        controlplane_url: Some("http://127.0.0.1:1".to_string()),
        encryption_root_key_file: Some("root.key".into()),
        ..BrokerConfig::default()
    };
    let message = format!(
        "{:#}",
        encrypting
            .validate_encryption_has_a_node_id(true)
            .expect_err("encrypting, durable, no node id")
    );
    assert!(message.contains("FELIX_NODE_ID"), "{message}");
    assert!(message.contains("FELIX_NODE_ADVERTISE_ADDR"), "{message}");

    let kms = BrokerConfig {
        encryption_root_key_file: None,
        encryption_transit: Some(transit()),
        ..encrypting.clone()
    };
    kms.validate_encryption_has_a_node_id(true)
        .expect_err("a KMS root needs a node id too");

    encrypting
        .validate_encryption_has_a_node_id(false)
        .expect("a root key without durable storage encrypts nothing");
    BrokerConfig::default()
        .validate_encryption_has_a_node_id(true)
        .expect("durable storage without encryption");

    let registered = BrokerConfig {
        membership: joining_with("", false, false).membership,
        ..encrypting
    };
    registered
        .validate_encryption_has_a_node_id(true)
        .expect("a registered node");
}
