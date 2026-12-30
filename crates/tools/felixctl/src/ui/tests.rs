use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue, header};

use super::api::{ShardMoveBody, ShardRefBody, decode_bytes, shard_kind, shard_move_body};
use super::security::{CSP_HEADER, CSRF_HEADER, check_csrf, check_host};
use super::sse::parse_start;
use super::state::{ActivityLog, AppState};
use super::{router, validate_bind};
use crate::context::Settings;

fn sample_settings() -> Settings {
    Settings {
        context: Some("dev".to_string()),
        brokers: vec!["127.0.0.1:5000".to_string()],
        controlplane_url: None,
        tenant: Some("acme".to_string()),
        namespace: "default".to_string(),
        token: None,
        controlplane_token: None,
        ca_file: None,
        client_cert_file: None,
        client_key_file: None,
        controlplane_ca_file: None,
        controlplane_client_cert_file: None,
        controlplane_client_key_file: None,
        server_name: None,
        alpn: false,
    }
}

#[test]
fn validate_bind_allows_loopback_and_refuses_remote_by_default() {
    assert!(validate_bind("127.0.0.1:8090", false).is_ok());
    assert!(validate_bind("127.0.0.1:0", false).is_ok());
    assert!(validate_bind("[::1]:8090", false).is_ok());

    let err = validate_bind("0.0.0.0:8090", false).unwrap_err();
    assert!(
        format!("{err:#}").contains("--allow-remote"),
        "expected --allow-remote hint: {err:#}"
    );
    assert!(validate_bind("192.168.1.10:8090", false).is_err());

    assert!(validate_bind("0.0.0.0:8090", true).is_ok());
    assert!(validate_bind("192.168.1.10:8090", true).is_ok());
    assert!(validate_bind("not-an-addr", false).is_err());
}

#[test]
fn host_guard_stops_dns_rebinding_on_loopback() {
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8090);
    for allowed in [
        "127.0.0.1:8090",
        "localhost:8090",
        "[::1]:8090",
        "localhost",
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_str(allowed).unwrap());
        assert!(check_host(&headers, bind, false).is_ok(), "{allowed}");
    }
    for blocked in [
        "evil.example:8090",
        "192.168.1.5:8090",
        "127.0.0.1.evil.test:8090",
    ] {
        let mut headers = HeaderMap::new();
        headers.insert(header::HOST, HeaderValue::from_str(blocked).unwrap());
        assert!(check_host(&headers, bind, false).is_err(), "{blocked}");
    }
    assert!(check_host(&HeaderMap::new(), bind, false).is_err());
}

#[test]
fn csrf_guard_requires_custom_header_and_same_origin() {
    let bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8090);

    // Missing X-Felix-UI header
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("127.0.0.1:8090"));
    assert!(check_csrf(&headers, bind, false).is_err());

    // Valid same-origin request
    headers.insert(CSRF_HEADER, HeaderValue::from_static("1"));
    headers.insert("sec-fetch-site", HeaderValue::from_static("same-origin"));
    headers.insert(
        header::ORIGIN,
        HeaderValue::from_static("http://127.0.0.1:8090"),
    );
    assert!(check_csrf(&headers, bind, false).is_ok());

    // Cross-site Sec-Fetch-Site refused
    let mut cross_site = headers.clone();
    cross_site.insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
    assert!(check_csrf(&cross_site, bind, false).is_err());

    // Mismatched Origin refused
    let mut wrong_origin = headers.clone();
    wrong_origin.insert(
        header::ORIGIN,
        HeaderValue::from_static("http://attacker.example:8090"),
    );
    assert!(check_csrf(&wrong_origin, bind, false).is_err());
}

#[test]
fn decode_bytes_handles_utf8_and_base64() {
    assert_eq!(decode_bytes("hello", "utf8").unwrap(), b"hello");
    assert_eq!(decode_bytes("aGVsbG8=", "base64").unwrap(), b"hello");
    assert!(decode_bytes("!!!not-b64!!!", "base64").is_err());
    assert!(decode_bytes("hello", "hex").is_err());
}

#[test]
fn parse_start_handles_keywords_and_offsets() {
    assert!(parse_start("latest").unwrap().is_none());
    assert!(parse_start("").unwrap().is_none());
    assert_eq!(
        parse_start("earliest").unwrap(),
        Some(felix_client::StartPosition::Earliest)
    );
    assert_eq!(
        parse_start("42").unwrap(),
        Some(felix_client::StartPosition::Offset(42))
    );
    assert!(parse_start("yesterday").is_err());
}

#[test]
fn activity_log_is_bounded_and_newest_first() {
    let mut log = ActivityLog::default();
    for i in 0..250 {
        log.push("publish", &format!("orders/{i}"), "ok", "written");
    }
    let list = log.list();
    assert_eq!(list.len(), 200);
    assert_eq!(list[0].target, "orders/249");
    assert_eq!(list[199].target, "orders/50");
}

#[tokio::test]
async fn router_serves_assets_enforces_security_headers_and_never_leaks_tokens() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut settings = sample_settings();
    let secret_marker = "super-secret-jwt-never-expose-12345";
    settings.token = Some(crate::context::Secret::Inline(secret_marker.to_string()));
    let state = Arc::new(AppState::new(settings, addr, false).unwrap());
    let app = router(state);
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let http = reqwest::Client::new();
    let base = format!("http://{addr}");

    // Root HTML and strict CSP
    let res = http.get(format!("{base}/")).send().await.unwrap();
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    assert_eq!(
        res.headers()
            .get(header::CONTENT_SECURITY_POLICY)
            .and_then(|v| v.to_str().ok()),
        Some(CSP_HEADER)
    );
    assert_eq!(
        res.headers()
            .get(header::X_CONTENT_TYPE_OPTIONS)
            .and_then(|v| v.to_str().ok()),
        Some("nosniff")
    );
    let html = res.text().await.unwrap();
    assert!(html.contains("Felix Mission Control"));

    // All embedded assets resolve cleanly with no-cache so upgrades show immediately
    for (path, expected_ct) in [
        ("/assets/tokens.css", "text/css"),
        ("/assets/app.css", "text/css"),
        ("/assets/app.js", "text/javascript"),
        ("/assets/logo-dark.svg", "image/svg+xml"),
        ("/assets/logo-light.svg", "image/svg+xml"),
        ("/favicon.svg", "image/svg+xml"),
    ] {
        let res = http.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(res.status(), reqwest::StatusCode::OK, "{path}");
        let ct = res
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(ct.contains(expected_ct), "{path}: got {ct}");
        assert_eq!(
            res.headers()
                .get(header::CACHE_CONTROL)
                .and_then(|v| v.to_str().ok()),
            Some("no-cache"),
            "{path}"
        );
    }

    let ico = http
        .get(format!("{base}/favicon.ico"))
        .send()
        .await
        .unwrap();
    assert_eq!(ico.status(), reqwest::StatusCode::NO_CONTENT);

    // /api/session sets no-store and never exposes credentials
    let res = http
        .get(format!("{base}/api/session"))
        .send()
        .await
        .unwrap();
    assert_eq!(res.status(), reqwest::StatusCode::OK);
    assert_eq!(
        res.headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let body = res.text().await.unwrap();
    assert!(body.contains("\"tenant\":\"acme\""), "{body}");
    assert!(
        !body.contains(secret_marker),
        "token leaked in /api/session"
    );

    // Mutating requests without X-Felix-UI are refused with 403
    for path in [
        "/api/streams/default/orders/publish",
        "/api/placement/pause",
        "/api/placement/resume",
        "/api/shard-moves",
        "/api/shard-moves/cancel",
        "/api/nodes/broker-0/drain",
        "/api/bench/start",
        "/api/bench/cancel",
    ] {
        let res = http
            .post(format!("{base}{path}"))
            .json(&serde_json::json!({ "payload": "hi" }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), reqwest::StatusCode::FORBIDDEN, "{path}");
    }

    server.abort();
}

#[test]
fn shard_kind_and_move_body_validate_inputs() {
    assert_eq!(shard_kind("stream").unwrap(), "stream");
    assert_eq!(shard_kind("cache").unwrap(), "cache");
    assert!(shard_kind("queue").is_err());

    let body = ShardMoveBody {
        shard: ShardRefBody {
            namespace: None,
            name: "orders".to_string(),
            shard: 2,
            kind: "stream".to_string(),
        },
        destination: " broker-2 ".to_string(),
        dry_run: true,
    };
    let req = shard_move_body("acme", "default", &body).unwrap();
    assert_eq!(req["tenant_id"], "acme");
    assert_eq!(req["namespace"], "default");
    assert_eq!(req["stream"], "orders");
    assert_eq!(req["shard"], 2);
    assert_eq!(req["kind"], "stream");
    assert_eq!(req["destination"], "broker-2");
    assert_eq!(req["dry_run"], true);

    let blank_dest = ShardMoveBody {
        shard: ShardRefBody {
            namespace: Some("prod".to_string()),
            name: "config".to_string(),
            shard: 0,
            kind: "cache".to_string(),
        },
        destination: "   ".to_string(),
        dry_run: false,
    };
    assert!(shard_move_body("acme", "default", &blank_dest).is_err());
}

#[test]
fn prometheus_parser_extracts_broker_counters_quantiles_and_tenants() {
    use super::metrics::{parse_broker_metrics, parse_prometheus_line};

    assert!(parse_prometheus_line("# HELP foo bar").is_none());
    assert!(parse_prometheus_line("   ").is_none());
    assert!(parse_prometheus_line("metric_nan NaN").is_none());

    let (name, labels, val) =
        parse_prometheus_line(r#"felix_tenant_published_messages_total{tenant="a\"b"} 42.5"#)
            .unwrap();
    assert_eq!(name, "felix_tenant_published_messages_total");
    assert_eq!(labels, vec![("tenant", "a\"b".to_string())]);
    assert!((val - 42.5).abs() < 1e-6);

    let sample = r#"
# TYPE felix_publish_requests_total counter
felix_publish_requests_total{result="ok"} 1200
felix_publish_requests_total{result="error"} 3
felix_publish_bytes_total 307200
felix_tenant_published_messages_total{tenant="acme"} 4800
felix_tenant_published_bytes_total{tenant="acme"} 307200
felix_tenant_delivered_messages_total{tenant="acme"} 9600
felix_tenant_delivered_bytes_total{tenant="acme"} 614400
felix_sub_queue_dropped_total 5
felix_subscribe_dropped_total 5
felix_storage_sync_total 200
felix_storage_sync_duration_seconds{quantile="0.99"} 0.0025
felix_storage_sync_duration_seconds_sum 0.2
felix_storage_sync_duration_seconds_count 200
felix_ready_state 1
felix_broker_lease_held 1
felix_broker_raft_shards_led 4
felix_storage_disk_free_bytes{root="/var/lib/felix"} 10737418240
"#;
    let raw = parse_broker_metrics(sample);
    assert_eq!(raw.publish_requests_ok, 1200);
    assert_eq!(raw.publish_requests_err, 3);
    assert_eq!(raw.publish_bytes, 307_200);
    assert_eq!(raw.storage_syncs, 200);
    assert_eq!(raw.ready, Some(true));
    assert_eq!(raw.lease_held, Some(true));
    assert_eq!(raw.raft_shards_led, 4);
    assert_eq!(raw.disk_free_bytes, Some(10_737_418_240));
    let tenant = raw.tenants.get("acme").expect("acme tenant");
    assert_eq!(tenant.published_messages, 4800);
    assert_eq!(tenant.delivered_messages, 9600);
}

#[test]
fn bench_validation_and_summary_handle_all_scenarios() {
    use super::bench::{StartBenchRequest, summarize_detailed, validate_request};

    let settings = sample_settings();
    let valid = StartBenchRequest {
        scenario: "ingest".to_string(),
        namespace: None,
        target: "orders".to_string(),
        total: Some(10_000),
        warmup: None,
        payload_bytes: Some(256),
        concurrency: Some(4),
        batch: Some(64),
        in_flight: Some(4),
        keys: Some(8),
        duration_secs: Some(3.0),
        fanout: None,
    };
    let resolved = validate_request(valid, &settings)
        .ok()
        .expect("valid ingest");
    assert_eq!(resolved.scenario, "ingest");
    assert_eq!(resolved.namespace, "default");
    assert_eq!(resolved.target, "orders");

    let bad_scenario = StartBenchRequest {
        scenario: "bogus".to_string(),
        namespace: None,
        target: "orders".to_string(),
        total: None,
        warmup: None,
        payload_bytes: None,
        concurrency: None,
        batch: None,
        in_flight: None,
        keys: None,
        duration_secs: None,
        fanout: None,
    };
    assert!(validate_request(bad_scenario, &settings).is_err());

    let bad_payload = StartBenchRequest {
        scenario: "latency".to_string(),
        namespace: None,
        target: "orders".to_string(),
        total: Some(100),
        warmup: Some(10),
        payload_bytes: Some(4),
        concurrency: None,
        batch: None,
        in_flight: None,
        keys: None,
        duration_secs: None,
        fanout: None,
    };
    assert!(validate_request(bad_payload, &settings).is_err());

    let pubsub_json = serde_json::json!({
        "scenario": "pubsub",
        "publish_throughput_msg_s": 5000.0,
        "delivered_throughput_msg_s": 50000.0,
        "ack_latency_us": { "p50": 320, "p99": 1200, "p999": 2500, "max": 4100 },
        "delivery_latency_us": { "p50": 450, "p99": 1800, "p999": 3200, "max": 5200 }
    });
    let lines = summarize_detailed(&pubsub_json, 256);
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0].p50_us, Some(320));
    assert_eq!(lines[0].p999_us, Some(2500));
    assert_eq!(lines[1].p99_us, Some(1800));
    assert_eq!(lines[1].max_us, Some(5200));
}

#[tokio::test]
async fn metrics_collector_scrapes_rates_from_mock_broker() {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::metrics::{MetricsCollector, MetricsConfig};

    let counter = Arc::new(AtomicU64::new(1000));
    let counter_srv = Arc::clone(&counter);
    let mock = axum::Router::new().route(
        "/metrics",
        axum::routing::get(move || {
            let n = counter_srv.load(Ordering::Relaxed);
            async move {
                format!(
                    "felix_ready_state 1\n\
                     felix_broker_lease_held 1\n\
                     felix_tenant_published_messages_total{{tenant=\"acme\"}} {n}\n\
                     felix_tenant_published_bytes_total{{tenant=\"acme\"}} {}\n\
                     felix_tenant_delivered_messages_total{{tenant=\"acme\"}} {}\n",
                    n * 256,
                    n * 2
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move {
        let _ = axum::serve(listener, mock).await;
    });

    let mut overrides = BTreeMap::new();
    overrides.insert("broker-0".to_string(), format!("http://{addr}"));
    let collector = MetricsCollector::new(MetricsConfig {
        metrics_port: addr.port(),
        broker_overrides: overrides,
        controlplane_url: None,
    });
    let settings = sample_settings();

    collector.scrape_once(&settings, None).await;
    tokio::time::sleep(std::time::Duration::from_millis(120)).await;
    counter.store(2200, Ordering::Relaxed);
    collector.scrape_once(&settings, None).await;

    let snap = collector.snapshot();
    assert_eq!(snap.points.len(), 2);
    assert_eq!(snap.brokers.len(), 1);
    assert!(snap.brokers[0].ok);
    let latest = snap.latest.expect("latest point");
    assert_eq!(latest.brokers_up, 1);
    assert!(latest.publish_msg_s > 0.0, "{latest:?}");
    assert!(latest.deliver_msg_s > latest.publish_msg_s, "{latest:?}");
    assert_eq!(snap.tenants.len(), 1);
    assert_eq!(snap.tenants[0].tenant, "acme");

    srv.abort();
}

#[test]
fn console_url_and_cli_ui_parsers_handle_all_forms() {
    use std::net::Ipv6Addr;

    use clap::Parser;

    assert_eq!(
        super::console_url(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8090)),
        "http://127.0.0.1:8090"
    );
    assert_eq!(
        super::console_url(SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 8090)),
        "http://[::1]:8090"
    );

    let parsed = crate::cli::Cli::try_parse_from([
        "felixctl",
        "ui",
        "--bind",
        "127.0.0.1:9090",
        "--metrics-port",
        "9100",
        "--broker-metrics",
        "b0=http://127.0.0.1:9100/",
        "--controlplane-metrics",
        "https://cp.local:9200/",
    ])
    .expect("valid ui args");
    let crate::cli::Command::Ui(ui) = parsed.command.expect("ui cmd") else {
        panic!("expected ui");
    };
    assert_eq!(ui.bind, "127.0.0.1:9090");
    assert_eq!(ui.metrics_port, 9100);
    assert_eq!(
        ui.broker_metrics,
        vec![("b0".to_string(), "http://127.0.0.1:9100".to_string())]
    );
    assert_eq!(
        ui.controlplane_metrics.as_deref(),
        Some("https://cp.local:9200")
    );

    assert!(
        crate::cli::Cli::try_parse_from(["felixctl", "ui", "--broker-metrics", "missing-eq"])
            .is_err()
    );
    assert!(
        crate::cli::Cli::try_parse_from([
            "felixctl",
            "ui",
            "--broker-metrics",
            "b0=ftp://127.0.0.1:8080"
        ])
        .is_err()
    );
    assert!(
        crate::cli::Cli::try_parse_from(["felixctl", "ui", "--controlplane-metrics", "no-scheme"])
            .is_err()
    );
}

#[test]
fn security_guards_cover_remote_unspecified_and_ipv6_hosts() {
    let any = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 8090);
    let specific = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 5)), 8090);

    let mut h = HeaderMap::new();
    h.insert(header::HOST, HeaderValue::from_static("10.0.0.5:8090"));
    assert!(check_host(&h, specific, true).is_ok());
    assert!(check_host(&h, any, true).is_ok());
    assert!(check_host(&h, specific, false).is_err());

    let mut bad_origin = HeaderMap::new();
    bad_origin.insert(header::HOST, HeaderValue::from_static("127.0.0.1:8090"));
    bad_origin.insert(CSRF_HEADER, HeaderValue::from_static("1"));
    bad_origin.insert(header::ORIGIN, HeaderValue::from_static("not-a-url"));
    assert!(check_csrf(&bad_origin, any, false).is_err());

    // Remote unspecified bind permits same host with different port notation.
    let mut remote_ok = HeaderMap::new();
    remote_ok.insert(header::HOST, HeaderValue::from_static("10.0.0.5:8090"));
    remote_ok.insert(CSRF_HEADER, HeaderValue::from_static("1"));
    remote_ok.insert(
        header::ORIGIN,
        HeaderValue::from_static("https://10.0.0.5:443"),
    );
    assert!(check_csrf(&remote_ok, any, true).is_ok());
}

#[test]
fn prometheus_parser_and_quantiles_cover_histograms_and_controlplane() {
    use super::metrics::{parse_broker_metrics, parse_controlplane_metrics};

    let broker_prom = r#"
felix_publish_requests_total{result="ok"} 500
felix_publish_requests_total{result="err"} 2
felix_publish_bytes_total 102400
felix_sub_enqueued_total 600
felix_sub_dequeued_total 590
felix_sub_queue_dropped_total 1
felix_subscribe_dropped_total 2
felix_storage_append_records_total 500
felix_storage_append_bytes_total 102400
felix_storage_sync_total 50
felix_storage_sync_failures_total 1
felix_storage_sync_duration_seconds_bucket{le="0.001"} 20
felix_storage_sync_duration_seconds_bucket{le="0.005"} 45
felix_storage_sync_duration_seconds_bucket{le="0.01"} 49
felix_storage_sync_duration_seconds_bucket{le="+Inf"} 50
felix_storage_sync_duration_seconds_sum 0.1
felix_storage_sync_duration_seconds_count 50
felix_publish_latency_ms_bucket{le="1"} 80
felix_publish_latency_ms_bucket{le="5"} 99
felix_publish_latency_ms_bucket{le="+Inf"} 100
felix_forward_requests_total 12
felix_quic_connections_refused_total 3
felix_cache_watch_lagged_total 4
felix_kafka_produce_records_total 10
felix_kafka_fetch_records_total 15
felix_mqtt_published_total 20
felix_mqtt_delivered_total 25
felix_ready_state 1
felix_broker_lease_held 0
felix_inflight_requests 7
felix_sub_active_connections 3
felix_sub_connection_subscribers 9
felix_sub_queue_len 11
felix_sub_queue_bytes 4096
felix_replay_ring_bytes 8192
felix_broker_raft_shards_led 5
felix_broker_raft_shards_off_placement 1
felix_broker_raft_shards_open_failed 0
felix_broker_raft_membership_stuck 0
felix_raft_tail_cache_bytes 16384
felix_storage_disk_free_bytes 999999
felix_storage_disk_low 1
felix_broker_peer_connections 2
felix_broker_heartbeat_age_seconds 0.42
felix_tenant_publish_throttled_total{tenant="acme"} 6
"#;
    let raw = parse_broker_metrics(broker_prom);
    assert_eq!(raw.publish_requests_ok, 500);
    assert_eq!(raw.publish_requests_err, 2);
    assert_eq!(raw.storage_sync_failures, 1);
    assert_eq!(raw.inflight_requests, 7);
    assert_eq!(raw.sub_subscribers, 9);
    assert_eq!(raw.peer_connections, 2);
    assert!(raw.disk_low);
    assert_eq!(raw.tenants.get("acme").unwrap().throttled, 6);

    let cp_prom = r#"
felix_placement_lease_held 1
felix_shards_unplaceable 2
felix_shards_under_replicated 3
felix_shards_without_majority 1
felix_meta_raft_is_leader 1
felix_meta_raft_term 9
felix_meta_raft_last_log_index 420
felix_controlplane_auth_rejected_total 5
"#;
    let cp = parse_controlplane_metrics("http://cp/metrics", 4, cp_prom);
    assert!(cp.ok);
    assert_eq!(cp.placement_lease_held, Some(true));
    assert_eq!(cp.shards_unplaceable, 2);
    assert_eq!(cp.shards_under_replicated, 3);
    assert_eq!(cp.shards_without_majority, 1);
    assert_eq!(cp.meta_raft_is_leader, Some(true));
    assert_eq!(cp.meta_raft_term, Some(9));
    assert_eq!(cp.meta_raft_last_log_index, Some(420));
    assert_eq!(cp.auth_rejected_total, 5);
}

#[test]
fn bench_validation_summaries_and_cli_commands_cover_all_scenarios() {
    use super::bench::{StartBenchRequest, summarize_detailed, validate_request};

    let settings = sample_settings();
    let base_req = |scenario: &str| StartBenchRequest {
        scenario: scenario.to_string(),
        namespace: Some("prod".to_string()),
        target: "orders".to_string(),
        total: Some(100),
        warmup: Some(10),
        payload_bytes: Some(128),
        concurrency: Some(2),
        batch: Some(16),
        in_flight: Some(2),
        keys: Some(4),
        duration_secs: None,
        fanout: Some(3),
    };

    for scenario in ["ingest", "latency", "fanout", "cache"] {
        let resolved = validate_request(base_req(scenario), &settings)
            .ok()
            .expect(scenario);
        assert_eq!(resolved.scenario, scenario);
        assert_eq!(resolved.namespace, "prod");
    }

    // Parameter bound rejections
    let mut bad = base_req("ingest");
    bad.target = "  ".to_string();
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("ingest");
    bad.total = Some(0);
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("ingest");
    bad.warmup = Some(100_000);
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("ingest");
    bad.concurrency = Some(0);
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("ingest");
    bad.batch = Some(0);
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("ingest");
    bad.in_flight = Some(999);
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("ingest");
    bad.keys = Some(99_999);
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("ingest");
    bad.duration_secs = Some(0.1);
    assert!(validate_request(bad, &settings).is_err());

    let mut bad = base_req("fanout");
    bad.fanout = Some(0);
    assert!(validate_request(bad, &settings).is_err());

    // Summaries for ingest, cache, and unknown
    let ingest = summarize_detailed(
        &serde_json::json!({
            "scenario": "ingest",
            "throughput_msg_s": 10000.0,
            "throughput_mb_s": 2.5,
            "acked_throughput_msg_s": 9800.0,
            "acked_throughput_mb_s": 2.45,
            "batch_ack_latency_us": { "p50": 100, "p99": 400, "p999": 800, "max": 1200 }
        }),
        256,
    );
    assert_eq!(ingest.len(), 2);
    assert_eq!(ingest[1].p99_us, Some(400));

    let cache = summarize_detailed(
        &serde_json::json!({
            "scenario": "cache",
            "put": { "throughput_op_s": 4000.0, "latency_us": { "p50": 50, "p99": 200, "p999": 400, "max": 600 } },
            "get": { "throughput_op_s": 12000.0, "latency_us": { "p50": 20, "p99": 90, "p999": 150, "max": 300 } }
        }),
        128,
    );
    assert_eq!(cache.len(), 2);
    assert_eq!(cache[0].label, "put");
    assert_eq!(cache[1].label, "get");

    assert!(summarize_detailed(&serde_json::json!({"scenario": "other"}), 64).is_empty());
}

#[tokio::test]
async fn router_exercises_controlplane_metrics_bench_and_sse_error_paths() {
    use std::collections::BTreeMap;

    use axum::routing::{delete, get, post};

    use super::metrics::MetricsConfig;

    // Mock control plane + metrics HTTP server
    let mock_cp = axum::Router::new()
        .route(
            "/v1/nodes",
            get(|| async {
                axum::Json(serde_json::json!({
                    "items": [
                        { "node_id": "broker-0", "endpoint": "127.0.0.1:5000", "status": "alive", "lifecycle": "active" }
                    ]
                }))
            }),
        )
        .route(
            "/v1/shard-assignments",
            get(|| async {
                axum::Json(serde_json::json!({
                    "items": [
                        { "tenant_id": "acme", "namespace": "default", "stream": "orders", "shard": 0, "kind": "stream", "leader": "broker-0", "replicas": ["broker-0"] }
                    ]
                }))
            }),
        )
        .route(
            "/v1/tenants/acme/namespaces",
            get(|| async {
                axum::Json(serde_json::json!({ "items": [{ "namespace": "default" }] }))
            }),
        )
        .route(
            "/v1/tenants/acme/namespaces/default/streams",
            get(|| async {
                axum::Json(serde_json::json!({
                    "items": [{ "stream": "orders", "shards": 1, "replication_factor": 1 }]
                }))
            }),
        )
        .route(
            "/v1/tenants/acme/namespaces/default/caches",
            get(|| async {
                axum::Json(serde_json::json!({
                    "items": [{ "cache": "config", "shards": 1, "replication_factor": 1 }]
                }))
            }),
        )
        .route(
            "/v1/placement/plan",
            get(|| async {
                axum::Json(serde_json::json!({
                    "paused": false,
                    "under_replicated": [],
                    "moves": []
                }))
            }),
        )
        .route(
            "/v1/placement/replication",
            get(|| async {
                axum::Json(serde_json::json!({ "under_replicated": [], "shards": [] }))
            }),
        )
        .route(
            "/v1/fleet/features",
            get(|| async { axum::Json(serde_json::json!({ "features": [] })) }),
        )
        .route(
            "/v1/placement/pause",
            post(|| async { axum::Json(serde_json::json!({ "paused": true })) }),
        )
        .route(
            "/v1/placement/resume",
            post(|| async { axum::Json(serde_json::json!({ "paused": false })) }),
        )
        .route(
            "/v1/shard-moves",
            get(|| async { axum::Json(serde_json::json!({ "moves": [] })) }).post(|| async {
                axum::Json(serde_json::json!({ "dry_run": true, "accepted": true }))
            }),
        )
        .route(
            "/v1/shard-moves/acme/default/orders/0",
            delete(|| async { axum::Json(serde_json::json!({ "cancelled": true })) }),
        )
        .route(
            "/v1/nodes/broker-0/drain",
            post(|| async {
                axum::Json(serde_json::json!({ "node_id": "broker-0", "status": { "lifecycle": "draining" } }))
            }),
        )
        .route(
            "/v1/audit",
            get(|| async {
                axum::Json(serde_json::json!({
                    "entries": [{ "id": 1, "action": "placement.pause" }]
                }))
            }),
        )
        .route(
            "/v1/tenants/acme/rbac/policies",
            get(|| async { axum::Json(serde_json::json!({ "items": [] })) }),
        )
        .route(
            "/v1/tenants/acme/rbac/groupings",
            get(|| async { axum::Json(serde_json::json!({ "items": [] })) }),
        )
        .route(
            "/metrics",
            get(|| async {
                "felix_ready_state 1\n\
                 felix_placement_lease_held 1\n\
                 felix_meta_raft_is_leader 1\n\
                 felix_meta_raft_term 3\n"
            }),
        );

    let cp_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let cp_addr = cp_listener.local_addr().unwrap();
    let cp_srv = tokio::spawn(async move {
        let _ = axum::serve(cp_listener, mock_cp).await;
    });

    let ui_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ui_addr = ui_listener.local_addr().unwrap();
    let mut settings = sample_settings();
    settings.controlplane_url = Some(format!("http://{cp_addr}"));
    let mut overrides = BTreeMap::new();
    overrides.insert("broker-0".to_string(), format!("http://{cp_addr}"));
    overrides.insert("broker-down".to_string(), "http://127.0.0.1:1".to_string());
    let state = Arc::new(
        AppState::with_metrics(
            settings,
            ui_addr,
            false,
            MetricsConfig {
                metrics_port: cp_addr.port(),
                broker_overrides: overrides,
                controlplane_url: Some(format!("http://{cp_addr}")),
            },
        )
        .unwrap(),
    );
    let sampler = state.spawn_metrics_sampler();
    let app = router(Arc::clone(&state));
    let ui_srv = tokio::spawn(async move {
        let _ = axum::serve(ui_listener, app).await;
    });

    let http = reqwest::Client::new();
    let base = format!("http://{ui_addr}");

    // Exercise control-plane GET endpoints
    for path in [
        "/api/overview?namespace=default",
        "/api/nodes",
        "/api/shards",
        "/api/placement",
        "/api/audit?limit=10",
        "/api/rbac",
        "/api/activity",
        "/api/metrics/snapshot",
        "/api/bench",
    ] {
        let res = http.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(res.status(), reqwest::StatusCode::OK, "{path}");
    }

    // Exercise control-plane POST endpoints with X-Felix-UI
    for (path, body) in [
        ("/api/placement/pause", serde_json::json!({})),
        ("/api/placement/resume", serde_json::json!({})),
        (
            "/api/shard-moves",
            serde_json::json!({
                "namespace": "default",
                "name": "orders",
                "shard": 0,
                "kind": "stream",
                "destination": "broker-1",
                "dry_run": true
            }),
        ),
        (
            "/api/shard-moves/cancel",
            serde_json::json!({
                "namespace": "default",
                "name": "orders",
                "shard": 0,
                "kind": "stream"
            }),
        ),
        ("/api/nodes/broker-0/drain", serde_json::json!({})),
    ] {
        let res = http
            .post(format!("{base}{path}"))
            .header("X-Felix-UI", "1")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(res.status(), reqwest::StatusCode::OK, "{path}");
    }

    // Bench validation errors, cancel when idle, and bench SSE stream snapshot
    let bad_bench = http
        .post(format!("{base}/api/bench/start"))
        .header("X-Felix-UI", "1")
        .json(&serde_json::json!({ "scenario": "nope", "target": "orders" }))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_bench.status(), reqwest::StatusCode::BAD_REQUEST);

    let cancel_idle = http
        .post(format!("{base}/api/bench/cancel"))
        .header("X-Felix-UI", "1")
        .send()
        .await
        .unwrap();
    assert_eq!(cancel_idle.status(), reqwest::StatusCode::NOT_FOUND);

    // Bench SSE delivers initial snapshot
    let mut bench_sse = http
        .get(format!("{base}/api/bench/stream"))
        .send()
        .await
        .unwrap();
    assert_eq!(bench_sse.status(), reqwest::StatusCode::OK);
    let chunk = tokio::time::timeout(std::time::Duration::from_secs(5), bench_sse.chunk())
        .await
        .expect("bench sse chunk")
        .unwrap()
        .unwrap();
    assert!(String::from_utf8_lossy(&chunk).contains("event: state"));
    drop(bench_sse);

    // SSE validation error on invalid tail start position
    let bad_tail = http
        .get(format!("{base}/api/streams/default/orders/tail?from=bogus"))
        .send()
        .await
        .unwrap();
    assert_eq!(bad_tail.status(), reqwest::StatusCode::BAD_REQUEST);

    // SSE slot exhaustion returns 429
    let permits: Vec<_> = (0..super::state::MAX_LIVE_STREAMS)
        .map(|_| Arc::clone(&state.sse_slots).try_acquire_owned().unwrap())
        .collect();
    for path in [
        "/api/streams/default/orders/tail?from=latest",
        "/api/caches/default/config/watch?prefix=a",
        "/api/metrics/stream",
        "/api/bench/stream",
    ] {
        let res = http.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(
            res.status(),
            reqwest::StatusCode::TOO_MANY_REQUESTS,
            "{path}"
        );
    }
    drop(permits);

    // Activity recorded all the mutating calls
    assert!(!state.activities().is_empty());

    sampler.abort();
    ui_srv.abort();
    cp_srv.abort();
}
