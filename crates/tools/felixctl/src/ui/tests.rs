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
