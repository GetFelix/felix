//! Security headers, DNS-rebinding Host checks, and CSRF guards for `felixctl ui`.
//!
//! Credentials remain in the `felixctl` process, so any browser page that can
//! reach this server acts with those grants. Three defences apply on every
//! request:
//! 1. Strict CSP with zero inline script or external origins.
//! 2. `Host` verification against the bound address (stops DNS rebinding).
//! 3. Mutating `/api/*` requests require `X-Felix-UI: 1` and a same-origin
//!    `Origin` / `Sec-Fetch-Site`.

use std::net::SocketAddr;
use std::sync::Arc;

use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde_json::json;

use super::state::AppState;

/// Strict policy: self-hosted assets only, no inline scripts or styles, no frames.
pub(super) const CSP_HEADER: &str = "default-src 'self'; script-src 'self'; style-src 'self'; \
    img-src 'self' data:; connect-src 'self'; object-src 'none'; base-uri 'none'; \
    form-action 'none'; frame-ancestors 'none'";

/// Custom header required on every mutating `/api/*` request.
pub(super) const CSRF_HEADER: &str = "x-felix-ui";

/// Enforce Host, CSRF, and response security headers on every request.
pub(super) async fn guard(
    State(state): State<Arc<AppState>>,
    request: Request,
    next: Next,
) -> Response {
    let path = request.uri().path().to_string();
    let method = request.method().clone();
    let headers = request.headers();

    if let Err(reason) = check_host(headers, state.bind_addr, state.allow_remote) {
        return reject(StatusCode::FORBIDDEN, reason);
    }
    if path.starts_with("/api/")
        && is_mutating(&method)
        && let Err(reason) = check_csrf(headers, state.bind_addr, state.allow_remote)
    {
        return reject(StatusCode::FORBIDDEN, reason);
    }

    let mut response = next.run(request).await;
    apply_headers(response.headers_mut(), &path);
    response
}

pub(super) fn is_mutating(method: &Method) -> bool {
    matches!(
        *method,
        Method::POST | Method::PUT | Method::PATCH | Method::DELETE
    )
}

/// Reject unexpected `Host` headers to stop DNS rebinding from reaching loopback.
pub(super) fn check_host(
    headers: &HeaderMap,
    bind_addr: SocketAddr,
    allow_remote: bool,
) -> Result<(), &'static str> {
    let Some(raw) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return Err("missing Host header");
    };
    let host = strip_port(raw);
    if is_loopback_host(host) {
        return Ok(());
    }
    if allow_remote {
        let bound_ip = bind_addr.ip().to_string();
        if bind_addr.ip().is_unspecified() || host.eq_ignore_ascii_case(&bound_ip) {
            return Ok(());
        }
    }
    Err("refused Host header: only the console's own address is allowed")
}

/// Require `X-Felix-UI: 1`, same-origin `Sec-Fetch-Site`, and a matching `Origin`.
pub(super) fn check_csrf(
    headers: &HeaderMap,
    bind_addr: SocketAddr,
    allow_remote: bool,
) -> Result<(), &'static str> {
    let has_marker = headers
        .get(CSRF_HEADER)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "1");
    if !has_marker {
        return Err("missing X-Felix-UI header on mutating request");
    }
    if let Some(site) = headers.get("sec-fetch-site").and_then(|v| v.to_str().ok())
        && !matches!(site, "same-origin" | "none")
    {
        return Err("cross-site request refused by Sec-Fetch-Site");
    }
    if let Some(origin) = headers.get(header::ORIGIN).and_then(|v| v.to_str().ok()) {
        let Some(origin_authority) = origin_authority(origin) else {
            return Err("invalid Origin header");
        };
        let req_host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default();
        if !origin_authority.eq_ignore_ascii_case(req_host) {
            let origin_host = strip_port(origin_authority);
            if !(allow_remote && bind_addr.ip().is_unspecified())
                || !origin_host.eq_ignore_ascii_case(strip_port(req_host))
            {
                return Err("Origin does not match Host");
            }
        }
    }
    Ok(())
}

fn apply_headers(headers: &mut HeaderMap, path: &str) {
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP_HEADER),
    );
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    if path.starts_with("/api/") {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
}

fn reject(status: StatusCode, message: &str) -> Response {
    let mut response = (status, axum::Json(json!({ "error": message }))).into_response();
    apply_headers(response.headers_mut(), "/api/");
    response
}

fn is_loopback_host(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host == "127.0.0.1"
        || host == "[::1]"
        || host == "::1"
}

fn strip_port(authority: &str) -> &str {
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            return &authority[..=end + 1];
        }
        return authority;
    }
    authority
        .rsplit_once(':')
        .map_or(authority, |(host, _)| host)
}

fn origin_authority(origin: &str) -> Option<&str> {
    let rest = origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))?;
    let authority = rest.split('/').next()?;
    (!authority.is_empty()).then_some(authority)
}
