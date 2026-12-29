//! Self-contained web assets compiled into `felixctl`.
//!
//! Serving every stylesheet, script and mark from memory means the console
//! works offline and behind any strict CSP with zero third-party requests.

use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

const INDEX_HTML: &str = include_str!("assets/index.html");
const TOKENS_CSS: &str = include_str!("assets/tokens.css");
const APP_CSS: &str = include_str!("assets/app.css");
const APP_JS: &str = include_str!("assets/app.js");
const LOGO_DARK_SVG: &str = include_str!("assets/logo-dark.svg");
const LOGO_LIGHT_SVG: &str = include_str!("assets/logo-light.svg");
const FAVICON_SVG: &str = include_str!("assets/favicon.svg");

pub(super) async fn index() -> Response {
    asset(INDEX_HTML, "text/html; charset=utf-8", "no-cache")
}

pub(super) async fn tokens_css() -> Response {
    asset(TOKENS_CSS, "text/css; charset=utf-8", "no-cache")
}

pub(super) async fn app_css() -> Response {
    asset(APP_CSS, "text/css; charset=utf-8", "no-cache")
}

pub(super) async fn app_js() -> Response {
    asset(APP_JS, "text/javascript; charset=utf-8", "no-cache")
}

pub(super) async fn logo_dark_svg() -> Response {
    asset(LOGO_DARK_SVG, "image/svg+xml; charset=utf-8", "no-cache")
}

pub(super) async fn logo_light_svg() -> Response {
    asset(LOGO_LIGHT_SVG, "image/svg+xml; charset=utf-8", "no-cache")
}

pub(super) async fn favicon_svg() -> Response {
    asset(FAVICON_SVG, "image/svg+xml; charset=utf-8", "no-cache")
}

pub(super) async fn favicon_ico() -> Response {
    StatusCode::NO_CONTENT.into_response()
}

fn asset(body: &'static str, content_type: &'static str, cache: &'static str) -> Response {
    let mut response = (StatusCode::OK, body).into_response();
    let headers = response.headers_mut();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static(cache));
    response
}
