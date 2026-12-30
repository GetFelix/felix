//! `felixctl ui`: local Mission Control web console over the active context.
//!
//! Serves a self-contained single-page application on loopback (unless
//! `--allow-remote` is passed) backed by the context's real broker and
//! control-plane credentials. Credentials never leave this process.

mod api;
mod assets;
mod bench;
mod metrics;
mod security;
mod sse;
mod state;

use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::extract::DefaultBodyLimit;
use axum::middleware;
use axum::routing::{get, post};
use tokio::net::TcpListener;

use crate::cli::UiArgs;
use crate::context::Settings;
use crate::error::{Exit, MarkExit, fail};
use crate::output::Output;

use self::metrics::MetricsConfig;
use self::state::AppState;

/// Cap request bodies at 1 MiB so a malformed publish or put cannot exhaust RAM.
const MAX_BODY_BYTES: usize = 1024 * 1024;

/// Entry point for `felixctl ui`.
pub(crate) async fn run(args: &UiArgs, settings: &Settings, out: &Output) -> anyhow::Result<()> {
    let addr = validate_bind(&args.bind, args.allow_remote)?;
    let listener = TcpListener::bind(addr)
        .await
        .mark(Exit::Usage, format!("bind {}", addr))?;
    let bound = listener
        .local_addr()
        .mark(Exit::Failure, "read bound address")?;
    let url = console_url(bound);

    let metrics_config = MetricsConfig {
        metrics_port: args.metrics_port,
        broker_overrides: args.broker_metrics.iter().cloned().collect(),
        controlplane_url: args.controlplane_metrics.clone(),
    };
    let state = Arc::new(AppState::with_metrics(
        settings.clone(),
        bound,
        args.allow_remote,
        metrics_config,
    )?);
    let sampler = state.spawn_metrics_sampler();
    let app = router(Arc::clone(&state));

    if out.json {
        out.json_value(&serde_json::json!({
            "url": url,
            "addr": bound.to_string(),
            "context": settings.context,
            "tenant": settings.tenant,
            "namespace": settings.namespace,
            "metrics_port": args.metrics_port,
        }))?;
    } else {
        out.text(&format!(
            "Felix Mission Control listening at {url}\n\
             Press Ctrl-C to stop."
        ))?;
        if args.allow_remote && !bound.ip().is_loopback() {
            eprintln!(
                "warning: --allow-remote is active on {bound}; anyone who can reach \
                 this port acts with this context's credentials"
            );
        }
    }

    if args.open {
        let _ = open_browser(&url);
    }

    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .mark(Exit::Failure, "serve the web console");
    sampler.abort();
    let _ = state.bench.cancel();
    served
}

/// Build the full Axum router with security middleware and body cap.
fn router(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/", get(assets::index))
        .route("/assets/tokens.css", get(assets::tokens_css))
        .route("/assets/app.css", get(assets::app_css))
        .route("/assets/app.js", get(assets::app_js))
        .route("/assets/logo-dark.svg", get(assets::logo_dark_svg))
        .route("/assets/logo-light.svg", get(assets::logo_light_svg))
        .route("/favicon.svg", get(assets::favicon_svg))
        .route("/favicon.ico", get(assets::favicon_ico))
        .route("/api/session", get(api::session))
        .route("/api/overview", get(api::overview))
        .route("/api/nodes", get(api::nodes))
        .route("/api/shards", get(api::shards))
        .route("/api/inspect/shard", get(api::inspect_shard))
        .route("/api/inspect/subs", get(api::inspect_subs))
        .route(
            "/api/streams/{namespace}/{stream}/read",
            get(api::stream_read),
        )
        .route(
            "/api/streams/{namespace}/{stream}/offset-for-time",
            get(api::stream_offset_for_time),
        )
        .route(
            "/api/streams/{namespace}/{stream}/publish",
            post(api::stream_publish),
        )
        .route(
            "/api/streams/{namespace}/{stream}/tail",
            get(sse::stream_tail),
        )
        .route(
            "/api/caches/{namespace}/{cache}/key",
            get(api::cache_get)
                .put(api::cache_put)
                .delete(api::cache_delete),
        )
        .route(
            "/api/caches/{namespace}/{cache}/counter",
            get(api::counter_get).post(api::counter_add),
        )
        .route(
            "/api/caches/{namespace}/{cache}/watch",
            get(sse::cache_watch),
        )
        .route(
            "/api/groups/{namespace}/{stream}/{group}",
            get(api::group_describe),
        )
        .route(
            "/api/groups/{namespace}/{stream}/{group}/create",
            post(api::group_create),
        )
        .route(
            "/api/groups/{namespace}/{stream}/{group}/seek",
            post(api::group_seek),
        )
        .route(
            "/api/groups/{namespace}/{stream}/{group}/redrive",
            post(api::group_redrive),
        )
        .route(
            "/api/groups/{namespace}/{stream}/{group}/discard",
            post(api::group_discard),
        )
        .route("/api/audit", get(api::audit_list))
        .route("/api/activity", get(api::activity_list))
        .route("/api/placement", get(api::placement))
        .route("/api/placement/pause", post(api::placement_pause))
        .route("/api/placement/resume", post(api::placement_resume))
        .route("/api/shard-moves", post(api::shard_move))
        .route("/api/shard-moves/cancel", post(api::shard_move_cancel))
        .route("/api/nodes/{node}/drain", post(api::node_drain))
        .route("/api/rbac", get(api::rbac))
        .route("/api/metrics/snapshot", get(api::metrics_snapshot))
        .route("/api/metrics/stream", get(sse::metrics_stream))
        .route("/api/bench", get(api::bench_state))
        .route("/api/bench/start", post(api::bench_start))
        .route("/api/bench/cancel", post(api::bench_cancel))
        .route("/api/bench/stream", get(sse::bench_stream))
        .layer(DefaultBodyLimit::max(MAX_BODY_BYTES))
        .layer(middleware::from_fn_with_state(
            Arc::clone(&state),
            security::guard,
        ))
        .with_state(state)
}

/// Parse `raw` as a `SocketAddr` and refuse non-loopback addresses unless
/// `allow_remote` is explicitly set.
fn validate_bind(raw: &str, allow_remote: bool) -> anyhow::Result<SocketAddr> {
    let addr: SocketAddr = raw.parse().mark(
        Exit::Usage,
        format!("parse --bind {raw:?} as IP:PORT (for example 127.0.0.1:8090)"),
    )?;
    if !addr.ip().is_loopback() && !allow_remote {
        return Err(fail(
            Exit::Usage,
            format!(
                "refusing to bind to non-loopback address {addr}: credentials stay in \
                 felixctl, so anyone reaching the port acts with them. Use 127.0.0.1 or \
                 [::1], or pass --allow-remote explicitly"
            ),
        ));
    }
    Ok(addr)
}

fn console_url(addr: SocketAddr) -> String {
    match addr {
        SocketAddr::V4(v4) => format!("http://{v4}"),
        SocketAddr::V6(v6) => format!("http://[{}]:{}", v6.ip(), v6.port()),
    }
}

fn open_browser(url: &str) -> std::io::Result<()> {
    #[cfg(target_os = "macos")]
    let mut cmd = {
        let mut c = std::process::Command::new("open");
        c.arg(url);
        c
    };
    #[cfg(target_os = "linux")]
    let mut cmd = {
        let mut c = std::process::Command::new("xdg-open");
        c.arg(url);
        c
    };
    #[cfg(target_os = "windows")]
    let mut cmd = {
        let mut c = std::process::Command::new("cmd");
        c.args(["/C", "start", "", url]);
        c
    };
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map(|_| ())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {}
        () = terminate => {}
    }
}

#[cfg(test)]
mod tests;
