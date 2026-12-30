//! Arguments for `felixctl ui`.

use clap::Args;

/// Serve the local web console for the active context.
#[derive(Debug, Clone, Args)]
pub(crate) struct UiArgs {
    /// Address and port to listen on. Must be loopback unless --allow-remote is set
    #[arg(long, value_name = "ADDR", default_value = "127.0.0.1:8090")]
    pub(crate) bind: String,

    /// Permit listening on a non-loopback address. Anyone who can reach the port
    /// acts with this context's credentials
    #[arg(long)]
    pub(crate) allow_remote: bool,

    /// Open the console URL in the default browser once the server is listening
    #[arg(long)]
    pub(crate) open: bool,

    /// Port of the brokers' Prometheus metrics listeners
    #[arg(long, value_name = "PORT", default_value_t = 8080)]
    pub(crate) metrics_port: u16,

    /// Metrics base URL of a broker, where the control plane host and --metrics-port
    /// do not reach it (for example node-1=http://127.0.0.1:8080). Repeat for more brokers
    #[arg(long, value_name = "NODE=URL", value_parser = parse_broker_metrics)]
    pub(crate) broker_metrics: Vec<(String, String)>,

    /// Optional metrics base URL of the control plane (for example http://127.0.0.1:8081)
    #[arg(long, value_name = "URL", value_parser = parse_http_url)]
    pub(crate) controlplane_metrics: Option<String>,
}

fn parse_broker_metrics(value: &str) -> Result<(String, String), String> {
    match value.split_once('=') {
        Some((node, url)) if !node.is_empty() && !url.is_empty() => {
            let normalized = parse_http_url(url)?;
            Ok((node.to_string(), normalized))
        }
        _ => Err(format!("expected NODE=URL, not {value:?}")),
    }
}

fn parse_http_url(value: &str) -> Result<String, String> {
    let trimmed = value.trim().trim_end_matches('/');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        Ok(trimmed.to_string())
    } else {
        Err(format!(
            "expected an http:// or https:// URL, not {value:?}"
        ))
    }
}
