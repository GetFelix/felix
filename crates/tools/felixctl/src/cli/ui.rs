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
}
