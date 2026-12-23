//! The log filter the services use when `RUST_LOG` is unset.

/// Filter for unit tests without `RUST_LOG`. In-process Raft clusters emit
/// per-tick info and heartbeat warnings that would bury real output.
pub const QUIET_TEST_LOG: &str = "warn,openraft=error";

/// Filter for a running service without `RUST_LOG`. openraft logs every
/// heartbeat of every shard at `info`. Its leader changes are kept, and the
/// recovery line that follows a heartbeat warning.
pub const DEFAULT_LOG: &str = "info,openraft=warn,openraft::engine::handler::server_state_handler=info,openraft::core::heartbeat::failure_log=info";

/// The filter for an unset `RUST_LOG`. Callers pass `cfg!(test)`, which this
/// crate cannot see for them.
pub const fn default_filter(quiet: bool) -> &'static str {
    if quiet { QUIET_TEST_LOG } else { DEFAULT_LOG }
}

/// `RUST_LOG` when it parses, else [`default_filter`].
#[cfg(feature = "logging")]
pub fn env_filter(quiet: bool) -> tracing_subscriber::EnvFilter {
    tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter(quiet)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quiet_only_in_tests() {
        assert_eq!(default_filter(true), QUIET_TEST_LOG);
        assert_eq!(default_filter(false), DEFAULT_LOG);
    }

    /// A quiet broker with many shards must not fill a disk with heartbeats.
    #[cfg(feature = "logging")]
    #[test]
    fn the_default_keeps_leader_changes_and_drops_heartbeats() {
        use tracing::Level;
        let subscriber = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(DEFAULT_LOG))
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            assert!(!tracing::enabled!(target: "openraft::core::raft_core", Level::INFO));
            assert!(tracing::enabled!(target: "openraft::core::raft_core", Level::WARN));
            assert!(tracing::enabled!(
                target: "openraft::engine::handler::server_state_handler",
                Level::INFO
            ));
            assert!(
                tracing::enabled!(target: "openraft::core::heartbeat::failure_log", Level::INFO)
            );
            assert!(tracing::enabled!(target: "felix_broker_service", Level::INFO));
        });
    }
}
