//! `FELIX_SHARD_ENGINE`, retired: shards run only on Raft
//! (`docs/hybrid-retirement.md`).
use anyhow::{Result, anyhow};

/// The engine a new metadata group records in its identity.
pub(crate) const RAFT_ENGINE: &str = "raft";

/// Accept `raft`, so an old manifest still starts, and refuse everything
/// else. `hybrid` gets its own message so nobody believes they still run it.
pub(super) fn refuse_retired_shard_engine(value: &str) -> Result<()> {
    match value.trim().to_ascii_lowercase().as_str() {
        RAFT_ENGINE => Ok(()),
        "hybrid" => Err(anyhow!(
            "FELIX_SHARD_ENGINE=hybrid is refused: the hybrid shard engine was removed and \
             shards run only on Raft; leave FELIX_SHARD_ENGINE unset"
        )),
        other => Err(anyhow!(
            "invalid FELIX_SHARD_ENGINE '{other}'; it is retired, and only 'raft' is accepted"
        )),
    }
}

/// Check `FELIX_SHARD_ENGINE` when it is set.
pub(super) fn check_shard_engine_env() -> Result<()> {
    match std::env::var("FELIX_SHARD_ENGINE") {
        Ok(value) => refuse_retired_shard_engine(&value),
        Err(_) => Ok(()),
    }
}
