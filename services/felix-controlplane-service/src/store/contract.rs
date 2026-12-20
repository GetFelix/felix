//! Behaviour every store backend must satisfy, written once and run against
//! each of them.
//!
//! Parity is the point: a rule that holds only in memory is a rule the
//! deployed system does not have. Each backend's tests call the `run_*`
//! entry points with a store of its own.
pub(crate) mod abandon_epochs;
pub(crate) mod cache_incarnations;
pub(crate) mod change_feeds;
pub(crate) mod declared_dead;
pub(crate) mod encryption_keys;
pub(crate) mod incarnations;
pub(crate) mod key_census;
pub(crate) mod mounts;
pub(crate) mod nodes;
pub(crate) mod pagination;
pub(crate) mod parity;
pub(crate) mod placement;
pub(crate) mod placement_acks;
pub(crate) mod raft_floors;
pub(crate) mod raft_targets;
pub(crate) mod rbac;
pub(crate) mod reform_epochs;
pub(crate) mod refresh_tokens;
pub(crate) mod resources;
pub(crate) mod revocations;
pub(crate) mod root_sequences;
pub(crate) mod shards;
pub(crate) mod signing_keys;
pub(crate) mod switch;
