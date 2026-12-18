//! Belonging to a cluster.
//!
//! [`membership`] registers this node and heartbeats; [`credential`] holds the
//! token it presents and refreshes it before expiry. [`catalog_sync`] keeps the
//! metadata catalog in step with the control plane, `revocation_sync` follows
//! its principal revocations, `tenant_keys` holds the tenant encryption keys
//! shards open under, `node_catalog` turns node
//! ids into addresses, and `client_endpoints` is what this broker tells a
//! client about where to connect. [`lease`] is the authority to serve at all:
//! renewed by the same heartbeat, checked cheaply on admission and against the
//! clock again before any record is committed. `controlplane_client` is the
//! HTTP client all of them share, with deadlines on every request.
//! `controlplane_view` keeps a copy of what the control plane said about this
//! broker's shards in the data directory.

pub mod catalog_sync;
pub(crate) mod client_endpoints;
pub(crate) mod controlplane_client;
pub(crate) mod controlplane_group;
pub(crate) mod controlplane_http;
pub(crate) mod controlplane_view;
pub mod credential;
pub(crate) mod feed_cursor;
pub mod lease;
pub mod membership;
pub(crate) mod node_catalog;
pub(crate) mod revocation_sync;
pub(crate) mod tenant_keys;
