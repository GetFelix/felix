//! What every handler is handed: the store, auth, and this instance's settings.
use crate::store::MetadataStore;
use std::sync::Arc;

use crate::api::types::{FeatureFlags, Region};
use crate::auth::oidc::UpstreamOidcValidator;
use crate::config::NodeLivenessConfig;

/// Shared state injected into every handler.
#[derive(Clone)]
pub struct AppState {
    pub region: Region,
    pub api_version: String,
    pub features: FeatureFlags,
    pub store: Arc<MetadataStore>,
    pub oidc_validator: UpstreamOidcValidator,
    pub bootstrap_enabled: bool,
    /// Accepted bootstrap tokens, current first. More than one only during a
    /// rotation, so replacing the token is a rolling deploy rather than an
    /// outage — see [`crate::api::bootstrap::initialize`].
    pub bootstrap_tokens: Vec<String>,
    /// SHA-256 digests of the operator tokens the whole-store routes require.
    /// Members hold only digests, so no member can present the token itself.
    pub operator_token_digests: Vec<[u8; 32]>,
    pub node_liveness: NodeLivenessConfig,
    /// Whether this instance can serve, bounded and cached.
    pub readiness: Arc<crate::api::readiness::Readiness>,
    /// Requests currently being served, so a drain can say what it waited for.
    pub in_flight: felix_common::lifecycle::InFlight,
    /// Wakes this instance's placement loop and assignment long-polls.
    pub placement_wakes: Arc<crate::cluster::placement::PlacementWakes>,
    /// The limits an operator's move is held to, and the plan is previewed
    /// under: placement's own.
    pub move_policy: crate::cluster::placement::MovePolicy,
    /// A new cluster's fleet-feature finalize still being retried.
    pub new_cluster: Arc<crate::cluster::fleet::NewClusterFinalize>,
    /// Where this member's audit records go.
    pub audit: crate::audit::AuditSink,
    /// The public half of the encryption root key, which tenant keys are
    /// sealed under. The control plane never holds the private half. `None`
    /// turns tenant encryption keys off.
    pub encryption_root: Option<Arc<dyn felix_keys::KeyCustody>>,
    /// Ceilings enforced on stream creation (shards, replication factor, and
    /// streams per tenant).
    pub stream_limits: crate::config::StreamLimitsConfig,
}
