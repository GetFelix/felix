//! Tenant, cluster-default, and namespace storage quota limit models.
//!
//! Limits live in control-plane metadata (level 74) and are exported/imported
//! with backups. See `docs/tenant-storage-quotas-design.md`, "Limits and who
//! sets them".

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// A per-tenant storage limit override.
///
/// Absence of a record means the tenant falls back to the cluster default
/// limit (if any). `Unlimited` explicitly overrides a cluster default so the
/// tenant is not limited.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TenantStorageLimit {
    /// Explicit byte ceiling across all durable shards of the tenant
    /// (replicated bytes).
    Bytes { bytes: u64 },
    /// Explicitly exempt from the cluster default storage limit.
    Unlimited,
}

/// Snapshot of all configured storage limits in the control plane.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct StorageLimits {
    /// Cluster-wide default limit in bytes for tenants without an override.
    pub default_bytes: Option<u64>,
    /// Per-tenant overrides keyed by `tenant_id`.
    pub tenants: BTreeMap<String, TenantStorageLimit>,
    /// Per-namespace limits keyed by `(tenant_id, namespace)`.
    pub namespaces: BTreeMap<(String, String), u64>,
}

impl StorageLimits {
    /// Effective byte limit for `tenant_id`, resolving explicit overrides and
    /// falling back to `default_bytes`.
    pub fn effective_tenant_limit(&self, tenant_id: &str) -> Option<u64> {
        match self.tenants.get(tenant_id) {
            Some(TenantStorageLimit::Bytes { bytes }) => Some(*bytes),
            Some(TenantStorageLimit::Unlimited) => None,
            None => self.default_bytes,
        }
    }

    /// Configured byte limit for `(tenant_id, namespace)`, if any.
    pub fn namespace_limit(&self, tenant_id: &str, namespace: &str) -> Option<u64> {
        self.namespaces
            .get(&(tenant_id.to_string(), namespace.to_string()))
            .copied()
    }

    /// Whether `tenant_id` has an effective tenant limit or at least one
    /// namespace limit.
    pub fn has_any_limit_for_tenant(&self, tenant_id: &str) -> bool {
        self.effective_tenant_limit(tenant_id).is_some()
            || self
                .namespaces
                .keys()
                .any(|(tenant, _)| tenant == tenant_id)
    }

    /// Remove all limits owned by `tenant_id` when the tenant is deleted.
    pub fn remove_tenant(&mut self, tenant_id: &str) {
        self.tenants.remove(tenant_id);
        self.namespaces.retain(|(tenant, _), _| tenant != tenant_id);
    }

    /// Remove a namespace's limit when that namespace is deleted.
    pub fn remove_namespace(&mut self, tenant_id: &str, namespace: &str) {
        self.namespaces
            .remove(&(tenant_id.to_string(), namespace.to_string()));
    }
}
