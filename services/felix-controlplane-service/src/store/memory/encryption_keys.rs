//! Tenant encryption keys: add a version, read them.
use super::InMemoryStore;
use crate::model::{TenantEncryptionKey, TenantEncryptionKeys};
use crate::store::{StoreError, StoreResult};

pub(super) async fn get(
    store: &InMemoryStore,
    tenant_id: &str,
) -> StoreResult<TenantEncryptionKeys> {
    store
        .tenant_encryption_keys
        .read()
        .await
        .get(tenant_id)
        .cloned()
        .ok_or_else(|| StoreError::NotFound("encryption keys".into()))
}

/// Every tenant's keys, by tenant.
pub(super) async fn all(
    store: &InMemoryStore,
) -> std::collections::BTreeMap<String, TenantEncryptionKeys> {
    store
        .tenant_encryption_keys
        .read()
        .await
        .iter()
        .map(|(tenant_id, keys)| (tenant_id.clone(), keys.clone()))
        .collect()
}

/// Most key versions a tenant may hold. Each is a multi-KB sealed blob kept
/// in every replica's state and in every snapshot, and nothing removes one
/// yet. Checked in apply so every replica refuses at the same entry.
pub(crate) const MAX_KEYS_PER_TENANT: usize = 16;

/// Add `key` and make it current. The tenant must exist, so a key added
/// as the tenant is deleted cannot outlive it; the tenants lock is taken
/// first, as a delete takes it.
pub(super) async fn add(
    store: &InMemoryStore,
    tenant_id: &str,
    key: TenantEncryptionKey,
) -> StoreResult<TenantEncryptionKeys> {
    let tenants = store.tenants.read().await;
    if !tenants.contains_key(tenant_id) {
        return Err(StoreError::NotFound("tenant".into()));
    }
    let mut all = store.tenant_encryption_keys.write().await;
    let keys = all.entry(tenant_id.to_string()).or_default();
    if keys.keys.iter().any(|existing| existing.kid == key.kid) {
        return Err(StoreError::Conflict("kid already in use".into()));
    }
    if keys.keys.len() >= MAX_KEYS_PER_TENANT {
        return Err(StoreError::Conflict(format!(
            "tenant already holds the maximum of {MAX_KEYS_PER_TENANT} encryption keys"
        )));
    }
    keys.current = key.kid.clone();
    keys.keys.push(key);
    Ok(keys.clone())
}
