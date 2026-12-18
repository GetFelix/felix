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
    keys.current = key.kid.clone();
    keys.keys.push(key);
    Ok(keys.clone())
}
