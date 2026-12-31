//! Tenant encryption keys: add a version, reseal one, read them.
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

/// Every tenant's keys, deleted tenants' key id tombstones, and the key
/// counter at that moment, as in [`encrypting`].
pub(super) async fn all(
    store: &InMemoryStore,
) -> (
    std::collections::BTreeMap<String, TenantEncryptionKeys>,
    std::collections::BTreeMap<String, Vec<String>>,
    u64,
) {
    let keys = store.tenant_encryption_keys.read().await;
    let all = keys
        .iter()
        .map(|(tenant_id, keys)| (tenant_id.clone(), keys.clone()))
        .collect();
    let deleted = store
        .deleted_tenant_encryption_keys
        .read()
        .await
        .iter()
        .filter(|(_, kids)| !kids.is_empty())
        .map(|(tenant_id, kids)| (tenant_id.clone(), kids.iter().cloned().collect()))
        .collect();
    let seq = store.tenant_key_counter.read().await.seq;
    (all, deleted, seq)
}

/// Deleted tenants' encryption key id tombstones, sorted by tenant and key id.
pub(super) async fn deleted(store: &InMemoryStore) -> Vec<(String, Vec<String>)> {
    store
        .deleted_tenant_encryption_keys
        .read()
        .await
        .iter()
        .filter(|(_, kids)| !kids.is_empty())
        .map(|(tenant_id, kids)| (tenant_id.clone(), kids.iter().cloned().collect()))
        .collect()
}

/// Which of `tenants` have a key, sorted, and the key counter at that
/// moment: every write that raises it holds the keys' lock, taken here first
/// too. An answer at the same count or a later one that lacks one of them
/// was therefore read after that tenant was deleted.
pub(super) async fn encrypting(
    store: &InMemoryStore,
    tenants: &std::collections::BTreeSet<&str>,
) -> (Vec<String>, u64) {
    let keys = store.tenant_encryption_keys.read().await;
    let named = tenants
        .iter()
        .filter(|tenant| keys.contains_key(**tenant))
        .map(|tenant| (*tenant).to_owned())
        .collect();
    let seq = store.tenant_key_counter.read().await.seq;
    (named, seq)
}

/// Most key versions a tenant may hold, retired ones not counted. Each is a
/// multi-KB sealed blob kept in every replica's state and in every
/// snapshot; a retire removes one and frees its slot. Checked in apply so
/// every replica refuses at the same entry.
pub(crate) const MAX_KEYS_PER_TENANT: usize = 16;

/// Add `key` and make it current. The tenant must exist, so a key added
/// as the tenant is deleted cannot outlive it; the tenants lock is taken
/// first, as a delete takes it.
///
/// With `count` (level 67) the key counter goes up, starting from 1 if it
/// had not started, and the version `key` replaces records the new value as
/// its `superseded_seq`: a census taken against keys at or above it was
/// taken by a broker that no longer makes keyrings wrapped to that version.
pub(super) async fn add(
    store: &InMemoryStore,
    tenant_id: &str,
    mut key: TenantEncryptionKey,
    count: bool,
) -> StoreResult<TenantEncryptionKeys> {
    let tenants = store.tenants.read().await;
    if !tenants.contains_key(tenant_id) {
        return Err(StoreError::NotFound("tenant".into()));
    }
    let mut all = store.tenant_encryption_keys.write().await;
    // A deleted tenant's key id too: a broker drops its copy by id.
    let deleted = store
        .deleted_tenant_encryption_keys
        .read()
        .await
        .get(tenant_id)
        .is_some_and(|gone| gone.contains(&key.kid));
    if deleted {
        return Err(StoreError::Conflict("kid already in use".into()));
    }
    let keys = all.entry(tenant_id.to_string()).or_default();
    // A retired id too: a broker drops its copy of a version by id.
    if keys.keys.iter().any(|existing| existing.kid == key.kid)
        || keys.retired.iter().any(|gone| gone.kid == key.kid)
    {
        return Err(StoreError::Conflict("kid already in use".into()));
    }
    if keys.keys.len() >= MAX_KEYS_PER_TENANT {
        return Err(StoreError::Conflict(format!(
            "tenant already holds the maximum of {MAX_KEYS_PER_TENANT} encryption keys"
        )));
    }
    key.superseded_seq = 0;
    if count {
        let mut counter = store.tenant_key_counter.write().await;
        counter.seq = counter.seq.max(1) + 1;
        let replaced = keys.current.clone();
        if let Some(version) = keys.keys.iter_mut().find(|held| held.kid == replaced) {
            version.superseded_seq = counter.seq;
        }
    }
    keys.current = key.kid.clone();
    keys.keys.push(key);
    Ok(keys.clone())
}

/// Replace the sealed form of version `kid` with `sealed`. The version keeps
/// its place, its age and whether it is current: only the root key it is
/// sealed under changes. `NotFound` when the tenant or the version is gone.
pub(super) async fn reseal(
    store: &InMemoryStore,
    tenant_id: &str,
    kid: &str,
    sealed: String,
) -> StoreResult<TenantEncryptionKeys> {
    let mut all = store.tenant_encryption_keys.write().await;
    let keys = all
        .get_mut(tenant_id)
        .ok_or_else(|| StoreError::NotFound("encryption keys".into()))?;
    let version = keys
        .keys
        .iter_mut()
        .find(|existing| existing.kid == kid)
        .ok_or_else(|| StoreError::NotFound("encryption key".into()))?;
    version.sealed = sealed;
    Ok(keys.clone())
}

#[cfg(test)]
mod tests;
