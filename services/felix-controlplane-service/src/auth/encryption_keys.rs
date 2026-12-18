//! Tenant encryption keys for storage at rest:
//! `/v1/tenants/{tenant_id}/encryption-keys`.
//!
//! A tenant has none until one is added here, and a tenant with none is
//! stored in the clear, so turning encryption on is this one call. The
//! control plane generates the key pair, seals its private half under the
//! public half of the root key, and stores only the sealed form. It never
//! holds the root's private half, so it cannot open what it stores. Brokers
//! read the sealed keys and open them with their own custody.
//!
//! The seal binds the cluster (the metadata group's id, empty for the
//! in-memory store) and the tenant, so a sealed key copied to another tenant
//! or another cluster does not open. See "Sealing a tenant key" in
//! `docs/encryption-at-rest-design.md`.
use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use base64::Engine as _;
use felix_keys::{HybridPrivateKey, SealedTenantKey};

use crate::api::AppState;
use crate::api::ensure_tenant_exists;
use crate::api::error::{
    ApiError, api_conflict, api_error, api_internal, api_internal_message, api_not_enabled,
    api_not_found,
};
use crate::auth::bearer::{require_cluster_action, require_tenant_action};
use crate::auth::rbac::authorize::{ACTION_NODE_VIEW, ACTION_TENANT_MANAGE, ParsedObject};
use crate::model::{EncryptionKeysSnapshot, TenantEncryptionKey, TenantEncryptionKeys};
use crate::store::identity::{GroupIdentity, IdentityPending};
use crate::store::{StoreError, StoreResult};

/// The tenant's sealed encryption keys. Brokers read these: the blobs are
/// ciphertext under the root key, so `node.view` is enough.
#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant_id}/encryption-keys",
    tag = "auth",
    params(("tenant_id" = String, Path, description = "Tenant identifier")),
    responses(
        (status = 200, body = TenantEncryptionKeys),
        (status = 403),
        (status = 404, description = "No such tenant, or it has no encryption key")
    )
)]
pub async fn list_encryption_keys(
    Path(tenant_id): Path<String>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<TenantEncryptionKeys>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_VIEW).await?;
    answer(state.store.get_tenant_encryption_keys(&tenant_id).await)
}

/// Every tenant's sealed encryption keys: what a broker reads at start, and
/// again on each refresh, so it holds them before it opens a shard.
#[utoipa::path(
    get,
    path = "/v1/encryption-keys",
    tag = "auth",
    responses((status = 200, body = EncryptionKeysSnapshot), (status = 403))
)]
pub async fn all_encryption_keys(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<EncryptionKeysSnapshot>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_VIEW).await?;
    let tenants = state
        .store
        .all_tenant_encryption_keys()
        .await
        .map_err(|err| api_internal("failed to read encryption keys", &err))?;
    Ok(Json(EncryptionKeysSnapshot { tenants }))
}

/// Generate a new encryption key version for the tenant, sealed under the
/// root key, and make it current. The first one turns encryption on for the
/// tenant's new data. A tenant holds at most 16 versions; a 17th is refused
/// with 409.
#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant_id}/encryption-keys",
    tag = "auth",
    params(("tenant_id" = String, Path, description = "Tenant identifier")),
    responses(
        (status = 201, body = TenantEncryptionKeys),
        (status = 403),
        (status = 404, description = "No such tenant, or no root key is configured"),
        (status = 409, description = "The tenant already holds the maximum of 16 keys"),
        (status = 503, description = "The metadata group has not recorded its identity yet")
    )
)]
pub async fn add_encryption_key(
    Path(tenant_id): Path<String>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<TenantEncryptionKeys>), ApiError> {
    let target = ParsedObject::Tenant {
        tenant_id: tenant_id.clone(),
    };
    require_tenant_action(&state, &tenant_id, &headers, ACTION_TENANT_MANAGE, &target).await?;
    ensure_tenant_exists(&state, &tenant_id).await?;
    let Some(root) = state.encryption_root.clone() else {
        return Err(api_not_enabled(
            "encryption at rest is not configured: set FELIX_ENCRYPTION_ROOT_PUBLIC_KEY_FILE \
             or FELIX_ENCRYPTION_TRANSIT_ADDR",
        ));
    };
    let cluster = cluster_id(&state).await?;
    let context = SealedTenantKey::context(&cluster, &tenant_id);
    // Generated here, not in the store: under Raft every replica applies the
    // command, and they must all install the same key. On a blocking thread,
    // since a transit root seals by asking its KMS.
    let sealed = tokio::task::spawn_blocking(move || {
        HybridPrivateKey::generate()
            .and_then(|private| SealedTenantKey::seal(&private, root.as_ref(), &context))
    })
    .await
    .map_err(|err| {
        tracing::error!(error = %err, "tenant key sealing stopped");
        api_internal_message("failed to make a tenant encryption key")
    })?
    .map_err(|err| {
        tracing::error!(error = %err, "failed to make a tenant encryption key");
        api_internal_message("failed to make a tenant encryption key")
    })?;
    let key = TenantEncryptionKey {
        kid: sealed.id().to_string(),
        sealed: base64::engine::general_purpose::STANDARD.encode(sealed.encode()),
        created_at_secs: chrono::Utc::now().timestamp(),
    };
    let Json(keys) = answer(state.store.add_tenant_encryption_key(&tenant_id, key).await)?;
    Ok((StatusCode::CREATED, Json(keys)))
}

/// The cluster a seal binds: the metadata group's id, or empty for a store
/// with no group. A group that has not recorded one yet is asked again.
async fn cluster_id(state: &AppState) -> Result<String, ApiError> {
    match state.store.group_identity().await {
        Ok(identity) => cluster_of(identity),
        Err(err) => Err(api_internal("failed to read the cluster identity", &err)),
    }
}

fn cluster_of(identity: GroupIdentity) -> Result<String, ApiError> {
    match identity {
        GroupIdentity::Recorded(identity) => Ok(identity.group_id),
        GroupIdentity::NoGroup { .. } => Ok(String::new()),
        GroupIdentity::Pending => Err(api_error(
            StatusCode::SERVICE_UNAVAILABLE,
            "not_ready",
            &IdentityPending.to_string(),
        )),
    }
}

fn answer(
    result: StoreResult<TenantEncryptionKeys>,
) -> Result<Json<TenantEncryptionKeys>, ApiError> {
    match result {
        Ok(keys) => Ok(Json(keys)),
        Err(StoreError::NotFound(what)) => Err(api_not_found(&format!("{what} not found"))),
        Err(StoreError::Conflict(what)) => Err(api_conflict("conflict", &what)),
        Err(err) => Err(api_internal("failed to change encryption keys", &err)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_group_without_an_identity_yet_is_503_not_ready() {
        let err = cluster_of(GroupIdentity::Pending).expect_err("pending");
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.body.code, "not_ready");
    }
}
