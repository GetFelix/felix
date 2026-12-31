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
//!
//! A root rotation moves each version to the new root without changing the
//! key pair: something that holds the old root's private half reseals it and
//! puts it back with `PUT .../encryption-keys/{kid}`, which accepts only the
//! same pair and sealed private half under the root the control plane now
//! holds.
use axum::Json;
use axum::extract::{Json as JsonBody, Path, State};
use axum::http::{HeaderMap, StatusCode};
use base64::Engine as _;
use felix_keys::{HybridPrivateKey, SealedTenantKey};

use crate::api::AppState;
use crate::api::ensure_tenant_exists;
use crate::api::error::api_validation_error;
use crate::api::error::{
    ApiError, api_conflict, api_error, api_internal, api_internal_message, api_not_enabled,
    api_not_found,
};
use crate::auth::bearer::{require_cluster_action, require_tenant_action};
use crate::auth::rbac::authorize::{ACTION_NODE_VIEW, ACTION_TENANT_MANAGE, ParsedObject};
use crate::model::{
    EncryptionKeysSnapshot, KeyRetirement, ResealEncryptionKeyRequest, RetireOutcome,
    TenantEncryptionKey, TenantEncryptionKeys,
};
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

/// Which of `tenants` have an encryption key, sorted: what the stream, cache
/// and assignment feeds tell a broker beside the items it opens shards for.
/// A broker that asked about a tenant before its first key holds a "no key"
/// answer until its next refresh, and must not open by it the shards of what
/// was made after the key.
///
/// Called after the items are read. The key and the items are in one log, so
/// a member that shows an item made after a key also shows the key.
///
/// With them comes the key counter as of that read, so a broker can tell a
/// page from a member that lags from a later answer that lists no key. `None`
/// when no tenant is named, or before the counter starts.
pub(crate) async fn encrypting_tenants(
    state: &AppState,
    tenants: impl Iterator<Item = &str>,
) -> Result<(Vec<String>, Option<u64>), ApiError> {
    let named: std::collections::BTreeSet<&str> = tenants.collect();
    if named.is_empty() {
        return Ok((Vec::new(), None));
    }
    let (tenants, seq) = state
        .store
        .encrypting_tenants(&named)
        .await
        .map_err(|err| api_internal("failed to read encryption keys", &err))?;
    let seq = (seq > 0 && !tenants.is_empty()).then_some(seq);
    Ok((tenants, seq))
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
    // One read: a broker takes the keys to be exactly as fresh as the counter.
    let (tenants, deleted_tenants, seq) = state
        .store
        .all_tenant_encryption_keys()
        .await
        .map_err(|err| api_internal("failed to read encryption keys", &err))?;
    let root = state
        .encryption_root
        .as_ref()
        .map(|root| root.root_id().to_string());
    Ok(Json(EncryptionKeysSnapshot {
        tenants,
        deleted_tenants,
        root,
        seq: (seq > 0).then_some(seq),
    }))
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
        superseded_seq: 0,
    };
    let Json(keys) = answer(state.store.add_tenant_encryption_key(&tenant_id, key).await)?;
    Ok((StatusCode::CREATED, Json(keys)))
}

/// Replace version `kid`'s sealed form with the same key pair rewrapped under
/// the current root key: one step of a root rotation. Needs `tenant.manage`
/// on the cluster, not a tenant's: a form brokers cannot open would stop the
/// tenant's shards opening, and only the operator rotating the root has one
/// to give.
#[utoipa::path(
    put,
    path = "/v1/tenants/{tenant_id}/encryption-keys/{kid}",
    tag = "auth",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("kid" = String, Path, description = "The key version to reseal")
    ),
    request_body = ResealEncryptionKeyRequest,
    responses(
        (status = 200, body = TenantEncryptionKeys),
        (status = 400, description = "Not the version's key pair or sealed private half, or not under the current root key"),
        (status = 403),
        (status = 404, description = "No such tenant or version, or no root key is configured"),
        (status = 409, description = "A member is below the metadata level that reseals")
    )
)]
pub async fn reseal_encryption_key(
    Path((tenant_id, kid)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
    JsonBody(request): JsonBody<ResealEncryptionKeyRequest>,
) -> Result<Json<TenantEncryptionKeys>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    let Some(root) = state.encryption_root.clone() else {
        return Err(api_not_enabled(
            "encryption at rest is not configured: set FELIX_ENCRYPTION_ROOT_PUBLIC_KEY_FILE \
             or FELIX_ENCRYPTION_TRANSIT_ADDR",
        ));
    };
    let keys = answer(state.store.get_tenant_encryption_keys(&tenant_id).await)?.0;
    let stored = keys
        .keys
        .iter()
        .find(|version| version.kid == kid)
        .ok_or_else(|| api_not_found("encryption key not found"))?;
    // Every accepted reseal keeps the sealed private half, so a reseal racing
    // this one cannot change what is compared here.
    check_reseal(&request.sealed, &stored.sealed, &kid, root.root_id())?;
    answer(
        state
            .store
            .reseal_tenant_encryption_key(&tenant_id, &kid, request.sealed)
            .await,
    )
}

/// Whether version `kid` could be retired now, and every node and reason
/// that blocks it: the rules a retire is checked against, read without
/// writing. Needs `node.view` or `tenant.manage` on the cluster: the answer
/// depends on every node, which a tenant's own manager cannot see.
#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant_id}/encryption-keys/{kid}/retirement",
    tag = "auth",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("kid" = String, Path, description = "The key version")
    ),
    responses(
        (status = 200, body = KeyRetirement),
        (status = 403),
        (status = 404, description = "No such tenant or version")
    )
)]
pub async fn key_retirement(
    Path((tenant_id, kid)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<KeyRetirement>, ApiError> {
    if require_cluster_action(&state, &headers, ACTION_NODE_VIEW)
        .await
        .is_err()
    {
        require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    }
    match state.store.tenant_key_retirement(&tenant_id, &kid).await {
        Ok(check) => Ok(Json(check)),
        Err(StoreError::NotFound(what)) => Err(api_not_found(&format!("{what} not found"))),
        Err(err) => Err(api_internal("failed to check a key retirement", &err)),
    }
}

/// Retires, by outcome: `retired`, `already_retired` or `refused`.
const RETIRES_TOTAL: &str = "felix_tenant_key_retires_total";

/// Retire version `kid`: remove its sealed private half from the store and
/// keep only a tombstone, so data wrapped only to it can no longer be opened
/// by anyone who later gets the root key. This cannot be undone. It is
/// refused with 409 and what blocks it unless every rule of the retirement
/// check passes, checked again as the command applies. A version already
/// retired answers 200 again.
///
/// Needs `tenant.manage` on the cluster: the check depends on every node,
/// which a tenant's own manager cannot see.
#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant_id}/encryption-keys/{kid}",
    tag = "auth",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("kid" = String, Path, description = "The key version to retire")
    ),
    responses(
        (status = 200, body = TenantEncryptionKeys),
        (status = 403),
        (status = 404, description = "No such tenant or version"),
        (status = 409, body = KeyRetirement, description = "Something blocks the retire; nothing changed")
    )
)]
pub async fn retire_encryption_key(
    Path((tenant_id, kid)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<axum::response::Response, ApiError> {
    use axum::response::IntoResponse as _;
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    // Checked here first to answer early, and with the group's level, which
    // the apply cannot see; the apply checks the rest again.
    let early = match state.store.tenant_key_retirement(&tenant_id, &kid).await {
        Ok(check) => check,
        Err(StoreError::NotFound(what)) => {
            return Err(api_not_found(&format!("{what} not found")));
        }
        Err(err) => return Err(api_internal("failed to check a key retirement", &err)),
    };
    if early.retired {
        // Nothing to propose: a retire is never undone.
        let keys = answer(state.store.get_tenant_encryption_keys(&tenant_id).await)?;
        metrics::counter!(RETIRES_TOTAL, "outcome" => "already_retired").increment(1);
        return Ok(keys.into_response());
    }
    if !early.retirable {
        return Ok(refused(&tenant_id, early));
    }
    let at_secs = chrono::Utc::now().timestamp();
    let outcome = state
        .store
        .retire_tenant_encryption_key(&tenant_id, &kid, at_secs)
        .await;
    // Labelled from the apply, so a retire that lost a race to another
    // counts as already retired.
    let (keys, outcome) = match outcome {
        Ok(RetireOutcome::Retired { keys }) => (keys, "retired"),
        Ok(RetireOutcome::AlreadyRetired { keys }) => (keys, "already_retired"),
        Ok(RetireOutcome::Refused { check }) => return Ok(refused(&tenant_id, check)),
        Err(StoreError::NotFound(what)) => {
            return Err(api_not_found(&format!("{what} not found")));
        }
        Err(StoreError::Conflict(what)) => return Err(api_conflict("conflict", &what)),
        Err(err) => return Err(api_internal("failed to retire an encryption key", &err)),
    };
    metrics::counter!(RETIRES_TOTAL, "outcome" => outcome).increment(1);
    tracing::warn!(tenant = %tenant_id, %kid, outcome, "tenant key version retired");
    Ok(Json(keys).into_response())
}

/// 409 with what blocks the retire, counted and logged with the blocking
/// list; the audit log has the request and its caller.
fn refused(tenant_id: &str, check: KeyRetirement) -> axum::response::Response {
    use axum::response::IntoResponse as _;
    metrics::counter!(RETIRES_TOTAL, "outcome" => "refused").increment(1);
    let blocking = serde_json::to_string(&check.blocking).unwrap_or_default();
    tracing::info!(tenant = %tenant_id, kid = %check.kid, %blocking, "tenant key retire refused");
    (StatusCode::CONFLICT, Json(check)).into_response()
}

/// `sealed` is version `kid`'s key pair under the root `root`, with the same
/// sealed private half as `stored`: a reseal only rewraps the key that seals
/// it. Checking the sealed private half is byte-identical keeps a PUT from
/// swapping in another ciphertext. The wrapped key-encryption key is not
/// checked: only the new root's holder can, so `rotate --check` with the
/// new key file opens every version before the old root is destroyed.
fn check_reseal(
    sealed: &str,
    stored: &str,
    kid: &str,
    root: felix_keys::KeyId,
) -> Result<(), ApiError> {
    let key = decode_sealed(sealed).map_err(|err| {
        api_validation_error(&format!("sealed is not a sealed tenant key: {err}"))
    })?;
    if key.id().to_string() != kid {
        return Err(api_validation_error(&format!(
            "sealed holds key {}, not {kid}",
            key.id()
        )));
    }
    if key.root() != root {
        return Err(api_validation_error(&format!(
            "sealed is under root key {}, not the current root {root}",
            key.root()
        )));
    }
    let stored = decode_sealed(stored).map_err(|err| {
        tracing::error!(%kid, error = %err, "a stored tenant encryption key does not decode");
        api_internal_message("the stored encryption key does not decode")
    })?;
    if !stored.same_sealed_pair(&key) {
        return Err(api_validation_error(&format!(
            "sealed does not carry version {kid}'s sealed private half: a reseal must rewrap \
             the stored key, not seal it again"
        )));
    }
    Ok(())
}

fn decode_sealed(sealed: &str) -> Result<SealedTenantKey, String> {
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(sealed)
        .map_err(|_| "not base64".to_string())?;
    SealedTenantKey::decode(&bytes).map_err(|err| err.to_string())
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
    fn a_reseal_must_be_the_same_key_under_the_current_root() {
        use felix_keys::{HybridPrivateKey, KeyCustody, LocalCustody};
        let old = LocalCustody::generate().unwrap();
        let new = LocalCustody::generate().unwrap();
        let private = HybridPrivateKey::generate().unwrap();
        let context = SealedTenantKey::context("group-a", "t1");
        let under_old = SealedTenantKey::seal(&private, &old, &context).unwrap();
        let moved = under_old.rewrap(&old, &new, &context).unwrap();
        let encode =
            |key: &SealedTenantKey| base64::engine::general_purpose::STANDARD.encode(key.encode());
        let kid = under_old.id().to_string();
        let stored = encode(&under_old);

        check_reseal(&encode(&moved), &stored, &kid, new.root_id())
            .expect("same key, current root");
        let err = check_reseal(&encode(&under_old), &stored, &kid, new.root_id()).unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(
            err.body.message.contains("not the current root"),
            "{}",
            err.body.message
        );

        let other =
            SealedTenantKey::seal(&HybridPrivateKey::generate().unwrap(), &new, &context).unwrap();
        let err = check_reseal(&encode(&other), &stored, &kid, new.root_id()).unwrap_err();
        assert!(
            err.body.message.contains(&format!("not {kid}")),
            "{}",
            err.body.message
        );

        // The right pair under the right root, but sealed again: the private
        // half is not the stored ciphertext, so nothing proves it opens.
        let resealed = SealedTenantKey::seal(&private, &new, &context).unwrap();
        let err = check_reseal(&encode(&resealed), &stored, &kid, new.root_id()).unwrap_err();
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(
            err.body.message.contains("sealed private half"),
            "{}",
            err.body.message
        );

        for garbage in ["not base64!", "AAAA"] {
            let err = check_reseal(garbage, &stored, &kid, new.root_id()).unwrap_err();
            assert_eq!(err.status, StatusCode::BAD_REQUEST, "{garbage}");
        }
    }

    #[test]
    fn a_group_without_an_identity_yet_is_503_not_ready() {
        let err = cluster_of(GroupIdentity::Pending).expect_err("pending");
        assert_eq!(err.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(err.body.code, "not_ready");
    }
}
