//! Cluster-default, tenant, and namespace storage quota limit endpoints.
//!
//! - `GET/PUT/DELETE /v1/storage-limit` (`tenant.manage:cluster:*`)
//! - `PUT/DELETE /v1/tenants/{tenant_id}/storage-limit` (`tenant.manage:cluster:*` only;
//!   tenant administrators cannot modify a tenant's limit)
//! - `PUT/DELETE /v1/tenants/{tenant_id}/namespaces/{namespace}/storage-limit`
//!   (`tenant.manage:cluster:*` or `tenant.manage:tenant:{tenant_id}`)
//!
//! See `docs/tenant-storage-quotas-design.md`, "Limits and who sets them".

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use crate::api::AppState;
use crate::api::error::{
    ApiError, api_conflict, api_internal, api_not_found, api_validation_error,
};
use crate::auth::bearer::{require_cluster_action, require_tenant_or_cluster_action};
use crate::auth::rbac::authorize::ACTION_TENANT_MANAGE;
use crate::model::TenantStorageLimit;
use crate::store::StoreError;

/// Body for `PUT /v1/storage-limit` and
/// `PUT /v1/tenants/{tenant_id}/namespaces/{namespace}/storage-limit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct StorageLimitBytesRequest {
    pub bytes: u64,
}

/// Response for `GET /v1/storage-limit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DefaultStorageLimitResponse {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
}

/// Body for `PUT /v1/tenants/{tenant_id}/storage-limit`.
///
/// Provide either `{"bytes": N}` or `{"unlimited": true}`, never both or neither.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantStorageLimitRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    #[serde(default)]
    pub unlimited: bool,
}

/// Response for `PUT /v1/tenants/{tenant_id}/storage-limit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct TenantStorageLimitResponse {
    pub tenant_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    #[serde(default)]
    pub unlimited: bool,
}

/// Response for `PUT /v1/tenants/{tenant_id}/namespaces/{namespace}/storage-limit`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NamespaceStorageLimitResponse {
    pub tenant_id: String,
    pub namespace: String,
    pub bytes: u64,
}

fn map_limit_write_error(action: &str, err: StoreError) -> ApiError {
    match err {
        StoreError::NotFound(ref what) => api_not_found(&format!("{what} not found")),
        StoreError::Conflict(ref message) => api_conflict("storage_limit_refused", message),
        ref other => api_internal(action, other),
    }
}

#[utoipa::path(
    get,
    path = "/v1/storage-limit",
    tag = "tenants",
    responses(
        (status = 200, description = "Cluster-wide default tenant storage limit", body = DefaultStorageLimitResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:*", body = crate::api::types::ErrorResponse)
    )
)]
/// Return the cluster-wide default storage limit applied to tenants without
/// their own override.
pub(crate) async fn get_default_storage_limit(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<DefaultStorageLimitResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    let limits = state
        .store
        .storage_limits()
        .await
        .map_err(|err| api_internal("failed to read default storage limit", &err))?;
    Ok(Json(DefaultStorageLimitResponse {
        bytes: limits.default_bytes,
    }))
}

#[utoipa::path(
    put,
    path = "/v1/storage-limit",
    tag = "tenants",
    request_body = StorageLimitBytesRequest,
    responses(
        (status = 200, description = "Cluster-wide default tenant storage limit updated", body = DefaultStorageLimitResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:*", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Metadata level below 74 or storage_quotas fleet feature not finalized", body = crate::api::types::ErrorResponse)
    )
)]
/// Set the cluster-wide default storage limit for tenants without an override.
pub(crate) async fn set_default_storage_limit(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<StorageLimitBytesRequest>,
) -> Result<Json<DefaultStorageLimitResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    state
        .store
        .set_default_storage_limit(Some(body.bytes))
        .await
        .map_err(|err| map_limit_write_error("failed to set default storage limit", err))?;
    Ok(Json(DefaultStorageLimitResponse {
        bytes: Some(body.bytes),
    }))
}

#[utoipa::path(
    delete,
    path = "/v1/storage-limit",
    tag = "tenants",
    responses(
        (status = 204, description = "Cluster-wide default storage limit cleared"),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:*", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Metadata level below 74", body = crate::api::types::ErrorResponse)
    )
)]
/// Clear the cluster-wide default storage limit.
pub(crate) async fn clear_default_storage_limit(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    state
        .store
        .set_default_storage_limit(None)
        .await
        .map_err(|err| map_limit_write_error("failed to clear default storage limit", err))?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/v1/tenants/{tenant_id}/storage-limit",
    tag = "tenants",
    params(("tenant_id" = String, Path, description = "Tenant identifier")),
    request_body = TenantStorageLimitRequest,
    responses(
        (status = 200, description = "Tenant storage limit updated", body = TenantStorageLimitResponse),
        (status = 400, description = "Must provide either bytes or unlimited: true", body = crate::api::types::ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:* (tenant admins cannot change tenant limits)", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant not found", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Metadata level below 74 or storage_quotas fleet feature not finalized", body = crate::api::types::ErrorResponse)
    )
)]
/// Set a tenant's storage limit or explicitly mark the tenant unlimited.
///
/// Requires `tenant.manage:cluster:*`: a tenant administrator cannot raise or
/// clear their own tenant limit.
pub(crate) async fn set_tenant_storage_limit(
    Path(tenant_id): Path<String>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TenantStorageLimitRequest>,
) -> Result<Json<TenantStorageLimitResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    let limit = match (body.bytes, body.unlimited) {
        (Some(bytes), false) => TenantStorageLimit::Bytes { bytes },
        (None, true) => TenantStorageLimit::Unlimited,
        (Some(_), true) => {
            return Err(api_validation_error(
                "specify either `bytes` or `unlimited: true`, not both",
            ));
        }
        (None, false) => {
            return Err(api_validation_error(
                "specify either `bytes` or `unlimited: true`",
            ));
        }
    };
    state
        .store
        .set_tenant_storage_limit(&tenant_id, Some(limit))
        .await
        .map_err(|err| map_limit_write_error("failed to set tenant storage limit", err))?;
    Ok(Json(TenantStorageLimitResponse {
        tenant_id,
        bytes: match limit {
            TenantStorageLimit::Bytes { bytes } => Some(bytes),
            TenantStorageLimit::Unlimited => None,
        },
        unlimited: matches!(limit, TenantStorageLimit::Unlimited),
    }))
}

#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant_id}/storage-limit",
    tag = "tenants",
    params(("tenant_id" = String, Path, description = "Tenant identifier")),
    responses(
        (status = 204, description = "Tenant storage limit override cleared (falls back to cluster default)"),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:*", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant not found", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Metadata level below 74", body = crate::api::types::ErrorResponse)
    )
)]
/// Clear a tenant's storage limit override so it falls back to the cluster default.
pub(crate) async fn clear_tenant_storage_limit(
    Path(tenant_id): Path<String>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    state
        .store
        .set_tenant_storage_limit(&tenant_id, None)
        .await
        .map_err(|err| map_limit_write_error("failed to clear tenant storage limit", err))?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/storage-limit",
    tag = "namespaces",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier")
    ),
    request_body = StorageLimitBytesRequest,
    responses(
        (status = 200, description = "Namespace storage limit updated", body = NamespaceStorageLimitResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:* or tenant.manage:tenant:{tenant_id}", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant or namespace not found", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Metadata level below 74 or storage_quotas fleet feature not finalized", body = crate::api::types::ErrorResponse)
    )
)]
/// Set a namespace's storage limit. Callable by cluster operators or the
/// tenant's own administrator.
pub(crate) async fn set_namespace_storage_limit(
    Path((tenant_id, namespace)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<StorageLimitBytesRequest>,
) -> Result<Json<NamespaceStorageLimitResponse>, ApiError> {
    require_tenant_or_cluster_action(&state, &tenant_id, &headers, ACTION_TENANT_MANAGE).await?;
    state
        .store
        .set_namespace_storage_limit(&tenant_id, &namespace, Some(body.bytes))
        .await
        .map_err(|err| map_limit_write_error("failed to set namespace storage limit", err))?;
    Ok(Json(NamespaceStorageLimitResponse {
        tenant_id,
        namespace,
        bytes: body.bytes,
    }))
}

#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/storage-limit",
    tag = "namespaces",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier")
    ),
    responses(
        (status = 204, description = "Namespace storage limit cleared"),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:* or tenant.manage:tenant:{tenant_id}", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant or namespace not found", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Metadata level below 74", body = crate::api::types::ErrorResponse)
    )
)]
/// Clear a namespace's storage limit.
pub(crate) async fn clear_namespace_storage_limit(
    Path((tenant_id, namespace)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_tenant_or_cluster_action(&state, &tenant_id, &headers, ACTION_TENANT_MANAGE).await?;
    state
        .store
        .set_namespace_storage_limit(&tenant_id, &namespace, None)
        .await
        .map_err(|err| map_limit_write_error("failed to clear namespace storage limit", err))?;
    Ok(StatusCode::NO_CONTENT)
}
