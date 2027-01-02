//! Tenant API handlers.
//!
//! The catalog -- which tenants exist -- is cluster metadata, not something
//! any one tenant owns, so every endpoint here is cluster-scoped: creating,
//! listing and deleting take `tenant.manage:cluster:*`, and the feeds the
//! brokers consume take `node.view:cluster:*` like the rest of the metadata
//! they sync. Day 0, before any operator credential exists, goes through the
//! bootstrap listener instead.
use felix_common::random::HashMap;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;

use crate::api::AppState;
use crate::api::error::{
    ApiError, api_conflict, api_internal, api_internal_message, api_not_found, api_validation_error,
};
use crate::api::pagination::{PageParams, list_visible};
use crate::api::types::{
    TenantChangesResponse, TenantCreateRequest, TenantListResponse, TenantSnapshotResponse,
};
use crate::auth::bearer::require_cluster_action;
use crate::auth::keys::generate_signing_keys;
use crate::auth::rbac::authorize::{ACTION_NODE_VIEW, ACTION_TENANT_MANAGE};
use crate::model::{Tenant, validate_identifier};
use crate::store::StoreError;

#[utoipa::path(
    get,
    path = "/v1/tenants",
    tag = "tenants",
    params(PageParams),
    responses(
        (status = 200, description = "A page of tenants, in id order", body = TenantListResponse),
        (status = 400, description = "Invalid limit or cursor", body = crate::api::types::ErrorResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:*", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn list_tenants(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(page): Query<PageParams>,
) -> Result<Json<TenantListResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    let listed = list_visible(
        page.request()?,
        |page| state.store.list_tenants_page(page),
        |_| true,
        |tenant: &Tenant| tenant.tenant_id.clone(),
    )
    .await
    .map_err(|err| api_internal("failed to list tenants", &err))?;
    Ok(Json(TenantListResponse {
        items: listed.items,
        next_cursor: listed.next_cursor,
    }))
}

#[utoipa::path(
    post,
    path = "/v1/tenants",
    tag = "tenants",
    request_body = TenantCreateRequest,
    responses(
        (status = 201, description = "Tenant created", body = Tenant),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:*", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Tenant already exists", body = crate::api::types::ErrorResponse),
        (status = 503, description = "`unavailable`: no quorum committed the write in time, and it may still land, so do not blindly retry", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn create_tenant(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<TenantCreateRequest>,
) -> Result<impl IntoResponse, ApiError> {
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    validate_identifier("tenant_id", &body.tenant_id).map_err(|err| api_validation_error(&err))?;
    let tenant = Tenant {
        tenant_id: body.tenant_id,
        display_name: body.display_name,
    };
    match state.store.create_tenant(tenant.clone()).await {
        Ok(_) => {
            let keys = generate_signing_keys().map_err(|err| {
                tracing::error!(error = ?err, "failed to generate tenant keys");
                api_internal_message("failed to generate tenant keys")
            })?;
            state
                .store
                .set_tenant_signing_keys(&tenant.tenant_id, keys)
                .await
                .map_err(|err| api_internal("failed to store tenant keys", &err))?;
            Ok((StatusCode::CREATED, Json(tenant)))
        }
        Err(StoreError::Conflict(_)) => {
            Err(api_conflict("already_exists", "tenant already exists"))
        }
        Err(err) => Err(api_internal("failed to create tenant", &err)),
    }
}

#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant_id}",
    tag = "tenants",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier")
    ),
    responses(
        (status = 204, description = "Tenant deleted, and the Raft groups of its durable streams can no longer acknowledge a write (a target replaced before the control plane reached metadata level 57 is not counted)"),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:*", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant not found", body = crate::api::types::ErrorResponse),
        (status = 503, description = "`unavailable`: no quorum committed the write in time, and it may still land, so do not blindly retry; or `deleting`: deleted, but some of its streams' Raft groups have not all stopped yet, so retry the delete", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn delete_tenant(
    Path(tenant_id): Path<String>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    // Operator-only, deliberately. A tenant's own admin holds
    // `tenant.manage:tenant:{id}` and can empty it, but removing the tenant --
    // its keys included -- is a catalog change, and the catalog is the
    // operator's.
    require_cluster_action(&state, &headers, ACTION_TENANT_MANAGE).await?;
    let within = |fence: &crate::model::StreamDeleteFence| fence.tenant_id == tenant_id;
    match state.store.delete_tenant(&tenant_id).await {
        Ok(_) => {}
        // A retry of a delete that answered `deleting` waits on its fences.
        Err(StoreError::NotFound(_))
            if crate::api::delete_fence::pending(&state, within).await? => {}
        Err(StoreError::NotFound(_)) => return Err(api_not_found("tenant not found")),
        Err(err) => return Err(api_internal("failed to delete tenant", &err)),
    }
    crate::api::delete_fence::await_fences(&state, within).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/v1/tenants/snapshot",
    tag = "tenants",
    responses(
        (status = 200, description = "Full tenant snapshot", body = TenantSnapshotResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing node.view:cluster:*", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn tenant_snapshot(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<TenantSnapshotResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_VIEW).await?;
    let snapshot = state
        .store
        .tenant_snapshot()
        .await
        .map_err(|err| api_internal("failed to load tenant snapshot", &err))?;
    Ok(Json(TenantSnapshotResponse {
        items: snapshot.items,
        next_seq: snapshot.next_seq,
        group_id: crate::api::identity::group_id(&state).await?,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/tenants/changes",
    tag = "tenants",
    params(
        ("since" = Option<u64>, Query, description = "Last seen sequence")
    ),
    responses(
        (status = 200, description = "Tenant change list", body = TenantChangesResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing node.view:cluster:*", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn tenant_changes(
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<TenantChangesResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_VIEW).await?;
    let since = params
        .get("since")
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let changes = state
        .store
        .tenant_changes(since)
        .await
        .map_err(|err| api_internal("failed to load tenant changes", &err))?;
    Ok(Json(TenantChangesResponse {
        items: changes.items,
        next_seq: changes.next_seq,
        group_id: crate::api::identity::group_id(&state).await?,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant_id}/storage",
    tag = "tenants",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier")
    ),
    responses(
        (status = 200, description = "Tenant storage usage and limits", body = crate::store::storage_usage::TenantStorageUsageResponse),
        (status = 401, description = "Missing or invalid bearer token", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing tenant.manage:cluster:* or tenant.manage:tenant:{tenant_id}", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant not found", body = crate::api::types::ErrorResponse)
    )
)]
/// Return a tenant's storage usage, settled flag, per-namespace breakdown,
/// kept-copy bytes, and configured limit (if any).
pub(crate) async fn get_tenant_storage(
    Path(tenant_id): Path<String>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<crate::store::storage_usage::TenantStorageUsageResponse>, ApiError> {
    crate::auth::bearer::require_tenant_or_cluster_action(
        &state,
        &tenant_id,
        &headers,
        ACTION_TENANT_MANAGE,
    )
    .await?;
    let usage = state
        .store
        .tenant_storage_usage(&tenant_id)
        .await
        .map_err(|err| match err {
            StoreError::NotFound(_) => api_not_found("tenant not found"),
            ref other => api_internal("failed to read tenant storage usage", other),
        })?;
    Ok(Json(usage))
}
