//! A broker's census of its keyrings by tenant key version, which the
//! control plane keeps per node record for tenant key retirement. See
//! `docs/tenant-key-retirement-design.md`, "What a broker reports".
use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};

use super::require_node_manage;
use crate::api::AppState;
use crate::api::error::{
    ApiError, api_conflict, api_internal, api_not_found, api_validation_error,
};
use crate::model::TenantKeyCensus;
use crate::store::StoreError;

#[utoipa::path(
    put,
    path = "/v1/nodes/{node_id}/tenant-key-census",
    tag = "nodes",
    params(("node_id" = String, Path, description = "Broker node identifier")),
    request_body = TenantKeyCensus,
    responses(
        (status = 204, description = "The census is held for the node's registration"),
        (status = 400, description = "Malformed storage_id", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Node is not registered", body = crate::api::types::ErrorResponse),
        (status = 409, description = "The census is from another registration or storage id, names a key seq the store did not answer since the last import, or a control-plane member is below metadata version 67", body = crate::api::types::ErrorResponse)
    )
)]
/// Report the broker's last census of its keyrings.
///
/// Kept until the node registers again, is deleted, or an import clears
/// it. Written to the metadata log only when it differs from the census
/// held. Requires `node.manage` on the node.
///
/// # Errors
/// - 400 when `storage_id` is not 32 lowercase hex digits.
/// - 404 when the node is not registered.
/// - 409 when the census is refused (`census_refused`).
pub(crate) async fn report_tenant_key_census(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(census): Json<TenantKeyCensus>,
) -> Result<StatusCode, ApiError> {
    require_node_manage(&state, &headers, &node_id).await?;
    if let Some(storage_id) = &census.storage_id {
        crate::model::validate_storage_id(storage_id)
            .map_err(|err| api_validation_error(&err.to_string()))?;
    }
    state
        .store
        .record_tenant_key_census(&node_id, census)
        .await
        .map_err(|err| match err {
            StoreError::NotFound(_) => api_not_found("node is not registered"),
            StoreError::Conflict(ref message) => api_conflict("census_refused", message),
            ref other => api_internal("record tenant key census", other),
        })?;
    Ok(StatusCode::NO_CONTENT)
}
