//! Broker storage-usage reports (`POST /v1/nodes/{node_id}/storage-usage`).
//!
//! Each broker reports the sizes of durable stream and cache shards it leads,
//! its kept-copy bytes per tenant, and whether its disk is low. The
//! control-plane leader updates its in-memory usage table and answers with
//! tenant/namespace totals, shard figures, and low-disk peer node ids.
//! See `docs/tenant-storage-quotas-design.md`, "The report".

use axum::Json;
use axum::extract::{Path, State};
use axum::http::HeaderMap;

use super::require_node_manage;
use crate::api::AppState;
use crate::api::error::{
    ApiError, api_conflict, api_internal, api_not_found, api_validation_error,
};
use crate::store::StoreError;
use crate::store::storage_usage::{
    MAX_STORAGE_USAGE_ROWS, StorageUsageReportRequest, StorageUsageReportResponse,
};

#[utoipa::path(
    post,
    path = "/v1/nodes/{node_id}/storage-usage",
    tag = "nodes",
    params(("node_id" = String, Path, description = "Broker node identifier")),
    request_body = StorageUsageReportRequest,
    responses(
        (status = 200, description = "Storage usage report accepted and answer returned", body = StorageUsageReportResponse),
        (status = 400, description = "Malformed storage_id or more than 1024 shards in one request", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Node is not registered", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Report is from another incarnation or storage id", body = crate::api::types::ErrorResponse)
    )
)]
/// Record a broker's storage-usage report and return its usage answer.
///
/// Requires `node.manage` on the node and is fenced by incarnation and storage
/// id. A single request carries at most 1024 shards.
pub(crate) async fn report_storage_usage(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(request): Json<StorageUsageReportRequest>,
) -> Result<Json<StorageUsageReportResponse>, ApiError> {
    require_node_manage(&state, &headers, &node_id).await?;
    crate::model::validate_storage_id(&request.storage_id)
        .map_err(|err| api_validation_error(&err.to_string()))?;
    if request.shards.len() > MAX_STORAGE_USAGE_ROWS {
        return Err(api_validation_error(&format!(
            "storage usage report carries {} shards, max is {MAX_STORAGE_USAGE_ROWS}",
            request.shards.len()
        )));
    }
    let response = state
        .store
        .report_storage_usage(&node_id, request)
        .await
        .map_err(|err| match err {
            StoreError::NotFound(_) => api_not_found("node is not registered"),
            StoreError::Conflict(ref message) => api_conflict("storage_usage_refused", message),
            ref other => api_internal("record storage usage", other),
        })?;
    Ok(Json(response))
}
