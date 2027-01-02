//! Creating a namespace's streams and caches in one request.
//!
//! The batch is all or nothing: every item is authorized and validated before
//! anything is read, and the new ones are written by one store call, which is
//! one log entry under Raft. An item that
//! already exists with the same configuration is reported `unchanged`, so a
//! caller that died part-way can send the same batch again.
use felix_common::random::HashSet;

use axum::Json;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode};

use crate::api::AppState;
use crate::api::caches::{
    cache_key, cache_object, new_cache, proposes_cache_incarnation, same_cache,
};
use crate::api::ensure_tenant_namespace;
use crate::api::error::{
    ApiError, api_conflict, api_error, api_internal, api_not_found, api_validation_error,
};
use crate::api::streams::{
    Asked, StreamCreators, check_tenant_stream_limit, jump_hash_finalized, new_stream,
    proposes_incarnation, same_stream, stream_key, validate_stream_request,
};
use crate::api::types::{
    BatchCache, BatchItemStatus, BatchStream, ResourceBatchRequest, ResourceBatchResponse,
};
use crate::auth::bearer::{Refusal, refused, tenant_scopes_for};
use crate::auth::rbac::authorize::{ACTION_CACHE_MANAGE, ParsedObject, object_within_scope};
use crate::model::{Cache, ConsistencyLevel, Stream, validate_identifier};
use crate::store::StoreError;

/// Keeps one request from holding a long transaction or a huge log entry.
pub(crate) const MAX_BATCH_ITEMS: usize = 256;

/// A create can lose a race to a concurrent one for the same name, in which
/// case nothing was written and the batch is looked at again.
const ATTEMPTS: usize = 3;

#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/resources",
    tag = "resources",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier")
    ),
    request_body = ResourceBatchRequest,
    responses(
        (status = 201, description = "At least one item was created; the rest already existed as asked", body = ResourceBatchResponse),
        (status = 200, description = "Every item already existed as asked; nothing changed", body = ResourceBatchResponse),
        (status = 400, description = "Empty, too large, an invalid item (including `shards` or `replication_factor` outside configured bounds), or a name given twice; nothing created", body = crate::api::types::ErrorResponse),
        (status = 403, description = "Missing `stream.manage` or `cache.manage` over an item; nothing created", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant or namespace not found", body = crate::api::types::ErrorResponse),
        (status = 409, description = "An item exists with a different configuration, the batch would push the tenant past the configured stream count limit (`limit_exceeded`), `jump_hash` routing was asked for before the fleet finalized it, or a `mount` overlaps another stream's; nothing created", body = crate::api::types::ErrorResponse),
        (status = 503, description = "`upgrade_in_progress`: a control-plane member has not been upgraded to a release with batch creates. `unavailable`: no quorum committed the write in time, and it may still land. `not_ready`: the Raft group has not recorded its identity yet", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn create_resources(
    Path((tenant_id, namespace)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<ResourceBatchRequest>,
) -> Result<(StatusCode, Json<ResourceBatchResponse>), ApiError> {
    let total = body.streams.len() + body.caches.len();
    if total == 0 {
        return Err(api_validation_error(
            "a batch needs at least one stream or cache",
        ));
    }
    if total > MAX_BATCH_ITEMS {
        return Err(api_validation_error(&format!(
            "a batch holds at most {MAX_BATCH_ITEMS} items, got {total}"
        )));
    }
    authorize(&state, &tenant_id, &namespace, &headers, &body).await?;

    let mut names = HashSet::default();
    for item in &body.streams {
        validate_stream_request(item, &state.stream_limits)?;
        if !names.insert(item.stream.as_str()) {
            return Err(api_validation_error(&format!(
                "stream {} is in the batch twice",
                item.stream
            )));
        }
    }
    let mut names = HashSet::default();
    for item in &body.caches {
        validate_identifier("cache", &item.cache).map_err(|err| api_validation_error(&err))?;
        if !names.insert(item.cache.as_str()) {
            return Err(api_validation_error(&format!(
                "cache {} is in the batch twice",
                item.cache
            )));
        }
    }
    ensure_tenant_namespace(&state, &tenant_id, &namespace).await?;

    let (finalized, incarnations) = if body.streams.is_empty() {
        (false, false)
    } else {
        (
            jump_hash_finalized(&state).await?,
            proposes_incarnation(&state).await?,
        )
    };
    let streams = body
        .streams
        .into_iter()
        .map(|item| {
            let asked = Asked::of(&item);
            new_stream(
                tenant_id.clone(),
                namespace.clone(),
                item,
                finalized,
                incarnations,
            )
            .map(|stream| (stream, asked))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let cache_incarnations = !body.caches.is_empty() && proposes_cache_incarnation(&state).await?;
    let caches: Vec<(Cache, Option<ConsistencyLevel>)> = body
        .caches
        .into_iter()
        .map(|item| {
            let asked = item.consistency;
            let cache = new_cache(
                tenant_id.clone(),
                namespace.clone(),
                item,
                cache_incarnations,
            );
            (cache, asked)
        })
        .collect();

    for _ in 0..ATTEMPTS {
        let plan = plan(&state, &streams, &caches).await?;
        if plan.new_streams.is_empty() && plan.new_caches.is_empty() {
            return Ok((StatusCode::OK, Json(plan.response)));
        }
        if !plan.new_streams.is_empty() {
            check_tenant_stream_limit(&state, &tenant_id, plan.new_streams.len()).await?;
        }
        // A level that cannot be read is the store's retryable 503
        // `unavailable`, not an upgrade.
        let ready = state
            .store
            .create_resources_ready()
            .await
            .map_err(|err| api_internal("create resources", &err))?;
        if !ready {
            return Err(api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "upgrade_in_progress",
                "batch creates need every control-plane member on a release that has them",
            ));
        }
        let min_bytes: u64 = plan
            .new_streams
            .iter()
            .filter(|s| s.durable)
            .map(|s| {
                crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES
                    .saturating_mul(u64::from(s.shards.max(1)))
                    .saturating_mul(u64::from(s.replication_factor.max(1)))
            })
            .chain(plan.new_caches.iter().map(|c| {
                crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES
                    .saturating_mul(u64::from(c.shards.max(1)))
                    .saturating_mul(u64::from(c.replication_factor.max(1)))
            }))
            .fold(0u64, u64::saturating_add);
        if min_bytes > 0
            && let Err(err) = state
                .store
                .check_storage_quota_for_create(&tenant_id, &namespace, min_bytes)
                .await
        {
            if let Some(refusal) = crate::store::storage_quota_refusal(&err) {
                return Err(api_conflict("storage_quota_exceeded", refusal));
            }
            return Err(api_internal("failed to check storage quota", &err));
        }
        match state
            .store
            .create_resources(plan.new_streams, plan.new_caches)
            .await
        {
            Ok((stored, stored_caches)) => {
                // The store decides the incarnation, so answer with its copy.
                let mut response = plan.response;
                for item in &mut response.streams {
                    if let Some(stored) = stored.iter().find(|stored| {
                        stored.tenant_id == item.stream.tenant_id
                            && stored.namespace == item.stream.namespace
                            && stored.stream == item.stream.stream
                    }) && matches!(item.status, BatchItemStatus::Created)
                    {
                        item.stream = stored.clone();
                    }
                }
                for item in &mut response.caches {
                    if let Some(stored) = stored_caches.iter().find(|stored| {
                        stored.tenant_id == item.cache.tenant_id
                            && stored.namespace == item.cache.namespace
                            && stored.cache == item.cache.cache
                    }) && matches!(item.status, BatchItemStatus::Created)
                    {
                        item.cache = stored.clone();
                    }
                }
                return Ok((StatusCode::CREATED, Json(response)));
            }
            Err(ref err) if let Some(refusal) = crate::store::reused_name_refusal(err) => {
                return Err(api_conflict("conflict", refusal));
            }
            Err(ref err) if let Some(refusal) = crate::store::still_deleting_refusal(err) => {
                return Err(crate::api::delete_fence::deleting(refusal));
            }
            // Something in the batch was created after it was looked at.
            // Nothing was written; look again.
            Err(ref err)
                if let Some(refusal) = crate::model::mount::refusal(err)
                    .or_else(|| crate::store::upgrade_refusal(err)) =>
            {
                return Err(api_conflict("conflict", refusal));
            }
            Err(StoreError::Conflict(_)) => continue,
            Err(StoreError::NotFound(_)) => return Err(api_not_found("namespace not found")),
            Err(err) => return Err(api_internal("failed to create resources", &err)),
        }
    }
    Err(api_conflict(
        "conflict",
        "items in the batch kept being created concurrently; nothing was created",
    ))
}

/// `stream.manage` or `stream.create` over every stream (a mount needs
/// `stream.manage`) and `cache.manage` over every cache, checked before
/// anything is read so a refusal says nothing about what exists.
async fn authorize(
    state: &AppState,
    tenant_id: &str,
    namespace: &str,
    headers: &HeaderMap,
    body: &ResourceBatchRequest,
) -> Result<(), ApiError> {
    if !body.streams.is_empty() {
        let creators = StreamCreators::of(state, tenant_id, headers).await?;
        for item in &body.streams {
            creators.check(tenant_id, namespace, item)?;
        }
    }
    let caches: Vec<(&str, ParsedObject)> = body
        .caches
        .iter()
        .map(|item| {
            let name = item.cache.as_str();
            (name, cache_object(tenant_id, namespace, name))
        })
        .collect();
    if caches.is_empty() {
        return Ok(());
    }
    let scopes = tenant_scopes_for(state, tenant_id, headers, ACTION_CACHE_MANAGE).await?;
    for (name, target) in &caches {
        if !scopes
            .iter()
            .any(|scope| object_within_scope(scope, target))
        {
            return Err(refused(
                Refusal::Forbidden,
                &format!("insufficient scope for cache {name}"),
            ));
        }
    }
    Ok(())
}

/// What the batch would do given what exists now.
struct Plan {
    response: ResourceBatchResponse,
    new_streams: Vec<Stream>,
    new_caches: Vec<Cache>,
}

async fn plan(
    state: &AppState,
    streams: &[(Stream, Asked)],
    caches: &[(Cache, Option<ConsistencyLevel>)],
) -> Result<Plan, ApiError> {
    let mut plan = Plan {
        response: ResourceBatchResponse {
            streams: Vec::with_capacity(streams.len()),
            caches: Vec::with_capacity(caches.len()),
        },
        new_streams: Vec::new(),
        new_caches: Vec::new(),
    };
    let mut different = Vec::new();
    for (stream, asked) in streams {
        match state.store.get_stream(&stream_key(stream)).await {
            Ok(existing) if same_stream(&existing, stream, *asked) => {
                plan.response.streams.push(BatchStream {
                    status: BatchItemStatus::Unchanged,
                    stream: existing,
                });
            }
            Ok(_) => different.push(format!("stream {}", stream.stream)),
            Err(StoreError::NotFound(_)) => {
                plan.new_streams.push(stream.clone());
                plan.response.streams.push(BatchStream {
                    status: BatchItemStatus::Created,
                    stream: stream.clone(),
                });
            }
            Err(err) => return Err(api_internal("failed to fetch stream", &err)),
        }
    }
    for (cache, asked) in caches {
        match state.store.get_cache(&cache_key(cache)).await {
            Ok(existing) if same_cache(&existing, cache, *asked) => {
                plan.response.caches.push(BatchCache {
                    status: BatchItemStatus::Unchanged,
                    cache: existing,
                });
            }
            Ok(_) => different.push(format!("cache {}", cache.cache)),
            Err(StoreError::NotFound(_)) => {
                plan.new_caches.push(cache.clone());
                plan.response.caches.push(BatchCache {
                    status: BatchItemStatus::Created,
                    cache: cache.clone(),
                });
            }
            Err(err) => return Err(api_internal("failed to fetch cache", &err)),
        }
    }
    if !different.is_empty() {
        return Err(api_conflict(
            "conflict",
            &format!(
                "already exist with a different configuration: {}; nothing was created",
                different.join(", ")
            ),
        ));
    }
    Ok(plan)
}

#[cfg(test)]
mod tests;
