//! Stream API handlers.
//!
//! Implements stream CRUD, patching, snapshot, and changefeed endpoints with
//! tenant/namespace validation.
//!
//! Every tenant-scoped endpoint requires `stream.manage` over the stream, from
//! a token minted for the tenant in the path; the feeds require
//! `node.view:cluster:*`. The credential is checked before existence, so an
//! unauthenticated caller cannot learn what exists by asking.
use felix_common::random::HashMap;

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::IntoResponse;

use crate::api::AppState;
use crate::api::ensure_tenant_namespace;
use crate::api::error::{
    ApiError, api_conflict, api_internal, api_not_found, api_validation_error,
};
use crate::api::pagination::{PageParams, list_visible};
use crate::api::types::{
    StreamChangesResponse, StreamCreateRequest, StreamCreateResponse, StreamListResponse,
    StreamSnapshotResponse,
};
use crate::auth::bearer::{
    Refusal, refused, require_cluster_action, require_tenant_action, tenant_permissions,
    tenant_scopes_for,
};
use crate::auth::encryption_keys::encrypting_tenants;
use crate::auth::rbac::authorize::{
    ACTION_NODE_VIEW, ACTION_STREAM_CREATE, ACTION_STREAM_MANAGE, ParsedObject, Segment,
    object_within_scope,
};
use crate::model::{
    ConsistencyLevel, NodeLifecycle, Stream, StreamKey, StreamPatchRequest, StreamRouting,
    validate_identifier,
};
use crate::store::StoreError;

#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/streams",
    tag = "streams",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier"),
        PageParams
    ),
    responses(
        (status = 200, description = "A page of the streams the caller may manage, in name order", body = StreamListResponse),
        (status = 400, description = "Invalid limit or cursor", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Tenant or namespace not found", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn list_streams(
    Path((tenant_id, namespace)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(page): Query<PageParams>,
) -> Result<Json<StreamListResponse>, ApiError> {
    let scopes = tenant_scopes_for(&state, &tenant_id, &headers, ACTION_STREAM_MANAGE).await?;
    let request = page.request()?;
    ensure_tenant_namespace(&state, &tenant_id, &namespace).await?;
    let listed = list_visible(
        request,
        |page| state.store.list_streams_page(&tenant_id, &namespace, page),
        // Only what the caller could manage.
        |stream: &Stream| {
            let target = stream_object(&tenant_id, &namespace, &stream.stream);
            scopes
                .iter()
                .any(|scope| object_within_scope(scope, &target))
        },
        |stream: &Stream| stream.stream.clone(),
    )
    .await
    .map_err(|err| api_internal("failed to list streams", &err))?;
    Ok(Json(StreamListResponse {
        items: listed.items,
        next_cursor: listed.next_cursor,
    }))
}

#[utoipa::path(
    post,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/streams",
    tag = "streams",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier")
    ),
    request_body = StreamCreateRequest,
    responses(
        (status = 201, description = "Stream created. `warnings` is present when `replication_factor` exceeds the live brokers: the stream exists, but no Raft group forms until that many brokers are placed", body = StreamCreateResponse),
        (status = 200, description = "Stream already exists with this configuration; nothing changed", body = StreamCreateResponse),
        (status = 404, description = "Tenant or namespace not found", body = crate::api::types::ErrorResponse),
        (status = 400, description = "Invalid request, such as `shards` or `replication_factor` outside the configured bounds, or a `mount` that is not a valid topic prefix or is set on a stream that is not durable", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Stream already exists with a different configuration, the tenant has reached the configured stream count limit (`limit_exceeded`), `jump_hash` routing was asked for before the fleet finalized it, a stream of this name was deleted before the fleet finalized `stream_incarnations`, `mount` overlaps the mount of another stream of the tenant, or a mount needs a newer metadata level than the group has reached", body = crate::api::types::ErrorResponse),
        (status = 503, description = "`unavailable`: no quorum committed the write in time, and it may still land, so do not blindly retry; `not_ready`: the Raft group has not recorded its identity yet, retry; or `deleting`: a stream of this name is deleted but its Raft groups have not all stopped, so retry its delete, then the create", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn create_stream(
    Path((tenant_id, namespace)): Path<(String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<StreamCreateRequest>,
) -> Result<impl IntoResponse, ApiError> {
    StreamCreators::of(&state, &tenant_id, &headers)
        .await?
        .check(&tenant_id, &namespace, &body)?;
    validate_stream_request(&body, &state.stream_limits)?;
    ensure_tenant_namespace(&state, &tenant_id, &namespace).await?;
    let asked = Asked::of(&body);
    let stream = prepare_stream_create(&state, tenant_id, namespace, body).await?;
    // Allow idempotent repeats of an existing stream even when the tenant is at
    // its stream count ceiling; enforce the ceiling only for a new stream.
    match state.store.get_stream(&stream_key(&stream)).await {
        Ok(existing) if same_stream(&existing, &stream, asked) => {
            let warnings = short_of_brokers(&state, &existing).await;
            return Ok((StatusCode::OK, Json(response(existing, warnings))));
        }
        Ok(_) => {
            return Err(api_conflict(
                "conflict",
                "stream already exists with a different configuration",
            ));
        }
        Err(StoreError::NotFound(_)) => {
            check_tenant_stream_limit(&state, &stream.tenant_id, 1).await?;
        }
        Err(err) => return Err(api_internal("failed to fetch stream", &err)),
    }
    match state.store.create_stream(stream.clone()).await {
        Ok(created) => {
            let warnings = short_of_brokers(&state, &created).await;
            log_short(&created, &warnings);
            Ok((StatusCode::CREATED, Json(response(created, warnings))))
        }
        Err(ref err) if let Some(refusal) = crate::store::reused_name_refusal(err) => {
            Err(api_conflict("conflict", refusal))
        }
        Err(ref err) if let Some(refusal) = crate::store::still_deleting_refusal(err) => {
            Err(crate::api::delete_fence::deleting(refusal))
        }
        Err(ref err)
            if let Some(refusal) = crate::model::mount::refusal(err)
                .or_else(|| crate::store::upgrade_refusal(err)) =>
        {
            Err(api_conflict("conflict", refusal))
        }
        Err(StoreError::Conflict(_)) => match state.store.get_stream(&stream_key(&stream)).await {
            Ok(existing) if same_stream(&existing, &stream, asked) => {
                let warnings = short_of_brokers(&state, &existing).await;
                Ok((StatusCode::OK, Json(response(existing, warnings))))
            }
            Ok(_) | Err(StoreError::NotFound(_)) => Err(api_conflict(
                "conflict",
                "stream already exists with a different configuration",
            )),
            Err(err) => Err(api_internal("failed to fetch stream", &err)),
        },
        Err(StoreError::NotFound(_)) => Err(api_not_found("namespace not found")),
        Err(err) => Err(api_internal("failed to create stream", &err)),
    }
}

fn response(stream: Stream, warnings: Vec<String>) -> StreamCreateResponse {
    StreamCreateResponse { stream, warnings }
}

/// Warns when `stream` asks for more brokers a shard than are live (registered and not draining or down).
/// Never a refusal: brokers register after streams are created when a
/// cluster bootstraps. A node list that cannot be read warns of nothing.
pub(crate) async fn short_of_brokers(state: &AppState, stream: &Stream) -> Vec<String> {
    let Ok(nodes) = state.store.list_nodes().await else {
        return Vec::new();
    };
    let tenant = std::collections::BTreeSet::from([stream.tenant_id.as_str()]);
    let Ok((encrypting, _)) = state.store.encrypting_tenants(&tenant).await else {
        return Vec::new();
    };
    short_warning(stream, durable_hosts(&nodes, !encrypting.is_empty()))
        .into_iter()
        .collect()
}

/// The brokers placement may give a durable shard's copy: live, not
/// internal, with durable storage and, if the tenant is `encrypting`, with an
/// encryption root key. Draining, down and departed nodes are not placed on.
pub(crate) fn durable_hosts(nodes: &[crate::model::Node], encrypting: bool) -> usize {
    nodes
        .iter()
        .filter(|node| {
            node.status.lifecycle == NodeLifecycle::Live
                && !node.spec.is_internal()
                && node.spec.has_durable_storage()
                && (!encrypting || node.has_encryption_root_key())
        })
        .count()
}

/// Logs a warning an actual create produced. A repeated create answers the
/// same warning without logging it again.
fn log_short(stream: &Stream, warnings: &[String]) {
    for warning in warnings {
        tracing::warn!(
            tenant = %stream.tenant_id,
            namespace = %stream.namespace,
            stream = %stream.stream,
            replication_factor = stream.replication_factor,
            "{warning}"
        );
    }
}

pub(crate) fn short_warning(stream: &Stream, live: usize) -> Option<String> {
    if stream.replication_factor as usize <= live || !stream.durable {
        return None;
    }
    let warning = format!(
        "replication_factor is {} but {} {} live: no Raft group forms for a shard until placement names {} brokers",
        stream.replication_factor,
        live,
        if live == 1 {
            "broker is"
        } else {
            "brokers are"
        },
        stream.replication_factor,
    );
    Some(warning)
}

/// The checks a create request must pass before anything is read.
pub(crate) fn validate_stream_request(
    body: &StreamCreateRequest,
    limits: &crate::config::StreamLimitsConfig,
) -> Result<(), ApiError> {
    validate_identifier("stream", &body.stream).map_err(|err| api_validation_error(&err))?;
    if body.shards == 0 {
        return Err(api_validation_error("shards must be at least 1"));
    }
    if body.shards > limits.max_shards_per_stream {
        return Err(api_validation_error(&format!(
            "shards ({}) exceeds configured maximum ({})",
            body.shards, limits.max_shards_per_stream
        )));
    }
    if body.replication_factor == 0 {
        return Err(api_validation_error(
            "replication_factor must be at least 1",
        ));
    }
    if body.replication_factor > limits.max_replication_factor {
        return Err(api_validation_error(&format!(
            "replication_factor ({}) exceeds configured maximum ({})",
            body.replication_factor, limits.max_replication_factor
        )));
    }
    body.retention
        .validate()
        .map_err(|err| api_validation_error(&err))?;
    if body
        .region
        .as_ref()
        .is_some_and(|region| region.trim().is_empty())
    {
        return Err(api_validation_error("region must not be empty when set"));
    }
    if let Some(mount) = &body.mount {
        crate::model::mount::validate(mount).map_err(|err| api_validation_error(&err))?;
        if !body.durable {
            return Err(api_validation_error(
                "only a durable stream can be mounted; set durable to true",
            ));
        }
    }
    Ok(())
}

/// Refuse adding `adding` new streams when doing so would push `tenant_id`
/// above `state.stream_limits.max_streams_per_tenant` (#2948).
pub(crate) async fn check_tenant_stream_limit(
    state: &AppState,
    tenant_id: &str,
    adding: usize,
) -> Result<(), ApiError> {
    let existing = state
        .store
        .count_tenant_streams(tenant_id)
        .await
        .map_err(|err| api_internal("failed to count tenant streams", &err))?;
    let total = (existing as u64).saturating_add(adding as u64);
    let max = state.stream_limits.max_streams_per_tenant;
    if total > max {
        return Err(api_conflict(
            "limit_exceeded",
            &format!(
                "tenant {tenant_id} has {existing} streams; adding {adding} exceeds limit ({max})"
            ),
        ));
    }
    Ok(())
}

/// The stream a validated request creates, with its routing resolved.
pub(crate) fn new_stream(
    tenant_id: String,
    namespace: String,
    body: StreamCreateRequest,
    jump_hash_finalized: bool,
    propose_incarnation: bool,
) -> Result<Stream, ApiError> {
    Ok(Stream {
        tenant_id,
        namespace,
        stream: body.stream,
        kind: body.kind,
        shards: body.shards,
        replication_factor: body.replication_factor,
        retention: body.retention,
        consistency: crate::model::new_consistency(body.consistency, body.durable),
        delivery: body.delivery,
        durable: body.durable,
        region: body.region,
        mount: body.mount,
        routing: creation_routing(body.routing, jump_hash_finalized)?,
        // A proposal: the store gives the incarnation, from its own view of
        // the finalize and the name's tombstone, in the same write. Proposed
        // whether or not this member has seen the finalize, so one that has
        // not still sends the clock rather than 0.
        incarnation: if propose_incarnation {
            crate::model::proposed_incarnation()
        } else {
            0
        },
    })
}

/// The settings a create request may leave to the server, as it gave them.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Asked {
    pub(crate) routing: Option<StreamRouting>,
    pub(crate) consistency: Option<ConsistencyLevel>,
}

impl Asked {
    pub(crate) fn of(body: &StreamCreateRequest) -> Self {
        Self {
            routing: body.routing,
            consistency: body.consistency,
        }
    }
}

/// Whether creating `wanted` again would leave `existing` as it is, which
/// makes the create a no-op rather than a conflict.
///
/// Routing and consistency count only when the caller asked for them. Left to
/// the server, routing depends on fleet state, so a retry after a finalize
/// would conflict with the stream the first attempt made, and a stream made
/// when the default consistency was another would conflict with itself.
pub(crate) fn same_stream(existing: &Stream, wanted: &Stream, asked: Asked) -> bool {
    let routing = match asked.routing {
        Some(_) => wanted.routing,
        None => existing.routing,
    };
    let consistency = match asked.consistency {
        Some(_) => wanted.consistency,
        None => existing.consistency,
    };
    // A retry proposes another incarnation; the stream it would create is
    // the existing one all the same.
    *existing
        == Stream {
            routing,
            consistency,
            incarnation: existing.incarnation,
            ..wanted.clone()
        }
}

pub(crate) fn stream_key(stream: &Stream) -> StreamKey {
    StreamKey {
        tenant_id: stream.tenant_id.clone(),
        namespace: stream.namespace.clone(),
        stream: stream.stream.clone(),
    }
}

/// The stream a create request asks for, routed and with the incarnation it
/// proposes as of now.
pub(crate) async fn stream_to_create(
    state: &AppState,
    tenant_id: String,
    namespace: String,
    body: StreamCreateRequest,
) -> Result<Stream, ApiError> {
    let finalized = jump_hash_finalized(state).await?;
    let incarnations = proposes_incarnation(state).await?;
    new_stream(tenant_id, namespace, body, finalized, incarnations)
}

/// Whether a create proposes the clock as the stream's incarnation: when the
/// store can carry it, or once incarnations are finalized. The second is not
/// implied by the first: a restarted Raft member counts a peer that has not
/// answered yet as level 0, and proposing 0 after the finalize gives the
/// name tombstone + 1, which a restore can repeat.
pub(crate) async fn proposes_incarnation(state: &AppState) -> Result<bool, ApiError> {
    Ok(state.store.takes_incarnation_proposals().await
        || fleet_finalized(state, felix_common::fleet::STREAM_INCARNATIONS).await?)
}

/// Whether the fleet has finalized `jump_hash_routing`.
///
/// Read before the create rather than in the same transaction. A finalize that
/// lands in between only means this stream gets modulo, which every broker
/// serves; the reverse cannot happen because finalizing is one-way and, once
/// done, refuses any broker that could not serve jump hash.
pub(crate) async fn jump_hash_finalized(state: &AppState) -> Result<bool, ApiError> {
    fleet_finalized(state, felix_common::fleet::JUMP_HASH_ROUTING).await
}

pub(crate) async fn fleet_finalized(
    state: &AppState,
    feature: felix_common::fleet::FleetFeature,
) -> Result<bool, ApiError> {
    let feature = feature.name();
    Ok(state
        .store
        .enabled_fleet_features()
        .await
        .map_err(|ref err| api_internal("read the enabled fleet features", err))?
        .contains(feature))
}

/// The mapping a new stream gets: jump hash once the fleet has finalized
/// `jump_hash_routing`, modulo before.
fn creation_routing(
    asked: Option<StreamRouting>,
    finalized: bool,
) -> Result<StreamRouting, ApiError> {
    match (asked, finalized) {
        (Some(StreamRouting::Modulo), _) => Ok(StreamRouting::Modulo),
        (_, true) => Ok(StreamRouting::JumpHash),
        (None, false) => Ok(StreamRouting::Modulo),
        (Some(_), false) => Err(api_conflict(
            "not_finalized",
            &format!(
                "routing jump_hash needs the {} fleet feature to be finalized",
                felix_common::fleet::JUMP_HASH_ROUTING.name()
            ),
        )),
    }
}

#[utoipa::path(
    get,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/streams/{stream}",
    tag = "streams",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier"),
        ("stream" = String, Path, description = "Stream identifier")
    ),
    responses(
        (status = 200, description = "Fetch stream", body = Stream),
        (status = 404, description = "Stream or namespace not found", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn get_stream(
    Path((tenant_id, namespace, stream)): Path<(String, String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Stream>, ApiError> {
    require_stream_manage(&state, &tenant_id, &headers, &namespace, &stream).await?;
    ensure_tenant_namespace(&state, &tenant_id, &namespace).await?;
    let key = StreamKey {
        tenant_id: tenant_id.clone(),
        namespace: namespace.clone(),
        stream,
    };
    match state.store.get_stream(&key).await {
        Ok(stream) => Ok(Json(stream)),
        Err(StoreError::NotFound(_)) => Err(api_not_found("stream not found")),
        Err(err) => Err(api_internal("failed to fetch stream", &err)),
    }
}

#[utoipa::path(
    patch,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/streams/{stream}",
    tag = "streams",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier"),
        ("stream" = String, Path, description = "Stream identifier")
    ),
    request_body = StreamPatchRequest,
    responses(
        (status = 200, description = "Stream updated", body = Stream),
        (status = 400, description = "Invalid request, such as a `mount` that is not a valid topic prefix", body = crate::api::types::ErrorResponse),
        (status = 404, description = "Stream or namespace not found", body = crate::api::types::ErrorResponse),
        (status = 409, description = "`mount` overlaps the mount of another stream of the tenant, the stream would be mounted without being durable, or a mount needs a newer metadata level than the group has reached", body = crate::api::types::ErrorResponse),
        (status = 503, description = "`unavailable`: no quorum committed the write in time, and it may still land, so do not blindly retry", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn patch_stream(
    Path((tenant_id, namespace, stream)): Path<(String, String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<StreamPatchRequest>,
) -> Result<Json<Stream>, ApiError> {
    require_stream_manage(&state, &tenant_id, &headers, &namespace, &stream).await?;
    if let Some(retention) = &body.retention {
        retention
            .validate()
            .map_err(|err| api_validation_error(&err))?;
    }
    if let Some(Some(mount)) = &body.mount {
        crate::model::mount::validate(mount).map_err(|err| api_validation_error(&err))?;
    }
    ensure_tenant_namespace(&state, &tenant_id, &namespace).await?;
    let key = StreamKey {
        tenant_id: tenant_id.clone(),
        namespace: namespace.clone(),
        stream,
    };
    match state.store.patch_stream(&key, body).await {
        Ok(updated) => Ok(Json(updated)),
        Err(StoreError::NotFound(_)) => Err(api_not_found("stream not found")),
        Err(ref err)
            if let Some(refusal) = crate::model::mount::refusal(err)
                .or_else(|| crate::store::upgrade_refusal(err)) =>
        {
            Err(api_conflict("conflict", refusal))
        }
        Err(err) => Err(api_internal("failed to update stream", &err)),
    }
}

#[utoipa::path(
    delete,
    path = "/v1/tenants/{tenant_id}/namespaces/{namespace}/streams/{stream}",
    tag = "streams",
    params(
        ("tenant_id" = String, Path, description = "Tenant identifier"),
        ("namespace" = String, Path, description = "Namespace identifier"),
        ("stream" = String, Path, description = "Stream identifier")
    ),
    responses(
        (status = 204, description = "Stream deleted, and its Raft groups can no longer acknowledge a write: a majority of every voter set its groups could run stopped their members (a target replaced before the control plane reached metadata level 57 is not counted)"),
        (status = 404, description = "Stream or namespace not found", body = crate::api::types::ErrorResponse),
        (status = 503, description = "`unavailable`: no quorum committed the write in time, and it may still land, so do not blindly retry; or `deleting`: the stream is deleted but its Raft groups have not all stopped yet, so retry the delete, which waits on the same fence", body = crate::api::types::ErrorResponse)
    )
)]
pub(crate) async fn delete_stream(
    Path((tenant_id, namespace, stream)): Path<(String, String, String)>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<StatusCode, ApiError> {
    require_stream_manage(&state, &tenant_id, &headers, &namespace, &stream).await?;
    ensure_tenant_namespace(&state, &tenant_id, &namespace).await?;
    let key = StreamKey {
        tenant_id,
        namespace,
        stream,
    };
    let of_key = |fence: &crate::model::StreamDeleteFence| {
        fence.kind == crate::model::ShardKind::Stream && fence.key() == key
    };
    match state.store.delete_stream(&key).await {
        Ok(_) => {}
        // A retry of a delete that answered `deleting` waits on its fence.
        Err(StoreError::NotFound(_))
            if crate::api::delete_fence::pending(&state, of_key).await? => {}
        Err(StoreError::NotFound(_)) => return Err(api_not_found("stream not found")),
        Err(err) => return Err(api_internal("failed to delete stream", &err)),
    }
    crate::api::delete_fence::await_fences(&state, of_key).await?;
    Ok(StatusCode::NO_CONTENT)
}

pub(crate) fn stream_object(tenant_id: &str, namespace: &str, stream: &str) -> ParsedObject {
    ParsedObject::Stream {
        tenant_id: tenant_id.to_string(),
        namespace: Segment::Exact(namespace.to_string()),
        stream: Segment::Exact(stream.to_string()),
    }
}

/// What the caller may create: `stream.manage` scopes, which also allow a
/// `mount`, and `stream.create` scopes, which do not.
pub(crate) struct StreamCreators {
    manage: Vec<ParsedObject>,
    create: Vec<ParsedObject>,
}

impl StreamCreators {
    /// The caller's scopes within `tenant_id`; 403 when it holds neither action.
    pub(crate) async fn of(
        state: &AppState,
        tenant_id: &str,
        headers: &HeaderMap,
    ) -> Result<Self, ApiError> {
        let mut creators = Self {
            manage: Vec::new(),
            create: Vec::new(),
        };
        for perm in tenant_permissions(state, tenant_id, headers).await? {
            match perm.action.as_str() {
                ACTION_STREAM_MANAGE => creators.manage.push(perm.object),
                // Policy writes take it over stream objects only, but a
                // bootstrap policy is not checked, and a tenant or namespace
                // object would contain every stream under it.
                ACTION_STREAM_CREATE if matches!(perm.object, ParsedObject::Stream { .. }) => {
                    creators.create.push(perm.object)
                }
                _ => {}
            }
        }
        if creators.manage.is_empty() && creators.create.is_empty() {
            return Err(refused(Refusal::Forbidden, "missing required permission"));
        }
        Ok(creators)
    }

    /// 403 unless the caller may create `body` in `namespace`. A mount claims a
    /// topic prefix across the whole tenant, so it needs `stream.manage`.
    pub(crate) fn check(
        &self,
        tenant_id: &str,
        namespace: &str,
        body: &StreamCreateRequest,
    ) -> Result<(), ApiError> {
        let target = stream_object(tenant_id, namespace, &body.stream);
        let within = |scopes: &[ParsedObject]| {
            scopes
                .iter()
                .any(|scope| object_within_scope(scope, &target))
        };
        if within(&self.manage) {
            return Ok(());
        }
        if !within(&self.create) {
            return Err(refused(
                Refusal::Forbidden,
                &format!("insufficient scope for stream {}", body.stream),
            ));
        }
        if body.mount.is_some() {
            return Err(refused(
                Refusal::Forbidden,
                &format!("a mount on stream {} needs stream.manage", body.stream),
            ));
        }
        Ok(())
    }
}

/// `stream.manage` over the named stream, from a token minted for this tenant.
async fn require_stream_manage(
    state: &AppState,
    tenant_id: &str,
    headers: &HeaderMap,
    namespace: &str,
    stream: &str,
) -> Result<(), ApiError> {
    let target = stream_object(tenant_id, namespace, stream);
    require_tenant_action(state, tenant_id, headers, ACTION_STREAM_MANAGE, &target).await
}

#[utoipa::path(
    get,
    path = "/v1/streams/snapshot",
    tag = "streams",
    responses(
        (status = 200, description = "Full stream snapshot", body = StreamSnapshotResponse)
    )
)]
pub(crate) async fn stream_snapshot(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<StreamSnapshotResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_VIEW).await?;
    let snapshot = state
        .store
        .stream_snapshot()
        .await
        .map_err(|err| api_internal("failed to load stream snapshot", &err))?;
    let tombstones = state
        .store
        .stream_tombstones()
        .await
        .map_err(|err| api_internal("failed to load stream tombstones", &err))?;
    let (encrypting_tenants, encrypting_tenants_seq) = encrypting_tenants(
        &state,
        snapshot
            .items
            .iter()
            .map(|stream| stream.tenant_id.as_str()),
    )
    .await?;
    Ok(Json(StreamSnapshotResponse {
        encrypting_tenants,
        encrypting_tenants_seq,
        items: snapshot.items,
        next_seq: snapshot.next_seq,
        tombstones,
        group_id: crate::api::identity::group_id(&state).await?,
    }))
}

#[utoipa::path(
    get,
    path = "/v1/streams/changes",
    tag = "streams",
    params(
        ("since" = Option<u64>, Query, description = "Last seen sequence")
    ),
    responses(
        (status = 200, description = "Stream change list", body = StreamChangesResponse)
    )
)]
pub(crate) async fn stream_changes(
    axum::extract::Query(params): axum::extract::Query<HashMap<String, String>>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<StreamChangesResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_VIEW).await?;
    let since = params
        .get("since")
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(0);
    let changes = state
        .store
        .stream_changes(since)
        .await
        .map_err(|err| api_internal("failed to load stream changes", &err))?;
    let (encrypting_tenants, encrypting_tenants_seq) = encrypting_tenants(
        &state,
        changes
            .items
            .iter()
            .map(|change| change.key.tenant_id.as_str()),
    )
    .await?;
    Ok(Json(StreamChangesResponse {
        encrypting_tenants,
        encrypting_tenants_seq,
        items: changes.items,
        next_seq: changes.next_seq,
        group_id: crate::api::identity::group_id(&state).await?,
    }))
}

async fn prepare_stream_create(
    state: &AppState,
    tenant_id: String,
    namespace: String,
    body: StreamCreateRequest,
) -> Result<Stream, ApiError> {
    let stream = stream_to_create(state, tenant_id, namespace, body).await?;
    if stream.durable && state.store.get_stream(&stream_key(&stream)).await.is_err() {
        let min_bytes = crate::store::storage_usage::MIN_SHARD_STORAGE_BYTES
            .saturating_mul(u64::from(stream.shards.max(1)))
            .saturating_mul(u64::from(stream.replication_factor.max(1)));
        if let Err(err) = state
            .store
            .check_storage_quota_for_create(&stream.tenant_id, &stream.namespace, min_bytes)
            .await
        {
            if let Some(refusal) = crate::store::storage_quota_refusal(&err) {
                return Err(api_conflict("storage_quota_exceeded", refusal));
            }
            return Err(api_internal("failed to check storage quota", &err));
        }
    }
    Ok(stream)
}
