//! Operator controls over shard moves: list them, start one, cancel one, see
//! what placement would do next, and pause placement's own moves. Also the
//! one control that loses data: abandoning a shard's unreachable log.
//!
//! Reads take `node.view:cluster:*`, like the assignment listing. Everything
//! that changes a move takes `node.manage:cluster:*`, the permission that
//! drains a node, which is the other way to make a shard move.
use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};

use crate::api::AppState;
use crate::api::error::{ApiError, api_conflict, api_error, api_internal};
use crate::api::nodes::require_cluster_node_view;
use crate::api::types::{
    PlacementPlanResponse, PlacementStatusResponse, PlannedShard, ShardMove, ShardMoveListResponse,
    ShardMoveRequest, ShardMoveResponse, ShardMoveStep, ShardReplication, ShardReplicationResponse,
};
use crate::auth::bearer::require_cluster_action;
use crate::auth::rbac::authorize::ACTION_NODE_MANAGE;
use crate::cluster::placement::{
    Decision, MoveStep, OperatorError, OperatorStep, PlacementRead, Refused, abandon_raft_log,
    abandon_refused, abandons_on_raft, cancel_move, preview_operator, run_operator, start_move,
};
use crate::model::{MoveReason, ShardKey, ShardKind, ShardState};
use crate::store::StoreError;

#[utoipa::path(
    get,
    path = "/v1/shard-moves",
    tag = "placement",
    responses((status = 200, description = "Moves in progress", body = ShardMoveListResponse))
)]
/// Moves and follower replacements in progress, with how far each has got.
///
/// # Errors
/// - 500 when the store cannot be read.
pub(crate) async fn list_shard_moves(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<ShardMoveListResponse>, ApiError> {
    require_cluster_node_view(&state, &headers).await?;
    let read = PlacementRead::load(state.store.as_ref(), &state.node_liveness)
        .await
        .map_err(|ref err| api_internal("read placement state", err))?;
    let items = read
        .existing
        .iter()
        .filter_map(|assignment| shard_move(assignment, &read))
        .collect();
    Ok(Json(ShardMoveListResponse {
        paused: read.paused,
        items,
    }))
}

#[utoipa::path(
    post,
    path = "/v1/shard-moves",
    tag = "placement",
    request_body = ShardMoveRequest,
    responses(
        (status = 200, description = "Move started, or with `dry_run` what it would write", body = ShardMoveResponse),
        (status = 404, description = "No such shard or node", body = crate::api::types::ErrorResponse),
        (status = 409, description = "The move cannot start", body = crate::api::types::ErrorResponse)
    )
)]
/// Start moving a shard's leadership to `destination`.
///
/// The move then runs like any other: staged, fenced once the destination is
/// close, cut over once the leader has drained. Held to the move limits, but
/// not to a pause. On a cluster that runs durable streams on Raft, a shard's
/// destination must be a member of its set, and the start is one write that
/// names it leader.
///
/// When brokers report zones, the response says how many the shard's copies
/// span before and after. A move that narrows the spread is not refused, so
/// an operator can still move a shard anywhere; it is logged as a warning,
/// and `felix_shards_zone_unspread` counts the shard until placement spreads
/// it again. `dry_run` answers the same without starting anything.
///
/// # Errors
/// - 404 when the shard has no assignment or the destination is not
///   registered.
/// - 409 when the destination is not live, already leads the shard or is at
///   capacity, the shard is already moving, its leader is down, or a move
///   limit is reached; on a Raft shard, when the destination is not a member.
///   `conflict` when the store refused the write as the shard stands; read
///   it and retry.
pub(crate) async fn start_shard_move(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ShardMoveRequest>,
) -> Result<Json<ShardMoveResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_MANAGE).await?;
    let ShardMoveRequest {
        key,
        destination,
        dry_run,
    } = request;
    let decide =
        |catalog: &crate::cluster::placement::Catalog<'_>| start_move(catalog, &key, &destination);
    if dry_run {
        let decided = preview_operator(
            state.store.as_ref(),
            &state.node_liveness,
            state.move_policy.clone(),
            decide,
        )
        .await
        .map_err(operator_error)?;
        return Ok(Json(ShardMoveResponse {
            dry_run: true,
            ..response(decided)
        }));
    }
    let response = run(&state, decide).await?;
    if let (Some(before), Some(after)) = (response.zones_before, response.zones_after)
        && after < before
    {
        tracing::warn!(
            kind = %key.kind,
            name = %key.stream,
            shard = key.shard,
            destination = %destination,
            zones_before = before,
            zones_after = after,
            "an operator moved a shard to where its copies span fewer zones",
        );
    }
    Ok(response)
}

/// Which kind of shard a path names; a stream's unless it says otherwise.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct KindQuery {
    #[serde(default)]
    kind: ShardKind,
}

#[utoipa::path(
    delete,
    path = "/v1/shard-moves/{tenant_id}/{namespace}/{name}/{shard}",
    tag = "placement",
    params(
        ("tenant_id" = String, Path, description = "Tenant"),
        ("namespace" = String, Path, description = "Namespace"),
        ("name" = String, Path, description = "Stream or cache name"),
        ("shard" = u32, Path, description = "Shard number"),
        ("kind" = Option<ShardKind>, Query, description = "`stream` (default) or `cache`")
    ),
    responses(
        (status = 200, description = "Move cancelled", body = ShardMoveResponse),
        (status = 404, description = "No such shard", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Nothing to cancel", body = crate::api::types::ErrorResponse)
    )
)]
/// Cancel a shard's move.
///
/// Always a 409 `not_moving` for a shard that has an assignment: a Raft
/// group's set step is one membership change its leader commits, and an
/// in-memory shard moves in one write, so no move is left in flight to take
/// back. Move the shard back instead.
///
/// # Errors
/// - 404 when the shard has no assignment.
/// - 409 `not_moving` otherwise.
pub(crate) async fn cancel_shard_move(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((tenant_id, namespace, name, shard)): Path<(String, String, String, u32)>,
    Query(query): Query<KindQuery>,
) -> Result<Json<ShardMoveResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_MANAGE).await?;
    let key = ShardKey {
        tenant_id,
        namespace,
        stream: name,
        shard,
        kind: query.kind,
    };
    run(&state, |catalog| cancel_move(catalog, &key)).await
}

#[utoipa::path(
    post,
    path = "/v1/placement/abandon/{tenant_id}/{namespace}/{name}/{shard}",
    tag = "placement",
    params(
        ("tenant_id" = String, Path, description = "Tenant"),
        ("namespace" = String, Path, description = "Namespace"),
        ("name" = String, Path, description = "Stream or cache name"),
        ("shard" = u32, Path, description = "Shard number"),
        ("kind" = Option<ShardKind>, Query, description = "`stream` (default) or `cache`")
    ),
    responses(
        (status = 200, description = "Log abandoned and the shard placed afresh", body = ShardMoveResponse),
        (status = 404, description = "No such shard", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Nothing to abandon, or no node can take the shard; on Raft also `not_declared_dead`, `abandon_unsupported` or `abandon_refused`", body = crate::api::types::ErrorResponse)
    )
)]
/// Give up a shard's log and place the shard afresh. **This loses data.**
///
/// For a durable shard that placement is holding unplaced because the only copies
/// of its log are out of reach: its leader is not serving and no replica
/// holds everything it may have acknowledged. That includes every durable
/// shard with a replication factor of 1 whose broker is down. The shard
/// otherwise waits for that broker to return. The new leader is chosen as
/// for a new shard and starts from whatever it holds, usually nothing, at a
/// new generation; records only the old leader held are gone, acknowledged
/// ones included.
///
/// On Raft the shard's group is given up instead: refused until every broker
/// placed in its epoch is declared dead, the next epoch starts empty on one
/// live broker at a first index on the restore time line, above every offset
/// the lost group gave out. The new group has that one copy whatever the
/// stream's replication factor, and stays at one copy
/// (`docs/per-shard-raft.md`, "Abandoning a lost group").
///
/// # Errors
/// - 404 when the shard has no assignment.
/// - 409 `not_stranded` when the leader is serving or a replica can take
///   over without loss, and `unplaceable` when no node can take the shard.
/// - 409 on Raft: `not_declared_dead` while a broker placed in the group's
///   epoch is not declared dead, `abandon_unsupported` until the fleet
///   finalizes `raft_abandon`, and `abandon_refused` when the store refuses
///   the write (the shard moved on, or the time line is not yet a full
///   `MIN_OFFSET_GAP` above the offset floor and the last epoch's start,
///   which takes about four and a half minutes after that epoch began when
///   the control-plane clocks agree, longer if its clock ran ahead).
pub(crate) async fn abandon_shard_log(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path((tenant_id, namespace, name, shard)): Path<(String, String, String, u32)>,
    Query(query): Query<KindQuery>,
) -> Result<Json<ShardMoveResponse>, ApiError> {
    require_cluster_action(&state, &headers, ACTION_NODE_MANAGE).await?;
    let key = ShardKey {
        tenant_id,
        namespace,
        stream: name,
        shard,
        kind: query.kind,
    };
    let response = abandon_on_raft(&state, &key).await?;
    tracing::warn!(
        kind = %key.kind,
        name = %key.stream,
        shard = key.shard,
        leader = %response.assignment.leader,
        generation = response.assignment.generation,
        "an operator abandoned a shard's log; records only its previous leader held are lost",
    );
    Ok(response)
}

/// The abandon of a shard on Raft, or the reason a shard that is not on
/// Raft cannot be abandoned. One command the store checks and writes in one
/// compare and swap; see
/// [`crate::cluster::placement::abandon_raft_log`].
async fn abandon_on_raft(
    state: &AppState,
    key: &ShardKey,
) -> Result<Json<ShardMoveResponse>, ApiError> {
    let refused = |refused: Refused| operator_error(OperatorError::Refused(refused));
    // Read before the catalog, which is not held across an await.
    let finalized =
        crate::api::streams::fleet_finalized(state, felix_common::fleet::RAFT_ABANDON).await?;
    let dead = state
        .store
        .dead_nodes()
        .await
        .map_err(|ref err| api_internal("read the dead brokers", err))?;
    let read = PlacementRead::load(state.store.as_ref(), &state.node_liveness)
        .await
        .map_err(|ref err| api_internal("read placement state", err))?;
    let (start, from) = {
        let catalog = read.catalog(state.move_policy.clone());
        if !abandons_on_raft(&catalog, key) {
            return Err(refused(abandon_refused(&catalog, key)));
        }
        if !finalized {
            return Err(refused(Refused::AbandonUnsupported));
        }
        let start = abandon_raft_log(&catalog, key, &dead, felix_common::clock::wall_millis())
            .map_err(refused)?;
        let from = catalog
            .existing
            .iter()
            .find(|assignment| &assignment.key == key)
            .map(|assignment| assignment.leader.clone())
            .unwrap_or_default();
        (start, from)
    };
    drop(read);
    let to = start.leader.clone();
    let expected_generation = start.expected_generation;
    let assignment = state
        .store
        .abandon_raft_epoch(key, start)
        .await
        .map_err(|err| match err {
            StoreError::Conflict(why) => refused(Refused::AbandonRefused(why)),
            StoreError::NotFound(_) => refused(Refused::UnknownShard),
            ref other => api_internal("abandon a Raft shard's log", other),
        })?;
    state.placement_wakes.request_pass();
    Ok(Json(response(OperatorStep {
        step: MoveStep::Discard { from, to },
        assignment,
        expected_generation,
        zones: None,
    })))
}

#[utoipa::path(
    get,
    path = "/v1/placement/plan",
    tag = "placement",
    responses((status = 200, description = "What the next pass would do", body = PlacementPlanResponse))
)]
/// What placement would do on its next pass, without doing it.
///
/// # Errors
/// - 500 when the store cannot be read.
pub(crate) async fn placement_plan(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<PlacementPlanResponse>, ApiError> {
    require_cluster_node_view(&state, &headers).await?;
    let read = PlacementRead::load(state.store.as_ref(), &state.node_liveness)
        .await
        .map_err(|ref err| api_internal("read placement state", err))?;
    let plan = read.plan(state.move_policy.clone());
    let items = plan
        .shards
        .into_iter()
        .filter_map(|shard| {
            let (action, assignment, reason) = match shard.decision {
                Decision::Kept => return None,
                Decision::Place(leader, replicas) => (
                    "place".to_string(),
                    Some(crate::cluster::placement::assignment_for(
                        &shard.key, &leader, replicas,
                    )),
                    None,
                ),
                Decision::Move(step, assignment) => {
                    (step.label().to_string(), Some(assignment), None)
                }
                Decision::Waiting(blocked) => {
                    ("waiting".to_string(), None, Some(blocked.to_string()))
                }
                Decision::Settling { live, until_millis } => (
                    "settling".to_string(),
                    None,
                    Some(format!(
                        "{live} brokers live, fewer than the replication factor; \
                         placed on those at {until_millis} unless more register"
                    )),
                ),
                Decision::Unplaceable(why) => {
                    ("unplaceable".to_string(), None, Some(why.to_string()))
                }
            };
            Some(PlannedShard {
                key: shard.key,
                action,
                assignment,
                reason,
            })
        })
        .collect();
    Ok(Json(PlacementPlanResponse {
        paused: read.paused,
        items,
    }))
}

/// Which shards `GET /v1/placement/replication` lists.
#[derive(Debug, serde::Deserialize)]
pub(crate) struct ReplicationQuery {
    /// Only the under-replicated ones.
    #[serde(default)]
    under_replicated: bool,
}

#[utoipa::path(
    get,
    path = "/v1/placement/replication",
    tag = "placement",
    params(("under_replicated" = Option<bool>, Query, description = "List only under-replicated shards")),
    responses((status = 200, description = "Each shard's copies against its replication factor", body = ShardReplicationResponse))
)]
/// Each assigned shard's voting copies on serving brokers against its
/// replication factor.
///
/// # Errors
/// - 500 when the store cannot be read.
pub(crate) async fn shard_replication(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ReplicationQuery>,
) -> Result<Json<ShardReplicationResponse>, ApiError> {
    require_cluster_node_view(&state, &headers).await?;
    let read = PlacementRead::load(state.store.as_ref(), &state.node_liveness)
        .await
        .map_err(|ref err| api_internal("read placement state", err))?;
    let shards = crate::cluster::placement::replication(
        &read.streams,
        &read.caches,
        &read.nodes,
        &read.existing,
    );
    let under_replicated = shards.iter().filter(|s| s.under_replicated()).count();
    let items = shards
        .into_iter()
        .filter(|shard| !query.under_replicated || shard.under_replicated())
        .map(|shard| ShardReplication {
            under_replicated: shard.under_replicated(),
            key: shard.key,
            leader: shard.leader,
            desired_replicas: shard.desired,
            current_replicas: shard.current,
            unavailable: shard.unavailable,
        })
        .collect();
    Ok(Json(ShardReplicationResponse {
        under_replicated,
        items,
    }))
}

#[utoipa::path(
    post,
    path = "/v1/placement/pause",
    tag = "placement",
    responses((status = 200, description = "Placement's moves are paused", body = PlacementStatusResponse))
)]
/// Stop placement starting moves of its own, on every instance.
///
/// Moves already in flight finish: a fenced leader has stopped serving, and
/// holding it there would keep its shard unavailable. Cancel one to stop it.
/// An operator may still start moves. New shards are still placed and a
/// failed leader is still replaced; those are not moves.
///
/// # Errors
/// - 500 when the store cannot be written.
pub(crate) async fn pause_placement(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<PlacementStatusResponse>, ApiError> {
    set_paused(&state, &headers, true).await
}

#[utoipa::path(
    post,
    path = "/v1/placement/resume",
    tag = "placement",
    responses((status = 200, description = "Placement's moves are running", body = PlacementStatusResponse))
)]
/// Let placement start moves again.
///
/// # Errors
/// - 500 when the store cannot be written.
pub(crate) async fn resume_placement(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<PlacementStatusResponse>, ApiError> {
    set_paused(&state, &headers, false).await
}

async fn set_paused(
    state: &AppState,
    headers: &HeaderMap,
    paused: bool,
) -> Result<Json<PlacementStatusResponse>, ApiError> {
    require_cluster_action(state, headers, ACTION_NODE_MANAGE).await?;
    state
        .store
        .set_moves_paused(paused)
        .await
        .map_err(|ref err| store_error("set whether placement is paused", err))?;
    tracing::info!(paused, "placement's moves paused or resumed by an operator");
    if !paused {
        state.placement_wakes.request_pass();
    }
    Ok(Json(PlacementStatusResponse { paused }))
}

async fn run(
    state: &AppState,
    decide: impl Fn(
        &crate::cluster::placement::Catalog<'_>,
    ) -> Result<crate::cluster::placement::OperatorStep, Refused>,
) -> Result<Json<ShardMoveResponse>, ApiError> {
    match run_operator(
        state.store.as_ref(),
        &state.node_liveness,
        state.move_policy.clone(),
        &state.placement_wakes,
        decide,
    )
    .await
    {
        Ok(written) => Ok(Json(response(written))),
        Err(err) => Err(operator_error(err)),
    }
}

fn response(decided: OperatorStep) -> ShardMoveResponse {
    ShardMoveResponse {
        step: decided.step.label().to_string(),
        assignment: decided.assignment,
        dry_run: false,
        zones_before: decided.zones.map(|zones| zones.before),
        zones_after: decided.zones.map(|zones| zones.after),
    }
}

fn operator_error(err: OperatorError) -> ApiError {
    match err {
        OperatorError::Refused(refused) => match refused {
            Refused::UnknownShard | Refused::UnknownNode(_) => {
                api_error(StatusCode::NOT_FOUND, refused.code(), &refused.to_string())
            }
            other => api_conflict(other.code(), &other.to_string()),
        },
        OperatorError::Store(err) => store_error("change a shard move", &err),
        OperatorError::Contended => api_conflict(
            "contended",
            "the shard kept changing while this was decided; try again",
        ),
    }
}

/// A store conflict is a 409 `conflict`: the store refused the write as the
/// shard stands, such as a Raft set its reported voters do not yet keep a
/// majority of, and the same request may succeed once the shard moves on.
fn store_error(message: &str, err: &crate::store::StoreError) -> ApiError {
    match err {
        crate::store::StoreError::Conflict(why) => api_conflict("conflict", why),
        other => api_internal(message, other),
    }
}

/// The move in progress on `assignment`, if there is one.
fn shard_move(
    assignment: &crate::model::ShardAssignment,
    read: &PlacementRead,
) -> Option<ShardMove> {
    let is_draining = |id: &str| {
        read.nodes.iter().any(|node| {
            node.node_id == id
                && (node.status.lifecycle == crate::model::NodeLifecycle::Draining
                    || (node.status.lifecycle == crate::model::NodeLifecycle::Live
                        && node.spec.is_internal()))
        })
    };
    let is_live = |id: &str| {
        read.nodes.iter().any(|node| {
            node.node_id == id
                && node.status.lifecycle == crate::model::NodeLifecycle::Live
                && !node.spec.is_internal()
        })
    };
    let (step, destination, replacing, reason) = if assignment.state == ShardState::Draining {
        (
            ShardMoveStep::Fenced,
            assignment.successor.clone(),
            None,
            assignment.move_reason,
        )
    } else if let Some(successor) = &assignment.successor {
        (
            ShardMoveStep::Staged,
            Some(successor.clone()),
            None,
            assignment.move_reason,
        )
    } else if let Some(joining) = &assignment.joining
        && assignment.move_reason == Some(MoveReason::Restore)
    {
        // Which follower it stands in for, if any, is in
        // `/v1/placement/replication`, which reads the brokers.
        (
            ShardMoveStep::Restoring,
            Some(joining.clone()),
            None,
            assignment.move_reason,
        )
    } else if let Some(joining) = &assignment.joining {
        let replacing = assignment
            .replicas
            .iter()
            .find(|replica| *replica != joining)
            .cloned();
        (
            ShardMoveStep::Replacing,
            Some(joining.clone()),
            replacing,
            assignment.move_reason,
        )
    } else if let Some(voters) = assignment.raft.voters() {
        let joining = assignment
            .nodes()
            .find(|node| !voters.members.contains_key(*node))
            .cloned();
        let leaving = voters
            .members
            .keys()
            .find(|node| !assignment.nodes().any(|member| member == *node))
            .cloned();
        match (joining, leaving) {
            (Some(join), Some(leave)) => {
                let reason = assignment.move_reason.or_else(|| {
                    if is_draining(&leave) {
                        Some(MoveReason::Replace)
                    } else if !is_live(&leave) {
                        Some(MoveReason::Restore)
                    } else {
                        Some(MoveReason::Balance)
                    }
                });
                (ShardMoveStep::Replacing, Some(join), Some(leave), reason)
            }
            (Some(join), None) => {
                let rf = desired_rf(assignment, read);
                let step = if rf == 1 {
                    ShardMoveStep::Staged
                } else {
                    ShardMoveStep::Restoring
                };
                let reason = assignment.move_reason.or_else(|| {
                    if is_draining(&assignment.leader) {
                        Some(MoveReason::Drain)
                    } else if rf == 1 {
                        Some(MoveReason::Balance)
                    } else {
                        Some(MoveReason::Restore)
                    }
                });
                (step, Some(join), None, reason)
            }
            (None, Some(leave)) => {
                let reason = assignment.move_reason.or_else(|| {
                    if is_draining(&leave) {
                        Some(MoveReason::Drain)
                    } else if !is_live(&leave) {
                        Some(MoveReason::Restore)
                    } else {
                        Some(MoveReason::Balance)
                    }
                });
                (
                    ShardMoveStep::Replacing,
                    Some(assignment.leader.clone()),
                    Some(leave),
                    reason,
                )
            }
            (None, None) => {
                if assignment.move_reason == Some(MoveReason::Operator) {
                    (
                        ShardMoveStep::Leading,
                        Some(assignment.leader.clone()),
                        None,
                        assignment.move_reason,
                    )
                } else if let Some(reported) = assignment.reported_leader()
                    && reported != assignment.leader
                {
                    let reason = assignment.move_reason.or_else(|| {
                        if is_draining(reported) {
                            Some(MoveReason::Drain)
                        } else {
                            Some(MoveReason::Balance)
                        }
                    });
                    (
                        ShardMoveStep::Leading,
                        Some(assignment.leader.clone()),
                        None,
                        reason,
                    )
                } else {
                    return None;
                }
            }
        }
    } else if assignment.move_reason == Some(MoveReason::Operator) {
        (
            ShardMoveStep::Leading,
            Some(assignment.leader.clone()),
            None,
            assignment.move_reason,
        )
    } else {
        return None;
    };
    let key = &assignment.key;
    let leader = match step {
        ShardMoveStep::Leading => assignment
            .reported_leader()
            .unwrap_or(&assignment.leader)
            .to_string(),
        _ => assignment.leader.clone(),
    };
    Some(ShardMove {
        key: key.clone(),
        leader,
        destination,
        replacing,
        step,
        reason,
        started_at_millis: assignment.move_started_at_millis,
        generation: assignment.generation,
    })
}

fn desired_rf(assignment: &crate::model::ShardAssignment, read: &PlacementRead) -> u32 {
    let key = &assignment.key;
    match key.kind {
        ShardKind::Stream => read
            .streams
            .iter()
            .find(|s| {
                s.tenant_id == key.tenant_id
                    && s.namespace == key.namespace
                    && s.stream == key.stream
            })
            .map(|s| s.replication_factor)
            .unwrap_or(1)
            .max(1),
        ShardKind::Cache => read
            .caches
            .iter()
            .find(|c| {
                c.tenant_id == key.tenant_id
                    && c.namespace == key.namespace
                    && c.cache == key.stream
            })
            .map(|c| c.replication_factor)
            .unwrap_or(1)
            .max(1),
    }
}

#[cfg(test)]
mod tests;
