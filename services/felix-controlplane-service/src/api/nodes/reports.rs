//! What brokers report about themselves: liveness, and their replicas'
//! positions.
use axum::Json;
use axum::extract::{Path, State};
use axum::http::HeaderMap;

use super::require_node_manage;
use crate::api::AppState;
use crate::api::error::{
    ApiError, api_conflict, api_internal, api_not_found, api_validation_error,
};
use crate::api::types::{
    NodeHeartbeatRequest, NodeHeartbeatResponse, RaftCopyIdRequest, RaftCopyIdResponse,
    RaftFloorsRequest, RaftFloorsResponse, ReplicaStatusRequest, ReplicaStatusResponse,
    ReportOutcome, ShardReplicaStatus, ShardReportOutcome,
};
use crate::store::{ReportWrite, StoreError};

/// Most floors one request may carry: what a broker sends in one tick, so
/// one request is one bounded proposal.
const MAX_RAFT_FLOORS: usize = 1024;

#[utoipa::path(
    post,
    path = "/v1/nodes/{node_id}/heartbeat",
    tag = "nodes",
    params(("node_id" = String, Path, description = "Broker node identifier")),
    request_body = NodeHeartbeatRequest,
    responses(
        (status = 200, description = "Heartbeat recorded", body = NodeHeartbeatResponse),
        (status = 404, description = "Node is not registered", body = crate::api::types::ErrorResponse),
        (status = 409, description = "Heartbeat is for a superseded incarnation", body = crate::api::types::ErrorResponse)
    )
)]
/// Record that a broker is alive.
///
/// Returns the node's current lifecycle and how soon the next heartbeat is
/// expected. A broker that finds itself `down` here has been expired and must
/// register again before it is eligible for placement.
///
/// # Errors
/// - 404 when the node is not registered.
/// - 409 when the reported incarnation is older than the recorded one.
pub(crate) async fn report_health(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(request): Json<NodeHeartbeatRequest>,
) -> Result<Json<NodeHeartbeatResponse>, ApiError> {
    require_node_manage(&state, &headers, &node_id).await?;
    // The *store's* clock, not this instance's. Expiry is judged against the
    // same one, and with several instances over one database those are
    // different processes — see `ControlPlaneStore::now_millis`. Still not the
    // caller's, which would let a broker postpone its own timeout.
    let now = state
        .store
        .now_millis()
        .await
        .map_err(|ref err| api_internal("read the store clock", err))?;

    let node = state
        .store
        .record_node_heartbeat(&node_id, request.incarnation, now)
        .await
        .map_err(|err| match err {
            StoreError::NotFound(_) => api_not_found("node is not registered"),
            StoreError::Conflict(ref message) => api_conflict("conflict", message),
            ref other => api_internal("record node heartbeat", other),
        })?;

    // After the heartbeat was accepted, so a superseded incarnation's report
    // is never kept. A failure costs only this beat's copy: the next beat
    // carries the sequence again.
    if let Some(root) = request.root {
        let heard = crate::model::RootSequence {
            storage_id: root.storage_id,
            sequence: root.sequence,
            incarnation: request.incarnation,
        };
        if let Err(err) = crate::model::validate_storage_id(&heard.storage_id) {
            tracing::warn!(node_id = %node.node_id, error = %err, "ignored a root sequence under a malformed storage id");
        } else if let Err(err) = state.store.record_root_sequence(&node.node_id, heard).await {
            tracing::warn!(
                node_id = %node.node_id,
                error = %err,
                "could not keep this broker's root sequence",
            );
        }
    }

    // As the root sequence: after the accept, and lost only for this beat.
    // Only from the node's current process: a beat from above it is accepted
    // after a restore rewound the record, and must not stand for the process
    // the next registration starts.
    if let Some(incarnation) = request.placement_incarnation
        && request.incarnation == node.status.incarnation
    {
        let heard = crate::model::PlacementAck {
            incarnation,
            node_incarnation: request.incarnation,
        };
        if let Err(err) = state.store.record_placement_ack(&node.node_id, heard).await {
            tracing::warn!(
                node_id = %node.node_id,
                error = %err,
                "could not keep this broker's placement acknowledgement",
            );
        }
    }

    // As the placement acknowledgement: only from the node's current
    // process, and a failure costs this beat's copy only, as the next beat
    // says it again.
    if request.incarnation == node.status.incarnation {
        for stopped in &request.stopped_streams {
            let key = crate::model::StreamKey {
                tenant_id: stopped.tenant_id.clone(),
                namespace: stopped.namespace.clone(),
                stream: stopped.stream.clone(),
            };
            if let Err(err) = state
                .store
                .record_stream_stopped(&node.node_id, &key, stopped.incarnation)
                .await
            {
                tracing::warn!(
                    node_id = %node.node_id,
                    stream = %key.stream,
                    incarnation = stopped.incarnation,
                    error = %err,
                    "could not record that this broker stopped a deleted stream's members",
                );
            }
        }
    }

    // Lost, it costs a failover the lease's wait, not the heartbeat.
    if !request.suspects.is_empty() {
        let suspicion = crate::model::NodeSuspicion {
            node_id: node.node_id.clone(),
            incarnation: request.incarnation,
            suspects: request.suspects,
            reported_at_millis: now,
        };
        match state.store.record_suspicion(suspicion).await {
            Ok(()) => state.placement_wakes.request_pass(),
            Err(err) => tracing::warn!(
                node_id = %node.node_id,
                error = %err,
                "could not record which leaders this broker cannot reach",
            ),
        }
    }

    let fleet_features = state
        .store
        .enabled_fleet_features()
        .await
        .map_err(|ref err| api_internal("read the enabled fleet features", err))?;

    // After the heartbeat was recorded, so the seq covers every change
    // committed before the broker's renewal. A broker that asks is not
    // serving until it has one, so failing its heartbeat here costs nothing.
    let assignment_seq = if request.want_assignment_seq {
        state
            .store
            .confirmed_shard_assignment_head()
            .await
            .map_err(|ref err| api_internal("read the shard assignment feed's head", err))?
    } else {
        None
    };

    // Left out while 0, so a group that never restored answers as before.
    // Missing it costs the broker one beat's acknowledgement.
    let placement_incarnation = match state.store.placement_incarnation().await {
        Ok(incarnation) => (incarnation > 0).then_some(incarnation),
        Err(err) => {
            tracing::warn!(error = %err, "could not read the placement incarnation");
            None
        }
    };

    // Computed from the record and the beat, so nothing is stored. A beat
    // can be above the record only when the record lost registrations, as a
    // restore does: the broker's acknowledgements are not the record's
    // process's until it registers again. The registration time must be the
    // record's, so a process of a node deleted and added again since is not
    // asked to take the new record over. Only a live node: registering sets
    // it live, which would undo a drain.
    let register_again = request.registered_at_millis == Some(node.status.registered_at_millis)
        && request.incarnation > node.status.incarnation
        && node.status.lifecycle == crate::model::NodeLifecycle::Live;

    // Missing them costs the delete one beat.
    let stream_fences = match state.store.stream_delete_fences().await {
        Ok(fences) => fences
            .into_iter()
            .filter(|fence| fence.names(&node.node_id) && !fence.stopped.contains(&node.node_id))
            .map(|fence| crate::model::StreamTombstone {
                tenant_id: fence.tenant_id,
                namespace: fence.namespace,
                stream: fence.stream,
                incarnation: fence.incarnation,
            })
            .collect(),
        Err(err) => {
            tracing::warn!(error = %err, "could not read the stream deletes waiting on brokers");
            Vec::new()
        }
    };

    Ok(Json(NodeHeartbeatResponse {
        node_id: node.node_id,
        lifecycle: node.status.lifecycle,
        heartbeat_interval_ms: state.node_liveness.heartbeat_interval_ms,
        expiry_timeout_ms: state.node_liveness.expiry_timeout_ms,
        fleet_features,
        assignment_seq,
        placement_incarnation,
        register_again,
        stream_fences,
    }))
}

#[utoipa::path(
    post,
    path = "/v1/nodes/{node_id}/replica-status",
    tag = "nodes",
    params(("node_id" = String, Path, description = "Broker node identifier")),
    request_body = ReplicaStatusRequest,
    responses(
        (status = 200, description = "Every shard's report was stored", body = ReplicaStatusResponse),
        (status = 404, description = "Node is not registered", body = crate::api::types::ErrorResponse),
        (status = 409, description = "At least one shard's report was not stored; `shards` says which and why", body = ReplicaStatusResponse)
    )
)]
/// Record which replicas a leader believes hold each of its shards.
///
/// Promotion is gated on this. Without it a lost leader cannot be replaced at
/// all, and with a stale answer it can be replaced by a broker holding less
/// than it claims — so reports expire, and the expiry is derived from the
/// liveness settings rather than trusted from the caller.
///
/// Two checks, not one. A broker may speak for itself and no one else, as for
/// a heartbeat — and it may only report on shards it currently leads. The
/// second matters just as much: speaking for yourself about someone else's
/// shard is still nominating yourself for promotion.
///
/// The answer is per shard, because the leader moves its quorum mark on it: a
/// `Quorum` write is acknowledged only once a report naming its replicas is
/// the one failover will read, so a report that was not stored must not read
/// as one that was. 409 when any shard was refused, so a broker that only
/// looks at the status holds its marks rather than trusting the batch.
///
/// # Errors
/// - 404 when the node is not registered.
pub(crate) async fn report_replica_status(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(request): Json<ReplicaStatusRequest>,
) -> Result<(axum::http::StatusCode, Json<ReplicaStatusResponse>), ApiError> {
    require_node_manage(&state, &headers, &node_id).await?;
    // The store's clock, like a heartbeat, and for the same reason: the
    // report is judged by the placement pass, which may run on a different
    // instance, so the two sides need a clock they share. Not the caller's,
    // which would let a broker keep its own report alive.
    let now = state
        .store
        .now_millis()
        .await
        .map_err(|ref err| api_internal("read the store clock", err))?;
    // Not enforced: a broker reports before its registration returns an
    // incarnation, and sends 0 until then. The leadership check below is the
    // stronger one; the incarnation only says which process `by_round` came
    // from. A process serves on its lease only once it has registered, which
    // moves the node past every report an earlier process made.
    let leader_incarnation = if request.shards.iter().any(|shard| shard.by_round) {
        current_incarnation(&state, &node_id, request.incarnation).await?
    } else {
        None
    };

    let incarnations = registered_incarnations(&state, &node_id, &request.shards).await?;

    // Grown, not sized from the request: the shard count is the caller's.
    let mut outcomes = Vec::new();
    for shard in request.shards {
        let outcome = record_one(
            &state,
            &node_id,
            now,
            leader_incarnation,
            &incarnations,
            &shard,
        )
        .await?;
        if !outcome.accepted() {
            metrics::counter!(
                "felix_replica_status_rejected_total",
                "reason" => rejection_label(outcome)
            )
            .increment(1);
        }
        outcomes.push(ShardReportOutcome {
            tenant_id: shard.tenant_id,
            namespace: shard.namespace,
            stream: shard.stream,
            shard: shard.shard,
            kind: shard.kind,
            generation: shard.generation,
            outcome,
        });
    }
    let status = if outcomes.iter().all(|shard| shard.outcome.accepted()) {
        axum::http::StatusCode::OK
    } else {
        axum::http::StatusCode::CONFLICT
    };
    Ok((status, Json(ReplicaStatusResponse { shards: outcomes })))
}

/// `reported`, if it is the node's incarnation now.
#[utoipa::path(
    post,
    path = "/v1/nodes/{node_id}/raft-copy-id",
    tag = "nodes",
    params(("node_id" = String, Path, description = "Broker node identifier")),
    request_body = RaftCopyIdRequest,
    responses(
        (status = 200, description = "The id is on the shard's record", body = RaftCopyIdResponse),
        (status = 404, description = "The shard has no assignment", body = crate::api::types::ErrorResponse),
        (status = 409, description = "The id cannot be recorded now", body = crate::api::types::ErrorResponse)
    )
)]
/// Record the Raft copy id a broker holds for a shard that switched to Raft.
///
/// Once every broker in the shard's set has reported one, the control plane
/// writes the shard's target from them, and writes it again when a broker
/// reports a new id. A change of the set does not rewrite the target yet.
/// A broker reports only its own copy, from the process it registered.
/// Placement records one for a down voter the same way, from the voters
/// its group reported (`docs/per-shard-raft.md`, "Where a target comes from").
///
/// # Errors
/// - 404 when the shard has no assignment.
/// - 409 when the shard has not switched to Raft, the node is not in its
///   set, `registered_at_millis` and `incarnation` are not the node's
///   current registration, the id would
///   change the target while a registered broker has not acknowledged the
///   placement incarnation, or a control-plane member is
///   below metadata version 36.
pub(crate) async fn report_raft_copy_id(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(request): Json<RaftCopyIdRequest>,
) -> Result<Json<RaftCopyIdResponse>, ApiError> {
    require_node_manage(&state, &headers, &node_id).await?;
    match state
        .store
        .record_raft_copy_id(
            &request.key,
            &node_id,
            request.registered_at_millis,
            request.incarnation,
            request.copy_id,
            request.shard_incarnation,
            request.group_epoch,
        )
        .await
    {
        Ok(changed) => {
            if changed {
                tracing::info!(
                    node_id = %node_id,
                    name = %request.key.stream,
                    shard = request.key.shard,
                    copy_id = request.copy_id,
                    "recorded a broker's Raft copy id",
                );
                // The id may complete the set's target, or make a voter the
                // leader already reported count: either can let a waiting
                // set step go ahead.
                state.placement_wakes.forget_raft_voters(&request.key);
                state.placement_wakes.request_pass();
            }
            Ok(Json(RaftCopyIdResponse { changed }))
        }
        Err(StoreError::NotFound(_)) => Err(api_not_found("shard has no assignment")),
        Err(StoreError::Conflict(ref message)) => Err(api_conflict("conflict", message)),
        Err(ref err) => Err(api_internal("record the Raft copy id", err)),
    }
}

#[utoipa::path(
    post,
    path = "/v1/nodes/{node_id}/raft-floors",
    tag = "nodes",
    params(("node_id" = String, Path, description = "Broker node identifier")),
    request_body = RaftFloorsRequest,
    responses(
        (status = 200, description = "Every entry was decided", body = RaftFloorsResponse),
        (status = 400, description = "More than 1024 floors in one request", body = crate::api::types::ErrorResponse),
        (status = 409, description = "A control-plane member is below metadata version 38", body = crate::api::types::ErrorResponse)
    )
)]
/// Report the committed log id of each Raft group the broker leads.
///
/// The control plane keeps the highest per shard, stream incarnation and
/// reform epoch as the shard's offset floor, and only raises it. Each entry
/// is decided on its own: one for a missing shard, a shard not on Raft,
/// another incarnation or epoch, or a higher index at a lower term is
/// skipped and not counted, and the rest still apply.
///
/// # Errors
/// - 400 for more than 1024 entries, the most a broker sends at once.
/// - 409 for the whole batch when a control-plane member is below metadata
///   version 38 or its level is unknown. Nothing in it was recorded.
pub(crate) async fn report_raft_floors(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(node_id): Path<String>,
    Json(request): Json<RaftFloorsRequest>,
) -> Result<Json<RaftFloorsResponse>, ApiError> {
    require_node_manage(&state, &headers, &node_id).await?;
    if request.floors.len() > MAX_RAFT_FLOORS {
        return Err(api_validation_error(&format!(
            "at most {MAX_RAFT_FLOORS} floors in one request"
        )));
    }
    // Judged only once the store took the batch, so a refused one wakes
    // nothing and is news again when it is retried.
    let with_voters: Vec<_> = request
        .floors
        .iter()
        .filter(|floor| floor.voters.is_some())
        .cloned()
        .collect();
    match state
        .store
        .record_raft_floors(&node_id, request.floors)
        .await
    {
        Ok(raised) => {
            // A Raft set step waits on the voters the leader reports, so
            // placement runs now rather than at its next tick.
            if state
                .placement_wakes
                .raft_voters_reported(&node_id, &with_voters)
            {
                state.placement_wakes.request_pass();
            }
            Ok(Json(RaftFloorsResponse { raised }))
        }
        Err(StoreError::Conflict(ref message)) => Err(api_conflict("conflict", message)),
        Err(ref err) => Err(api_internal("record the Raft offset floors", err)),
    }
}

async fn current_incarnation(
    state: &AppState,
    node_id: &str,
    reported: u64,
) -> Result<Option<u64>, ApiError> {
    match state.store.get_node(node_id).await {
        Ok(node) => Ok((node.status.incarnation == reported).then_some(reported)),
        Err(StoreError::NotFound(_)) => Ok(None),
        Err(ref other) => Err(api_internal("read the node", other)),
    }
}

/// The incarnation every node the request names is registered at, read
/// before any report in it is stored. A registration landing after this read
/// leaves the node at a newer incarnation than the report says, which only
/// ever counts it for less.
async fn registered_incarnations(
    state: &AppState,
    node_id: &str,
    shards: &[ShardReplicaStatus],
) -> Result<std::collections::BTreeMap<String, u64>, ApiError> {
    let mut named = std::collections::BTreeSet::from([node_id]);
    for shard in shards {
        named.extend(named_nodes(shard));
    }
    let mut incarnations = std::collections::BTreeMap::new();
    for id in named {
        match state.store.get_node(id).await {
            Ok(node) => {
                incarnations.insert(id.to_string(), node.status.incarnation);
            }
            Err(StoreError::NotFound(_)) => {}
            Err(ref other) => return Err(api_internal("read the node", other)),
        }
    }
    Ok(incarnations)
}

/// Every follower one shard's report says something about.
fn named_nodes(shard: &ShardReplicaStatus) -> impl Iterator<Item = &str> {
    shard
        .caught_up
        .iter()
        .map(String::as_str)
        .chain(shard.replica_offsets.iter().map(|r| r.node_id.as_str()))
        .chain(
            shard
                .replica_counter_offsets
                .iter()
                .map(|r| r.node_id.as_str()),
        )
        .chain(shard.replica_storage_ids.keys().map(String::as_str))
}

/// The incarnation each node a report names is held to: the leader's as
/// registered, and each follower's as the leader measured it on the
/// connection its positions came over. A follower measured before it
/// registered is left out, so it never counts on its incarnation.
///
/// A follower the leader sent none for predates the handshake's incarnation,
/// and gets the one registered as the report arrived. That stamp can name a
/// process the leader never spoke to, so it only stands in during a roll.
fn node_incarnations(
    leader: &str,
    shard: &ShardReplicaStatus,
    registered: &std::collections::BTreeMap<String, u64>,
) -> std::collections::BTreeMap<String, u64> {
    std::iter::once(leader)
        .chain(named_nodes(shard))
        .filter_map(|id| {
            let incarnation = match shard.replica_incarnations.get(id) {
                Some(measured) if id != leader => (*measured)?,
                _ => *registered.get(id)?,
            };
            Some((id.to_string(), incarnation))
        })
        .collect()
}

/// Judge one shard's report and, if it passes, store it. `by_round` is kept
/// only with `leader_incarnation`, the reporting process's incarnation.
async fn record_one(
    state: &AppState,
    node_id: &str,
    now: u64,
    leader_incarnation: Option<u64>,
    incarnations: &std::collections::BTreeMap<String, u64>,
    shard: &ShardReplicaStatus,
) -> Result<ReportOutcome, ApiError> {
    let key = crate::model::ShardKey {
        tenant_id: shard.tenant_id.clone(),
        namespace: shard.namespace.clone(),
        stream: shard.stream.clone(),
        shard: shard.shard,
        kind: shard.kind.into(),
    };

    // Being authorised to speak for yourself is not the same as leading
    // this shard. Without this, any node credential can list itself as
    // caught up for any shard and nominate itself for promotion.
    let assignment = match state.store.get_shard_assignment(&key).await {
        Ok(assignment) => assignment,
        // An unplaced shard has no leader, so nobody can report on it.
        Err(StoreError::NotFound(_)) => return Ok(ReportOutcome::Unassigned),
        Err(ref other) => return Err(api_internal("read shard assignment", other)),
    };
    let assignment = adopt_if_elected(state, node_id, &key, shard, assignment).await?;
    if assignment.leader != node_id {
        tracing::warn!(
            node_id = %node_id,
            leader = %assignment.leader,
            stream = %key.stream,
            shard = key.shard,
            "a broker reported replica positions for a shard it does not lead",
        );
        return Ok(ReportOutcome::NotLeader);
    }
    // A generation past the assignment's cannot be one the broker read, and
    // accepting it would wedge the shard: `record` drops everything older,
    // so one report claiming u64::MAX blocks every real one after it.
    if shard.generation > assignment.generation {
        tracing::warn!(
            node_id = %node_id,
            reported = shard.generation,
            assigned = assignment.generation,
            stream = %key.stream,
            shard = key.shard,
            "a broker reported a generation ahead of the assignment",
        );
        return Ok(ReportOutcome::FutureGeneration);
    }
    // Behind the assignment: the broker has not caught up with its own
    // leadership, and the replica set it measured may not be this one.
    if shard.generation < assignment.generation {
        return Ok(ReportOutcome::Stale);
    }
    // Another incarnation's log, from a broker whose catalog has not caught
    // up with a recreate. After a restore the new stream can be at the old
    // one's generation, and the old log's longer tail would then refuse
    // every real report as behind it.
    if shard.stream_incarnation != assignment.incarnation {
        tracing::warn!(
            node_id = %node_id,
            reported = shard.stream_incarnation,
            assigned = assignment.incarnation,
            stream = %key.stream,
            shard = key.shard,
            "a broker reported another incarnation of the stream than the assignment's",
        );
        return Ok(ReportOutcome::Stale);
    }

    let advances = advances_move(
        &assignment,
        shard,
        state.placement_wakes.fence_max_lag_records(),
    );
    let mut report = crate::model::ReplicaReport {
        key,
        generation: shard.generation,
        caught_up: shard.caught_up.iter().cloned().collect(),
        drained: shard.drained,
        offsets: shard
            .replica_offsets
            .iter()
            .map(|replica| (replica.node_id.clone(), replica.durable_offset))
            .collect(),
        reported_at_millis: now,
        leader_offset: shard.leader_offset,
        // `since_millis` is the store's to fill in: see `carry_halts`.
        halted: shard
            .halted
            .iter()
            .map(|halt| {
                (
                    halt.node_id.clone(),
                    crate::model::HaltedCopy {
                        reason: halt.reason.clone(),
                        generation: shard.generation,
                        since_millis: now,
                    },
                )
            })
            .collect(),
        counter_offsets: shard
            .replica_counter_offsets
            .iter()
            .map(|replica| (replica.node_id.clone(), replica.durable_offset))
            .collect(),
        stream_incarnation: Some(shard.stream_incarnation),
        by_round: shard.by_round && leader_incarnation.is_some(),
        leader_incarnation: leader_incarnation.filter(|_| shard.by_round),
        leader: Some(node_id.to_string()),
        node_incarnations: node_incarnations(node_id, shard, incarnations)
            .into_iter()
            // Only nodes the assignment names: none of them can be deleted
            // before this report lands at its generation, so no stamp read
            // before a delete outlives the delete's clearing (#2619). The
            // delete refuses on the same `named_nodes`, which covers the
            // successor, joining nodes and learners.
            .filter(|(id, _)| assignment.named_nodes().any(|named| named == id))
            .collect(),
        given_up: shard.given_up,
        // A malformed identity is no evidence either way, so it is left out
        // and the follower is judged as one that sent none.
        follower_storage: shard
            .replica_storage_ids
            .iter()
            .filter(|(_, id)| crate::model::validate_storage_id(id).is_ok())
            .map(|(node, id)| (node.clone(), id.clone()))
            .collect(),
        // Likewise: a malformed one names the member by none.
        inherited_storage: shard
            .inherited_storage_ids
            .iter()
            .filter(|(_, id)| crate::model::validate_storage_id(id).is_ok())
            .map(|(node, id)| (node.clone(), id.clone()))
            .collect(),
        joint_start_acked: shard.joint_start_acked,
        refused: shard.refused.clone(),
        holds_start: shard.holds_start.clone(),
    };
    inherit_from_held(state, &assignment, node_id, &mut report).await?;
    // The store checks leadership again as it writes: the checks above read
    // an assignment a promotion may have replaced since.
    // An elected leader's report readmits nothing: its generation may be one
    // it opened before a copy here was replaced (`record_replica_report_with`).
    let readmits = shard.elected.is_none();
    match state
        .store
        .record_replica_report_with(report, node_id, readmits)
        .await
    {
        Ok(ReportWrite::Stored) => {
            // The next step of a move waits on exactly this report, so
            // placement runs now rather than at its next tick.
            if advances {
                state.placement_wakes.request_pass();
            }
            Ok(ReportOutcome::Accepted)
        }
        Ok(ReportWrite::Stale) => Ok(ReportOutcome::Stale),
        Ok(ReportWrite::NotLeader) => Ok(ReportOutcome::NotLeader),
        // The assignment went between the read above and the write: the
        // shard is nobody's to report on any more.
        Err(StoreError::NotFound(_)) => Ok(ReportOutcome::Unassigned),
        Err(ref err) => Err(api_internal("record replica report", err)),
    }
}

/// Name each member `report` names no identity for, and inherits none for,
/// by the one the shard's previous report named it by.
///
/// Any leader's report gets this, but it matters for one that stood for
/// election: its route names no identities, so it inherits none. A member
/// the reporting leader has not reached yet acknowledged nothing at its
/// generation, so every acknowledgement it gave went to an earlier leader,
/// from the copy that leader's report named or one before it. Identities
/// never repeat, so a copy answering under that identity holds them; one
/// that lost any answers under another and still does not count. Without
/// this the next failover names the member by none and no answer from it
/// counts, which strands a shard whose elected leader crashed.
async fn inherit_from_held(
    state: &AppState,
    assignment: &crate::model::ShardAssignment,
    node_id: &str,
    report: &mut crate::model::ReplicaReport,
) -> Result<(), ApiError> {
    let unnamed: Vec<&String> = assignment
        .nodes()
        .filter(|member| {
            member.as_str() != node_id
                && !report.follower_storage.contains_key(*member)
                && !report.inherited_storage.contains_key(*member)
        })
        .collect();
    if unnamed.is_empty() {
        return Ok(());
    }
    let held = match state.store.get_replica_report(&report.key).await {
        Ok(held) => held,
        Err(ref err) => return Err(api_internal("read replica report", err)),
    };
    // A newer report is one this cannot replace anyway.
    let Some(held) = held.filter(|held| held.generation <= report.generation) else {
        return Ok(());
    };
    for member in unnamed {
        let named = held
            .follower_storage
            .get(member)
            .or_else(|| held.inherited_storage.get(member));
        if let Some(id) = named {
            report.inherited_storage.insert(member.clone(), id.clone());
        }
    }
    Ok(())
}

/// Adopt the reporting broker as the shard's leader if it elected itself
/// above `assignment`'s generation (rule 10 of "Electing without the control
/// plane" in docs/replication-design.md), and answer the assignment the rest
/// of the report is judged against. Only once `replica_election` is
/// finalized, and only on the elected leader's own report at the generation
/// it opened at. An adoption that loses to another write is left to the
/// leader's next report.
async fn adopt_if_elected(
    state: &AppState,
    node_id: &str,
    key: &crate::model::ShardKey,
    shard: &ShardReplicaStatus,
    assignment: crate::model::ShardAssignment,
) -> Result<crate::model::ShardAssignment, ApiError> {
    let Some(elected) = shard.elected.as_ref() else {
        return Ok(assignment);
    };
    // This control plane named another leader at the very generation the
    // reporter was elected at. Ballots let only one of them open there, and
    // the reporter is serving, so the named one never will. Naming the
    // reporter on another set collides too: the record is not the set it
    // opened on. A pending change or joining copy cannot be reissued, so
    // those are left to the next write rather than looked up on every report.
    let collided = shard.generation == assignment.generation
        && (assignment.leader != node_id
            || (assignment.pending_set.is_none()
                && assignment.joining.is_none()
                && !assignment.names_elected_set(&elected.clone().into())));
    if elected.leader != node_id
        || elected.generation != shard.generation
        || (shard.generation <= assignment.generation && !collided)
        || shard.stream_incarnation != assignment.incarnation
    {
        return Ok(assignment);
    }
    let enabled = state
        .store
        .enabled_fleet_features()
        .await
        .map_err(|ref err| api_internal("read fleet features", err))?;
    if !enabled.contains(felix_common::fleet::REPLICA_ELECTION.name()) {
        return Ok(assignment);
    }
    if collided {
        return reissue_past_collision(state, node_id, key, elected, assignment).await;
    }
    match state
        .store
        .adopt_elected_leader(key, assignment.generation, elected.clone().into())
        .await
    {
        Ok(crate::store::AssignmentWrite::Written(written)) => {
            let adopted = written.leader == node_id;
            let named_on_elected_set =
                adopted && written.names_elected_set(&elected.clone().into());
            tracing::info!(
                node_id = %node_id,
                generation = written.generation,
                stream = %key.stream,
                shard = key.shard,
                adopted,
                named_on_elected_set,
                "an elected leader reported; the control plane took its generation",
            );
            // Taken as a generation only (below level 26, or an elected set
            // naming a node the catalog lacks), it now names another leader,
            // or this one on another set, at the elected generation: move past
            // that at once rather than on the next report, so a failover
            // planned meanwhile does not leave the elected set unfenced.
            // Placement wakes only after, so its write cannot win the
            // generation first.
            let result = if !named_on_elected_set && written.generation == elected.generation {
                reissue_past_collision(state, node_id, key, elected, written).await
            } else {
                Ok(written)
            };
            state.placement_wakes.request_pass();
            result
        }
        Ok(_) => Ok(assignment),
        // Below metadata level 21 under Raft, or a set the store refuses:
        // the report is judged as before, against the assignment as it is.
        Err(StoreError::Conflict(reason)) => {
            tracing::debug!(%reason, "an elected leader was not adopted");
            Ok(assignment)
        }
        Err(StoreError::NotFound(_)) => Ok(assignment),
        // A store error is no reason to fail the report: the leader's next
        // one retries, as for a lost CAS.
        Err(err) => {
            tracing::warn!(error = %err, "adopting an elected leader failed");
            Ok(assignment)
        }
    }
}

/// Move a shard whose generation the control plane and an election both
/// claimed to the next one, under the elected leader, so it has a leader that
/// can open: [`ShardAssignment::reissuing`](crate::model::ShardAssignment::reissuing),
/// with the conditional, placement-fenced write placement uses.
///
/// Only the elected leader is named. It opened at the collided generation, so
/// its log holds everything acknowledged up to it, whichever set acknowledged
/// it. Another member fencing only a majority of the control plane's set
/// could miss records the elected leader acknowledged on its own set when the
/// two differ, which is also why a differing elected set is written as the
/// set being left, the control plane's pending from it.
async fn reissue_past_collision(
    state: &AppState,
    node_id: &str,
    key: &crate::model::ShardKey,
    elected: &felix_common::membership::ElectedLeadership,
    assignment: crate::model::ShardAssignment,
) -> Result<crate::model::ShardAssignment, ApiError> {
    // A member deleted from the catalog cannot be named, and a write naming
    // it would fail on every report.
    let mut unknown = std::collections::BTreeSet::new();
    for node in &elected.replicas {
        match state.store.get_node(node).await {
            Ok(_) => {}
            Err(StoreError::NotFound(_)) => {
                unknown.insert(node.as_str());
            }
            Err(err) => {
                tracing::warn!(error = %err, "reading an elected member failed");
                return Ok(assignment);
            }
        }
    }
    let Some(next) = assignment.reissuing(&elected.clone().into(), &|node| !unknown.contains(node))
    else {
        return Ok(assignment);
    };
    let token = match state.store.placement_token().await {
        Ok(token) => token,
        Err(err) => {
            tracing::warn!(error = %err, "reading the placement token failed");
            return Ok(assignment);
        }
    };
    match state
        .store
        .put_shard_assignment_if(next, Some(assignment.generation), token)
        .await
    {
        Ok(crate::store::AssignmentWrite::Written(written)) => {
            tracing::warn!(
                node_id = %node_id,
                named = %assignment.leader,
                collided_at = assignment.generation,
                leader = %written.leader,
                generation = written.generation,
                stream = %key.stream,
                shard = key.shard,
                "an elected leader reported a generation this control plane named another \
                 leader or set at; moved the shard to the next one",
            );
            state.placement_wakes.request_pass();
            Ok(written)
        }
        // Lost to another write, which moved the shard on anyway, or left
        // to the leader's next report.
        Ok(_) => Ok(assignment),
        Err(err) => {
            tracing::warn!(error = %err, "moving a shard past a collided generation failed");
            Ok(assignment)
        }
    }
}

/// The `reason` label a refused shard is counted under.
fn rejection_label(outcome: ReportOutcome) -> &'static str {
    match outcome {
        ReportOutcome::NotLeader => "not_leader",
        ReportOutcome::FutureGeneration => "future_generation",
        ReportOutcome::Stale => "stale",
        ReportOutcome::Unassigned => "unassigned",
        ReportOutcome::Accepted | ReportOutcome::Unknown => "other",
    }
}

/// Whether a report is the one a move in progress is waiting for: a
/// successor close enough lets it fence, a drained leader lets it cut over,
/// a follower copied in close enough lets it be seated, and a destination
/// reported halted lets it be given up.
///
/// Only a hint for when placement runs. The pass judges the report itself,
/// so a wrong answer here costs a pass or some latency, never a decision.
fn advances_move(
    assignment: &crate::model::ShardAssignment,
    report: &felix_common::membership::ShardReplicaStatus,
    fence_max_lag_records: u64,
) -> bool {
    if report.generation != assignment.generation {
        return false;
    }
    let close_enough = |node: &str| {
        report.caught_up.iter().any(|level| level == node)
            || report.leader_offset.is_some_and(|tail| {
                report.replica_offsets.iter().any(|replica| {
                    replica.node_id == node
                        && tail.saturating_sub(replica.durable_offset) <= fence_max_lag_records
                })
            })
    };
    let halted = |node: &str| report.halted.iter().any(|halt| halt.node_id == node);
    if assignment.state == crate::model::ShardState::Draining {
        return report.drained || assignment.successor.as_deref().is_some_and(halted);
    }
    assignment
        .successor
        .iter()
        .chain(assignment.joining.iter())
        .any(|node| close_enough(node) || halted(node))
}

#[cfg(test)]
mod tests;
