//! Every write, built once as a [`MetaCommand`] and sent through a
//! [`Propose`] port. The flags a command carries come from the level the
//! port reports, so a group below a level sends what its older members apply
//! and a standalone store sends the newest form.
use crate::model::{
    AbandonEpochStart, Cache, CacheKey, CachePatchRequest, DeclaredDead, Namespace, NamespaceKey,
    Node, NodeLifecycle, NodePatchRequest, RaftFloorReport, ReformEpochStart, SealReport,
    ShardAssignment, ShardKey, ShardKind, Stream, StreamKey, StreamPatchRequest, Tenant,
};
use crate::store::propose::{
    DeleteFlags, Propose, caches_decide_at, decides_at, drop_unstorable_fence_ids,
    honoured_at_least, require_mount_level, unexpected_shape,
};
use crate::store::raft::command::{MetaCommand, MetaResponse};
use crate::store::raft::{
    ABANDON_EPOCH_LEVEL, AUDIT_LEVEL, DECLARE_DEAD_LEVEL, DELETED_NAMES_LEVEL, FIRST_FORM_LEVEL,
    FORMED_SET_LEVEL, PATCH_FENCE_LEVEL, PLACED_LEVEL, PREVIOUS_GENERATION_LEVEL, RAFT_FLOOR_LEVEL,
    RAFT_LEADER_LEVEL, RAFT_NATIVE_LEVEL, RAFT_TARGET_LEVEL, REFORM_ALONE_LEVEL,
    REFORM_EPOCH_LEVEL, REFORM_RECORD_LEVEL, SHARD_RENEWAL_LEVEL, STORAGE_IDENTITY_LEVEL,
    SWITCH_LEVEL, TARGET_COUNTER_LEVEL, VOUCHED_VOTERS_LEVEL,
};
use crate::store::{AssignmentWrite, StoreError, StoreResult};

pub(crate) async fn create_tenant(port: &dyn Propose, tenant: Tenant) -> StoreResult<Tenant> {
    match port.propose(MetaCommand::CreateTenant { tenant }).await? {
        MetaResponse::Tenant { tenant } => Ok(tenant),
        _ => Err(unexpected_shape("tenant")),
    }
}

pub(crate) async fn delete_tenant(port: &dyn Propose, tenant_id: &str) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteTenant {
            tenant_id: tenant_id.to_string(),
            take_shards: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}

pub(crate) async fn create_namespace(
    port: &dyn Propose,
    namespace: Namespace,
) -> StoreResult<Namespace> {
    match port
        .propose(MetaCommand::CreateNamespace { namespace })
        .await?
    {
        MetaResponse::Namespace { namespace } => Ok(namespace),
        _ => Err(unexpected_shape("namespace")),
    }
}

pub(crate) async fn delete_namespace(port: &dyn Propose, key: &NamespaceKey) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteNamespace {
            key: key.clone(),
            take_shards: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}

pub(crate) async fn create_stream(port: &dyn Propose, mut stream: Stream) -> StoreResult<Stream> {
    let level = port.group_level().await?;
    require_mount_level(level, stream.mount.is_some())?;
    let needs_identity = port.needs_identity(level).await?;
    let incarnations = decides_at(level);
    if incarnations && stream.incarnation == 0 && port.stamps_incarnations() {
        stream.incarnation = crate::model::proposed_incarnation();
    }
    match port
        .propose_at(
            level,
            MetaCommand::CreateStream {
                stream,
                incarnations,
                names: level >= DELETED_NAMES_LEVEL,
                needs_identity,
            },
        )
        .await?
    {
        MetaResponse::Stream { stream } => Ok(stream),
        _ => Err(unexpected_shape("stream")),
    }
}

pub(crate) async fn patch_stream(
    port: &dyn Propose,
    key: &StreamKey,
    patch: StreamPatchRequest,
) -> StoreResult<Stream> {
    // Only where it can matter, so other patches stay at level 0.
    let level = port.group_level().await?;
    require_mount_level(level, patch.mount.is_some())?;
    let fence =
        (patch.consistency.is_some() || patch.durable.is_some()) && level >= PATCH_FENCE_LEVEL;
    match port
        .propose_at(
            level,
            MetaCommand::PatchStream {
                key: key.clone(),
                patch,
                fence,
            },
        )
        .await?
    {
        MetaResponse::Stream { stream } => Ok(stream),
        _ => Err(unexpected_shape("stream")),
    }
}

pub(crate) async fn delete_stream(port: &dyn Propose, key: &StreamKey) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteStream {
            key: key.clone(),
            take_reports: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}

pub(crate) async fn record_stream_stopped(
    port: &dyn Propose,
    node_id: &str,
    kind: ShardKind,
    key: &StreamKey,
    incarnation: u64,
) -> StoreResult<bool> {
    let command = MetaCommand::RecordStreamStopped {
        node_id: node_id.to_string(),
        kind,
        key: key.clone(),
        incarnation,
    };
    match port.propose(command).await? {
        MetaResponse::StreamStopped { fenced } => Ok(fenced),
        _ => Err(unexpected_shape("stream stopped")),
    }
}

pub(crate) async fn create_cache(port: &dyn Propose, mut cache: Cache) -> StoreResult<Cache> {
    let level = port.group_level().await?;
    let needs_identity = port.needs_identity(level).await?;
    let incarnations = caches_decide_at(level, std::slice::from_ref(&cache));
    if incarnations && cache.incarnation == 0 && port.stamps_incarnations() {
        cache.incarnation = crate::model::proposed_incarnation();
    }
    match port
        .propose_at(
            level,
            MetaCommand::CreateCache {
                cache,
                incarnations,
                names: level >= DELETED_NAMES_LEVEL,
                needs_identity,
            },
        )
        .await?
    {
        MetaResponse::Cache { cache } => Ok(cache),
        _ => Err(unexpected_shape("cache")),
    }
}

pub(crate) async fn patch_cache(
    port: &dyn Propose,
    key: &CacheKey,
    patch: CachePatchRequest,
) -> StoreResult<Cache> {
    match port
        .propose(MetaCommand::PatchCache {
            key: key.clone(),
            patch,
        })
        .await?
    {
        MetaResponse::Cache { cache } => Ok(cache),
        _ => Err(unexpected_shape("cache")),
    }
}

pub(crate) async fn delete_cache(port: &dyn Propose, key: &CacheKey) -> StoreResult<()> {
    let level = port.group_level().await?;
    let flags = DeleteFlags::at(level);
    port.propose_at(
        level,
        MetaCommand::DeleteCache {
            key: key.clone(),
            take_reports: flags.take_shards,
            incarnations: flags.incarnations,
            unassign: flags.unassign,
            names: flags.names,
            fence: flags.fence,
        },
    )
    .await
    .map(|_| ())
}

pub(crate) async fn create_resources(
    port: &dyn Propose,
    streams: Vec<Stream>,
    caches: Vec<Cache>,
) -> StoreResult<(Vec<Stream>, Vec<Cache>)> {
    let level = port.group_level().await?;
    require_mount_level(level, streams.iter().any(|s| s.mount.is_some()))?;
    let needs_identity = port.needs_identity(level).await?;
    let incarnations = caches_decide_at(level, &caches);
    let (mut streams, mut caches) = (streams, caches);
    if incarnations && port.stamps_incarnations() {
        for stream in streams.iter_mut().filter(|s| s.incarnation == 0) {
            stream.incarnation = crate::model::proposed_incarnation();
        }
        for cache in caches.iter_mut().filter(|c| c.incarnation == 0) {
            cache.incarnation = crate::model::proposed_incarnation();
        }
    }
    // Before a finalize, everything in the batch is stored at 0, and the
    // answer leaves out what has none.
    let at_zero = |caches: Vec<Cache>| {
        caches
            .into_iter()
            .map(|cache| Cache {
                incarnation: 0,
                ..cache
            })
            .collect::<Vec<_>>()
    };
    match port
        .propose_at(
            level,
            MetaCommand::CreateResources {
                streams: streams.clone(),
                caches: caches.clone(),
                incarnations,
                names: level >= DELETED_NAMES_LEVEL,
                needs_identity,
            },
        )
        .await?
    {
        MetaResponse::Resources { streams, caches } => Ok((streams, caches)),
        MetaResponse::Streams { streams } => Ok((streams, at_zero(caches))),
        MetaResponse::Unit => Ok((
            streams
                .into_iter()
                .map(|stream| Stream {
                    incarnation: 0,
                    ..stream
                })
                .collect(),
            at_zero(caches),
        )),
        _ => Err(unexpected_shape("streams")),
    }
}

pub(crate) async fn register_node_in_fleet(
    port: &dyn Propose,
    mut node: Node,
) -> StoreResult<(Node, std::collections::BTreeSet<String>)> {
    // Stored without it, the node reads as one that sent none, which
    // placement cannot check a report against. Dropped first: the level
    // below is measured with it gone.
    if node.status.storage_id.is_some() && port.group_level().await? < STORAGE_IDENTITY_LEVEL {
        node.status.storage_id = None;
    }
    let command = MetaCommand::RegisterNodeInFleet { node: node.clone() };
    if port.cluster_version().await >= command.version() {
        return match port.propose(command).await? {
            MetaResponse::RegisteredNode { node, fleet } => Ok((node, fleet)),
            _ => Err(unexpected_shape("registered node")),
        };
    }
    if !node.status.features.is_empty() || node.spec.zone.is_some() {
        tracing::info!(
            node_id = %node.node_id,
            "registering without fleet features or zone until every control-plane member supports them",
        );
        node.status.features.clear();
        node.spec.zone = None;
    }
    match port.propose(MetaCommand::RegisterNode { node }).await? {
        MetaResponse::Node { node } => Ok((node, Default::default())),
        _ => Err(unexpected_shape("node")),
    }
}

/// Refuse a command while some member's level is unknown or below `needs`.
async fn require_members_at(port: &dyn Propose, needs: u16) -> StoreResult<()> {
    if port
        .cluster_version_if_known()
        .await
        .is_none_or(|level| level < needs)
    {
        return Err(StoreError::Conflict(format!(
            "a control-plane member is below metadata version {needs}"
        )));
    }
    Ok(())
}

pub(crate) async fn declare_node_dead(
    port: &dyn Propose,
    node_id: &str,
) -> StoreResult<DeclaredDead> {
    require_members_at(port, DECLARE_DEAD_LEVEL).await?;
    match port
        .propose(MetaCommand::DeclareNodeDead {
            node_id: node_id.to_string(),
        })
        .await?
    {
        MetaResponse::DeclaredDead { declared } => Ok(declared),
        _ => Err(unexpected_shape("declared dead")),
    }
}

async fn assignment_of(
    port: &dyn Propose,
    command: MetaCommand,
) -> StoreResult<crate::model::ShardAssignment> {
    match port.propose(command).await? {
        MetaResponse::Assignment { assignment } => Ok(assignment),
        _ => Err(unexpected_shape("assignment")),
    }
}

pub(crate) async fn start_reformed_epoch(
    port: &dyn Propose,
    key: &ShardKey,
    start: ReformEpochStart,
) -> StoreResult<crate::model::ShardAssignment> {
    require_members_at(port, REFORM_EPOCH_LEVEL).await?;
    assignment_of(
        port,
        MetaCommand::StartReformedEpoch {
            key: key.clone(),
            start,
        },
    )
    .await
}

pub(crate) async fn start_alone_epoch(
    port: &dyn Propose,
    key: &ShardKey,
    node_id: &str,
    start: ReformEpochStart,
) -> StoreResult<crate::model::ShardAssignment> {
    require_members_at(port, REFORM_ALONE_LEVEL).await?;
    assignment_of(
        port,
        MetaCommand::StartAloneEpoch {
            key: key.clone(),
            node_id: node_id.to_string(),
            start,
        },
    )
    .await
}

pub(crate) async fn abandon_raft_epoch(
    port: &dyn Propose,
    key: &ShardKey,
    start: AbandonEpochStart,
) -> StoreResult<crate::model::ShardAssignment> {
    require_members_at(port, ABANDON_EPOCH_LEVEL).await?;
    assignment_of(
        port,
        MetaCommand::AbandonRaftEpoch {
            key: key.clone(),
            start,
        },
    )
    .await
}

pub(crate) async fn record_audit(
    port: &dyn Propose,
    entries: Vec<crate::audit::AuditEntry>,
) -> StoreResult<bool> {
    if port
        .cluster_version_if_known()
        .await
        .is_none_or(|level| level < AUDIT_LEVEL)
    {
        return Ok(false);
    }
    match port.propose(MetaCommand::RecordAudit { entries }).await? {
        MetaResponse::Unit => Ok(true),
        _ => Err(unexpected_shape("audit record")),
    }
}

pub(crate) async fn finalize_fleet_feature(
    port: &dyn Propose,
    feature: &str,
) -> StoreResult<std::collections::BTreeSet<String>> {
    let command = MetaCommand::FinalizeFleetFeature {
        feature: feature.to_string(),
        // Set by `settle_for_level`, at the level the entry is gated on.
        hold_unformed: false,
        hold_formed: false,
        keep_counter: false,
    };
    if port.cluster_version().await < command.version() {
        return Err(StoreError::Conflict(
            "cannot finalize a fleet feature until every control-plane member runs a release that supports it"
                .to_string(),
        ));
    }
    match port.propose(command).await? {
        MetaResponse::FleetFeatures { enabled } => Ok(enabled),
        _ => Err(unexpected_shape("fleet features")),
    }
}

pub(crate) async fn patch_node(
    port: &dyn Propose,
    node_id: &str,
    patch: NodePatchRequest,
) -> StoreResult<Node> {
    match port
        .propose(MetaCommand::PatchNode {
            node_id: node_id.to_string(),
            patch,
        })
        .await?
    {
        MetaResponse::Node { node } => Ok(node),
        _ => Err(unexpected_shape("node")),
    }
}

pub(crate) async fn delete_node(port: &dyn Propose, node_id: &str) -> StoreResult<()> {
    // `settle_for_level` adds `forget_reports` once the group can apply it.
    port.propose(MetaCommand::DeleteNode {
        node_id: node_id.to_string(),
        forget_reports: false,
    })
    .await
    .map(|_| ())
}

/// The heartbeat as a log entry. A group with a leader that serves
/// heartbeats answers them without one.
pub(crate) async fn record_node_heartbeat(
    port: &dyn Propose,
    node_id: &str,
    incarnation: u64,
    at_millis: u64,
) -> StoreResult<Node> {
    match port
        .propose(MetaCommand::RecordNodeHeartbeat {
            node_id: node_id.to_string(),
            incarnation,
            at_millis,
        })
        .await?
    {
        MetaResponse::Node { node } => Ok(node),
        _ => Err(unexpected_shape("node")),
    }
}

pub(crate) async fn expire_stale_nodes(
    port: &dyn Propose,
    expiry_before_millis: u64,
) -> StoreResult<Vec<Node>> {
    match port
        .propose(MetaCommand::ExpireStaleNodes {
            expiry_before_millis,
        })
        .await?
    {
        MetaResponse::Nodes { nodes } => Ok(nodes),
        _ => Err(unexpected_shape("nodes")),
    }
}

pub(crate) async fn set_node_lifecycle(
    port: &dyn Propose,
    node_id: &str,
    lifecycle: NodeLifecycle,
) -> StoreResult<Option<Node>> {
    match port
        .propose(MetaCommand::SetNodeLifecycle {
            node_id: node_id.to_string(),
            lifecycle,
        })
        .await?
    {
        MetaResponse::MaybeNode { node } => Ok(node),
        _ => Err(unexpected_shape("node")),
    }
}

pub(crate) async fn put_shard_assignment(
    port: &dyn Propose,
    mut assignment: ShardAssignment,
) -> StoreResult<ShardAssignment> {
    let level = port.group_level().await?;
    drop_unstorable_fence_ids(level, &mut assignment);
    match port
        .propose_at(
            level,
            MetaCommand::PutShardAssignment {
                assignment,
                seq_generation: level >= SHARD_RENEWAL_LEVEL,
                start_placed: level >= PLACED_LEVEL,
                hold_unformed: level >= FIRST_FORM_LEVEL,
                keep_counter: level >= TARGET_COUNTER_LEVEL,
            },
        )
        .await?
    {
        MetaResponse::Assignment { assignment } => Ok(assignment),
        _ => Err(unexpected_shape("assignment")),
    }
}

pub(crate) async fn put_shard_assignment_at_least(
    port: &dyn Propose,
    mut assignment: ShardAssignment,
    expected_generation: Option<u64>,
    fence: u64,
    at_least: u64,
) -> StoreResult<AssignmentWrite> {
    // A pending set is never dropped, unlike the fence ids: without it a
    // cut-over takes the new set at once. Its level refuses the write
    // below 21 instead.
    let level = port.group_level().await?;
    drop_unstorable_fence_ids(level, &mut assignment);
    let joint_fence = at_least > 0 && port.joint_fence().await?;
    let at_least = honoured_at_least(at_least, level, joint_fence);
    match port
        .propose_at(
            level,
            MetaCommand::PutShardAssignmentFenced {
                assignment,
                expected_generation,
                fence,
                seq_generation: level >= SHARD_RENEWAL_LEVEL,
                at_least,
                // Only a floor can skip generations; other writes keep
                // the level they had.
                record_previous: at_least > 0 && level >= PREVIOUS_GENERATION_LEVEL,
                // Only a write that can be a first assignment starts the
                // record; every later write grows it whatever its level,
                // since only a member that applied the start holds one.
                start_placed: expected_generation.is_none() && level >= PLACED_LEVEL,
                hold_unformed: level >= FIRST_FORM_LEVEL,
                keep_counter: level >= TARGET_COUNTER_LEVEL,
            },
        )
        .await?
    {
        MetaResponse::Assignment { assignment } => Ok(AssignmentWrite::Written(assignment)),
        MetaResponse::StaleAssignment { current_generation } => Ok(AssignmentWrite::Stale {
            current: current_generation,
        }),
        MetaResponse::FencedAssignment { token } => Ok(AssignmentWrite::Fenced { token }),
        _ => Err(unexpected_shape("assignment")),
    }
}

/// A switch command, refused below [`SWITCH_LEVEL`] before it reaches the
/// log: a member that could not apply it would keep a hybrid shard where the
/// others hold a sealed or switched one.
async fn propose_switch(port: &dyn Propose, command: MetaCommand) -> StoreResult<AssignmentWrite> {
    debug_assert_eq!(command.version(), SWITCH_LEVEL);
    match port.propose(command).await? {
        MetaResponse::Assignment { assignment } => Ok(AssignmentWrite::Written(assignment)),
        MetaResponse::StaleAssignment { current_generation } => Ok(AssignmentWrite::Stale {
            current: current_generation,
        }),
        _ => Err(unexpected_shape("assignment")),
    }
}

pub(crate) async fn seal_shard(
    port: &dyn Propose,
    key: &ShardKey,
    expected_generation: u64,
) -> StoreResult<AssignmentWrite> {
    propose_switch(
        port,
        MetaCommand::SealShard {
            key: key.clone(),
            expected_generation,
        },
    )
    .await
}

pub(crate) async fn accept_seal_report(
    port: &dyn Propose,
    key: &ShardKey,
    report: SealReport,
    sealer: &str,
) -> StoreResult<AssignmentWrite> {
    propose_switch(
        port,
        MetaCommand::AcceptSealReport {
            key: key.clone(),
            report,
            sealer: sealer.to_string(),
            keep_ordered: false,
        },
    )
    .await
}

pub(crate) async fn give_up_seal(
    port: &dyn Propose,
    key: &ShardKey,
    generation: u64,
    sealer: &str,
) -> StoreResult<AssignmentWrite> {
    propose_switch(
        port,
        MetaCommand::GiveUpSeal {
            key: key.clone(),
            generation,
            sealer: sealer.to_string(),
        },
    )
    .await
}

/// `propose` already refuses the entry below the group's level. This
/// also refuses it while some member's level is unknown, rather than
/// counting it at the join floor. The apply decides the rest against
/// the record it lands on.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn record_raft_copy_id(
    port: &dyn Propose,
    key: &ShardKey,
    node_id: &str,
    node_registered_at_millis: u64,
    node_incarnation: u64,
    copy_id: u64,
    shard_incarnation: Option<u64>,
    group_epoch: Option<u64>,
) -> StoreResult<bool> {
    // Epoch 0 is what an entry without one reports, so a broker that
    // sends it still records against a group below 47.
    let group_epoch = group_epoch.filter(|&epoch| epoch != 0);
    let needs = if group_epoch.is_some() {
        REFORM_RECORD_LEVEL
    } else if shard_incarnation.is_some() {
        RAFT_NATIVE_LEVEL
    } else {
        RAFT_TARGET_LEVEL
    };
    require_members_at(port, needs).await?;
    match port
        .propose(MetaCommand::RecordRaftCopyId {
            key: key.clone(),
            node_id: node_id.to_string(),
            node_registered_at_millis,
            node_incarnation,
            copy_id,
            keep_ordered: false,
            shard_incarnation,
            // Set by `settle_for_level`, at the level the entry is gated on.
            hold_target: false,
            group_epoch,
            keep_seed: false,
        })
        .await?
    {
        MetaResponse::Count { count } => Ok(count > 0),
        _ => Err(unexpected_shape("count")),
    }
}

/// Refused, like a copy id, while any member's level is unknown or
/// below 38. The apply decides each entry against its record.
pub(crate) async fn record_raft_floors(
    port: &dyn Propose,
    node_id: &str,
    floors: Vec<RaftFloorReport>,
) -> StoreResult<u32> {
    if floors.is_empty() {
        return Ok(0);
    }
    let level = port.cluster_version_if_known().await;
    let Some(level) = level.filter(|level| *level >= RAFT_FLOOR_LEVEL) else {
        return Err(StoreError::Conflict(format!(
            "a control-plane member is below metadata version {RAFT_FLOOR_LEVEL}"
        )));
    };
    // A member below the level would refuse the whole entry.
    let mut floors = floors;
    if level < FORMED_SET_LEVEL {
        for floor in &mut floors {
            floor.voters = None;
        }
    }
    match port
        .propose(MetaCommand::RecordRaftFloors {
            node_id: node_id.to_string(),
            floors,
            mark_formed: level >= FIRST_FORM_LEVEL,
            vouched_voters: level >= VOUCHED_VOTERS_LEVEL,
            note_leader: level >= RAFT_LEADER_LEVEL,
        })
        .await?
    {
        MetaResponse::Count { count } => {
            Ok(u32::try_from(count).map_err(|_| unexpected_shape("count"))?)
        }
        _ => Err(unexpected_shape("count")),
    }
}

pub(crate) async fn delete_shard_assignment(port: &dyn Propose, key: &ShardKey) -> StoreResult<()> {
    port.propose(MetaCommand::DeleteShardAssignment { key: key.clone() })
        .await
        .map(|_| ())
}

pub(crate) async fn set_moves_paused(port: &dyn Propose, paused: bool) -> StoreResult<()> {
    match port.propose(MetaCommand::SetMovesPaused { paused }).await? {
        MetaResponse::Unit => Ok(()),
        _ => Err(unexpected_shape("unit")),
    }
}
