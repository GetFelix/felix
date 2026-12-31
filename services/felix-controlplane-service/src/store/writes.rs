//! Every write, built once as a [`MetaCommand`] and sent through a
//! [`Propose`] port. The flags a command carries come from the level the
//! port reports, so a group below a level sends what its older members apply
//! and a standalone store sends the newest form.
use crate::auth::felix_token::{SigningKey, TenantSigningKeys};
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::auth::jti::JtiClaim;
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::auth::refresh_token::{RefreshToken, RefreshTokenTake};
use crate::model::{
    AbandonEpochStart, Cache, CacheKey, CachePatchRequest, DeclaredDead, Namespace, NamespaceKey,
    Node, NodeLifecycle, NodePatchRequest, RaftFloorReport, ReformEpochStart, SealReport,
    ShardAssignment, ShardKey, ShardKind, Stream, StreamKey, StreamPatchRequest, Tenant,
};
use crate::store::propose::{
    DeleteFlags, Propose, caches_decide_at, decides_at, drop_unstorable_fence_ids,
    honoured_at_least, require_mount_level, unexpected_shape,
};
use crate::store::raft::command::{CHAIN_END_LEVEL, MetaCommand, MetaResponse};
use crate::store::raft::{
    ABANDON_EPOCH_LEVEL, ASSERTION_CUTOFF_LEVEL, AUDIT_LEVEL, DECLARE_DEAD_LEVEL,
    DELETED_NAMES_LEVEL, FIRST_FORM_LEVEL, FORMED_SET_LEVEL, JOINT_TOP_UP_LEVEL, PATCH_FENCE_LEVEL,
    PLACED_LEVEL, PREVIOUS_GENERATION_LEVEL, RAFT_EPOCH_OFFSETS_LEVEL, RAFT_FLOOR_LEVEL,
    RAFT_LEADER_LEVEL, RAFT_NATIVE_FLOOR_LEVEL, RAFT_NATIVE_LEVEL, RAFT_OFFSET_FLOOR_LEVEL,
    RAFT_TARGET_LEVEL, REFORM_ALONE_LEVEL, REFORM_EPOCH_LEVEL, REFORM_RECORD_LEVEL,
    REFORM_TARGET_LEVEL, SHARD_RENEWAL_LEVEL, STORAGE_IDENTITY_LEVEL, SWITCH_LEVEL,
    TARGET_COUNTER_LEVEL, VOUCHED_VOTERS_LEVEL,
};
use crate::store::{
    AssignmentWrite, AuthChange, Revocation, StoreError, StoreResult, TenantAuthSeed,
};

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
            fence_memory: flags.fence_memory,
            retire_keys: flags.retire_keys,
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
            fence_memory: flags.fence_memory,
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
    if incarnations && stream.incarnation == 0 && port.in_group() {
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
            fence_memory: flags.fence_memory,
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
    if incarnations && cache.incarnation == 0 && port.in_group() {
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
    if incarnations && port.in_group() {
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
    mut replaced: Option<String>,
) -> StoreResult<(Node, std::collections::BTreeSet<String>)> {
    // Stored without it, the node reads as one that sent none, which
    // placement cannot check a report against. Dropped first: the level
    // below is measured with it gone.
    let level = port.group_level().await?;
    if node.status.storage_id.is_some() && level < STORAGE_IDENTITY_LEVEL {
        node.status.storage_id = None;
    }
    // Below level 67 nothing refuses a dead id by storage alone; the leader
    // drops it too (`settle_for_level`).
    if level < crate::store::raft::TENANT_KEY_REPORTS_LEVEL {
        replaced = None;
    }
    let command = MetaCommand::RegisterNodeInFleet {
        node: node.clone(),
        replaced_storage_id: replaced,
        dead_by_storage: false,
    };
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
        return Err(below_level(needs));
    }
    Ok(())
}

fn below_level(needs: u16) -> StoreError {
    StoreError::Conflict(format!(
        "a control-plane member is below metadata version {needs}"
    ))
}

pub(crate) async fn declare_node_dead(
    port: &dyn Propose,
    node_id: &str,
) -> StoreResult<DeclaredDead> {
    require_members_at(port, DECLARE_DEAD_LEVEL).await?;
    match port
        .propose(MetaCommand::DeclareNodeDead {
            node_id: node_id.to_string(),
            // Set by `settle_for_level` from level 67.
            unstored: false,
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

/// The metadata level a re-form's epoch start is built at, or why it cannot
/// be built. Read once per start: a level that turned unknown between two
/// reads would drop the target or the base's offsets without a word.
pub(crate) async fn epoch_start_level(port: &dyn Propose, needs: u16) -> StoreResult<u16> {
    let Some(level) = port.cluster_version_if_known().await else {
        return Err(StoreError::Conflict(
            "a control-plane member has not answered with its metadata version since this one \
             started, so the re-form's epoch cannot be written; bring every member up, or \
             remove one that is gone, and try again"
                .into(),
        ));
    };
    if level < needs {
        return Err(below_level(needs));
    }
    Ok(level)
}

pub(crate) async fn start_reformed_epoch(
    store: &crate::store::memory::InMemoryStore,
    port: &dyn Propose,
    key: &ShardKey,
    start: ReformEpochStart,
) -> StoreResult<crate::model::ShardAssignment> {
    let level = epoch_start_level(port, REFORM_EPOCH_LEVEL).await?;
    require_target_level_if_due(store, level, key, &start).await?;
    let start = base_offsets_at_level(level, start)?;
    let written = assignment_of(
        port,
        MetaCommand::StartReformedEpoch {
            key: key.clone(),
            start,
            settle_target: level >= REFORM_TARGET_LEVEL,
        },
    )
    .await?;
    warn_target_left(&written);
    Ok(written)
}

pub(crate) async fn start_alone_epoch(
    store: &crate::store::memory::InMemoryStore,
    port: &dyn Propose,
    key: &ShardKey,
    node_id: &str,
    start: ReformEpochStart,
) -> StoreResult<crate::model::ShardAssignment> {
    let level = epoch_start_level(port, REFORM_ALONE_LEVEL).await?;
    require_target_level_if_due(store, level, key, &start).await?;
    let start = base_offsets_at_level(level, start)?;
    let written = assignment_of(
        port,
        MetaCommand::StartAloneEpoch {
            key: key.clone(),
            node_id: node_id.to_string(),
            start,
            settle_target: level >= REFORM_TARGET_LEVEL,
        },
    )
    .await?;
    warn_target_left(&written);
    Ok(written)
}

/// Refuse an epoch write below [`REFORM_TARGET_LEVEL`] when the shard needs a
/// new Raft target, including when the level dropped after an earlier check.
async fn require_target_level_if_due(
    store: &crate::store::memory::InMemoryStore,
    level: u16,
    key: &ShardKey,
    start: &ReformEpochStart,
) -> StoreResult<()> {
    if level >= REFORM_TARGET_LEVEL {
        return Ok(());
    }
    if let Ok(held) = store.get_shard_assignment(key).await
        && held.incarnation == start.incarnation
        && held.group_epoch() == start.expected_epoch
        && held.epoch_target_due(&start.voters)
    {
        return Err(below_level(REFORM_TARGET_LEVEL));
    }
    Ok(())
}

/// Say so when an epoch started with a target that does not name the copies
/// its brokers hold.
fn warn_target_left(written: &crate::model::ShardAssignment) {
    if !written.target_outdated() {
        return;
    }
    tracing::info!(
        shard = ?written.key,
        "a re-formed epoch started before any of its voters reported the copy it starts \
         from; the target is written when one does"
    );
}

/// `start` with its base's offsets left out below the level that keeps
/// them, where a member would refuse the entry. Refuses when `first_offset`
/// differs from `first_index`, because starting at the first index could
/// hand out offsets the base lost or end below the base.
fn base_offsets_at_level(level: u16, start: ReformEpochStart) -> StoreResult<ReformEpochStart> {
    if level < RAFT_EPOCH_OFFSETS_LEVEL {
        if start
            .base
            .first_offset
            .is_some_and(|first_offset| first_offset != start.base.first_index)
        {
            return Err(below_level(RAFT_EPOCH_OFFSETS_LEVEL));
        }
        return Ok(without_base_offsets(start));
    }
    Ok(start)
}

/// `start` as [`start_reformed_epoch`] writes it below the level that keeps
/// a base's offsets.
pub(crate) fn without_base_offsets(mut start: ReformEpochStart) -> ReformEpochStart {
    start.base.first_offset = None;
    start.base.lost_end = None;
    start
}

pub(crate) async fn abandon_raft_epoch(
    port: &dyn Propose,
    key: &ShardKey,
    mut start: AbandonEpochStart,
) -> StoreResult<crate::model::ShardAssignment> {
    require_members_at(port, ABANDON_EPOCH_LEVEL).await?;
    start.offsets = port
        .cluster_version_if_known()
        .await
        .is_some_and(|level| level >= RAFT_EPOCH_OFFSETS_LEVEL);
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
    // `settle_for_level` adds `forget_reports` and `needs_dead` once the
    // group can apply them.
    port.propose(MetaCommand::DeleteNode {
        node_id: node_id.to_string(),
        forget_reports: false,
        needs_dead: false,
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
                joint_top_up: level >= JOINT_TOP_UP_LEVEL,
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
                joint_top_up: level >= JOINT_TOP_UP_LEVEL,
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
            if_unreported: false,
            joint_top_up: false,
        })
        .await?
    {
        MetaResponse::Count { count } => Ok(count > 0),
        _ => Err(unexpected_shape("count")),
    }
}

/// Like [`record_raft_copy_id`], but requires metadata level 71 and refuses
/// when `node_id` already has a recorded copy id on the shard (#3322).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn vouch_raft_copy_id(
    port: &dyn Propose,
    key: &ShardKey,
    node_id: &str,
    node_registered_at_millis: u64,
    node_incarnation: u64,
    copy_id: u64,
    shard_incarnation: Option<u64>,
    group_epoch: Option<u64>,
) -> StoreResult<bool> {
    let group_epoch = group_epoch.filter(|&epoch| epoch != 0);
    require_members_at(port, crate::store::raft::VOUCH_COPY_ID_LEVEL).await?;
    match port
        .propose(MetaCommand::RecordRaftCopyId {
            key: key.clone(),
            node_id: node_id.to_string(),
            node_registered_at_millis,
            node_incarnation,
            copy_id,
            keep_ordered: false,
            shard_incarnation,
            hold_target: false,
            group_epoch,
            keep_seed: false,
            if_unreported: true,
            joint_top_up: false,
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
    if level < RAFT_OFFSET_FLOOR_LEVEL {
        for floor in &mut floors {
            floor.next_offset = None;
        }
    }
    match port
        .propose(MetaCommand::RecordRaftFloors {
            node_id: node_id.to_string(),
            floors,
            mark_formed: level >= FIRST_FORM_LEVEL,
            vouched_voters: level >= VOUCHED_VOTERS_LEVEL,
            note_leader: level >= RAFT_LEADER_LEVEL,
            native_floor: level >= RAFT_NATIVE_FLOOR_LEVEL,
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

async fn unit(port: &dyn Propose, command: MetaCommand) -> StoreResult<()> {
    port.propose(command).await.map(|_| ())
}

pub(crate) async fn upsert_idp_issuer(
    port: &dyn Propose,
    tenant_id: &str,
    issuer: IdpIssuerConfig,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::UpsertIdpIssuer {
            tenant_id: tenant_id.to_string(),
            issuer,
        },
    )
    .await
}

pub(crate) async fn delete_idp_issuer(
    port: &dyn Propose,
    tenant_id: &str,
    issuer: &str,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::DeleteIdpIssuer {
            tenant_id: tenant_id.to_string(),
            issuer: issuer.to_string(),
        },
    )
    .await
}

pub(crate) async fn add_rbac_policy(
    port: &dyn Propose,
    tenant_id: &str,
    policy: PolicyRule,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::AddRbacPolicy {
            tenant_id: tenant_id.to_string(),
            policy,
        },
    )
    .await
}

pub(crate) async fn add_rbac_grouping(
    port: &dyn Propose,
    tenant_id: &str,
    grouping: GroupingRule,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::AddRbacGrouping {
            tenant_id: tenant_id.to_string(),
            grouping,
        },
    )
    .await
}

pub(crate) async fn remove_rbac_policy(
    port: &dyn Propose,
    tenant_id: &str,
    policy: PolicyRule,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::RemoveRbacPolicy {
            tenant_id: tenant_id.to_string(),
            policy,
        },
    )
    .await
}

pub(crate) async fn remove_rbac_grouping(
    port: &dyn Propose,
    tenant_id: &str,
    grouping: GroupingRule,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::RemoveRbacGrouping {
            tenant_id: tenant_id.to_string(),
            grouping,
        },
    )
    .await
}

pub(crate) async fn change_auth(
    port: &dyn Propose,
    tenant_id: &str,
    change: AuthChange,
    revocation: Option<Revocation>,
) -> StoreResult<()> {
    let Some(revocation) = revocation else {
        return match change {
            AuthChange::RemovePolicy(policy) => remove_rbac_policy(port, tenant_id, policy).await,
            AuthChange::RemoveGrouping(grouping) => {
                remove_rbac_grouping(port, tenant_id, grouping).await
            }
            AuthChange::UpsertIssuer(issuer) => upsert_idp_issuer(port, tenant_id, issuer).await,
            AuthChange::DeleteIssuer(issuer) => delete_idp_issuer(port, tenant_id, &issuer).await,
        };
    };
    let command = MetaCommand::ChangeAuthAndRevoke {
        tenant_id: tenant_id.to_string(),
        change,
        revocation,
    };
    if port.cluster_version().await < command.version() {
        // Some member predates the combined entry: the change, then the
        // revocation, as that member's build does.
        let MetaCommand::ChangeAuthAndRevoke {
            change, revocation, ..
        } = command
        else {
            unreachable!("built above")
        };
        Box::pin(change_auth(port, tenant_id, change, None)).await?;
        return match revoke_principals(
            port,
            tenant_id,
            revocation.principal_ids,
            revocation.revoked_at,
        )
        .await
        {
            // Below level 7 nothing can record a revocation; the change
            // stands, as it did before revocations existed.
            Err(StoreError::Conflict(what)) => {
                tracing::warn!(
                    tenant_id,
                    reason = %what,
                    "made an auth change but cannot record its revocation until every \
                     member is upgraded; the sessions it reached keep their rights \
                     until their tokens expire",
                );
                Ok(())
            }
            other => other,
        };
    }
    unit(port, command).await
}

async fn keys_of(port: &dyn Propose, command: MetaCommand) -> StoreResult<TenantSigningKeys> {
    match port.propose(command).await? {
        MetaResponse::SigningKeys { keys } => Ok(keys),
        _ => Err(unexpected_shape("signing keys")),
    }
}

pub(crate) async fn stage_signing_key(
    port: &dyn Propose,
    tenant_id: &str,
    key: SigningKey,
) -> StoreResult<TenantSigningKeys> {
    keys_of(
        port,
        MetaCommand::StageSigningKey {
            tenant_id: tenant_id.to_string(),
            key,
        },
    )
    .await
}

pub(crate) async fn activate_signing_key(
    port: &dyn Propose,
    tenant_id: &str,
    kid: &str,
) -> StoreResult<TenantSigningKeys> {
    keys_of(
        port,
        MetaCommand::ActivateSigningKey {
            tenant_id: tenant_id.to_string(),
            kid: kid.to_string(),
        },
    )
    .await
}

pub(crate) async fn retire_signing_key(
    port: &dyn Propose,
    tenant_id: &str,
    kid: &str,
) -> StoreResult<TenantSigningKeys> {
    keys_of(
        port,
        MetaCommand::RetireSigningKey {
            tenant_id: tenant_id.to_string(),
            kid: kid.to_string(),
        },
    )
    .await
}

pub(crate) async fn set_tenant_signing_keys(
    port: &dyn Propose,
    tenant_id: &str,
    keys: TenantSigningKeys,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::SetTenantSigningKeys {
            tenant_id: tenant_id.to_string(),
            keys,
        },
    )
    .await
}

pub(crate) async fn set_tenant_auth_bootstrapped(
    port: &dyn Propose,
    tenant_id: &str,
    bootstrapped: bool,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::SetTenantAuthBootstrapped {
            tenant_id: tenant_id.to_string(),
            bootstrapped,
        },
    )
    .await
}

/// Install `candidate` for the tenant unless keys are already there; the
/// answer is the keys the tenant ends up with. The candidate is generated
/// before proposing so apply stays deterministic, and one proposed off a
/// stale read cannot clobber keys that committed in between.
pub(crate) async fn ensure_signing_keys(
    port: &dyn Propose,
    tenant_id: &str,
    candidate: TenantSigningKeys,
) -> StoreResult<TenantSigningKeys> {
    keys_of(
        port,
        MetaCommand::EnsureSigningKeys {
            tenant_id: tenant_id.to_string(),
            candidate,
        },
    )
    .await
}

pub(crate) async fn seed_rbac_policies_and_groupings(
    port: &dyn Propose,
    tenant_id: &str,
    policies: Vec<PolicyRule>,
    groupings: Vec<GroupingRule>,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::SeedRbac {
            tenant_id: tenant_id.to_string(),
            policies,
            groupings,
        },
    )
    .await
}

pub(crate) async fn bootstrap_tenant_auth(
    port: &dyn Propose,
    tenant_id: &str,
    seed: TenantAuthSeed,
) -> StoreResult<TenantSigningKeys> {
    keys_of(
        port,
        MetaCommand::BootstrapTenantAuth {
            tenant_id: tenant_id.to_string(),
            seed,
        },
    )
    .await
}

pub(crate) async fn insert_refresh_token(
    port: &dyn Propose,
    mut token: RefreshToken,
) -> StoreResult<()> {
    // Settled at the level the write is gated on, read once: below
    // `CHAIN_END_LEVEL` a new chain is written without its fixed end and
    // slides, as every chain did before, rather than being refused.
    let level = port.group_level().await?;
    if level < CHAIN_END_LEVEL {
        token.chain_expires_at_secs = None;
    }
    port.propose_at(level, MetaCommand::InsertRefreshToken { token })
        .await
        .map(|_| ())
}

pub(crate) async fn take_refresh_token(
    port: &dyn Propose,
    tenant_id: &str,
    token_id: &str,
    now_secs: i64,
) -> StoreResult<RefreshTokenTake> {
    // A write, not a read of the local replica: spending a single-use token
    // has to be agreed on, or each replica would spend it once.
    match port
        .propose(MetaCommand::TakeRefreshToken {
            tenant_id: tenant_id.to_string(),
            token_id: token_id.to_string(),
            now_secs,
        })
        .await?
    {
        MetaResponse::RefreshTokenTake { take } => Ok(take),
        _ => Err(unexpected_shape("refresh token take")),
    }
}

pub(crate) async fn rotate_refresh_token(
    port: &dyn Propose,
    tenant_id: &str,
    token_id: &str,
    now_secs: i64,
    next: RefreshToken,
) -> StoreResult<RefreshTokenTake> {
    // A fixed chain end is never dropped here: the token it replaces was
    // written at `CHAIN_END_LEVEL` or later, and levels never go down. A
    // lower reading is refused by the gate below, not settled.
    let fixed_end = next.chain_expires_at_secs.is_some();
    let level = port.group_level().await?;
    let command = MetaCommand::RotateRefreshToken {
        tenant_id: tenant_id.to_string(),
        token_id: token_id.to_string(),
        now_secs,
        next,
    };
    if level < command.version() && !fixed_end {
        // Some member predates the combined entry: spend, then insert, as
        // that member's build does.
        let MetaCommand::RotateRefreshToken { next, .. } = command else {
            unreachable!("built above")
        };
        let take = take_refresh_token(port, tenant_id, token_id, now_secs).await?;
        if matches!(take, RefreshTokenTake::Taken(_)) {
            insert_refresh_token(port, next).await?;
        }
        return Ok(take);
    }
    match port.propose_at(level, command).await? {
        MetaResponse::RefreshTokenTake { take } => Ok(take),
        _ => Err(unexpected_shape("refresh token take")),
    }
}

async fn count_of(port: &dyn Propose, command: MetaCommand) -> StoreResult<u64> {
    match port.propose(command).await? {
        MetaResponse::Count { count } => Ok(count),
        _ => Err(unexpected_shape("count")),
    }
}

pub(crate) async fn revoke_refresh_family(
    port: &dyn Propose,
    tenant_id: &str,
    family_id: &str,
) -> StoreResult<u64> {
    count_of(
        port,
        MetaCommand::RevokeRefreshFamily {
            tenant_id: tenant_id.to_string(),
            family_id: family_id.to_string(),
        },
    )
    .await
}

pub(crate) async fn revoke_refresh_tokens_for_principal(
    port: &dyn Propose,
    tenant_id: &str,
    principal_id: &str,
) -> StoreResult<u64> {
    count_of(
        port,
        MetaCommand::RevokeRefreshTokensForPrincipal {
            tenant_id: tenant_id.to_string(),
            principal_id: principal_id.to_string(),
        },
    )
    .await
}

pub(crate) async fn purge_expired_refresh_tokens(
    port: &dyn Propose,
    before_secs: i64,
) -> StoreResult<u64> {
    count_of(port, MetaCommand::PurgeExpiredRefreshTokens { before_secs }).await
}

pub(crate) async fn add_tenant_encryption_key(
    port: &dyn Propose,
    tenant_id: &str,
    key: crate::model::TenantEncryptionKey,
) -> StoreResult<crate::model::TenantEncryptionKeys> {
    // Below level 65 the proposal is refused with the upgrade hint. From 67
    // `settle_for_level` sets `count`.
    match port
        .propose(MetaCommand::AddTenantEncryptionKey {
            tenant_id: tenant_id.to_string(),
            key,
            count: false,
        })
        .await?
    {
        MetaResponse::EncryptionKeys { keys } => Ok(keys),
        _ => Err(unexpected_shape("encryption keys")),
    }
}

/// Start the tenant key counter. Refused below level 67.
pub(crate) async fn start_tenant_key_counter(port: &dyn Propose) -> StoreResult<u64> {
    match port.propose(MetaCommand::StartTenantKeyCounter {}).await? {
        MetaResponse::Count { count } => Ok(count),
        _ => Err(unexpected_shape("count")),
    }
}

/// Keep a broker's tenant key census. Refused below level 67.
pub(crate) async fn record_tenant_key_census(
    port: &dyn Propose,
    node_id: &str,
    census: crate::model::TenantKeyCensus,
) -> StoreResult<()> {
    port.propose(MetaCommand::RecordTenantKeyCensus {
        node_id: node_id.to_string(),
        census,
    })
    .await
    .map(|_| ())
}

/// Retire a tenant key version, checked again at apply. Refused below
/// level 68.
pub(crate) async fn retire_tenant_encryption_key(
    port: &dyn Propose,
    tenant_id: &str,
    kid: &str,
    at_secs: i64,
) -> StoreResult<crate::model::RetireOutcome> {
    match port
        .propose(MetaCommand::RetireTenantEncryptionKey {
            tenant_id: tenant_id.to_string(),
            kid: kid.to_string(),
            at_secs,
        })
        .await?
    {
        MetaResponse::KeyRetire { outcome } => Ok(outcome),
        _ => Err(unexpected_shape("key retire")),
    }
}

pub(crate) async fn reseal_tenant_encryption_key(
    port: &dyn Propose,
    tenant_id: &str,
    kid: &str,
    sealed: String,
) -> StoreResult<crate::model::TenantEncryptionKeys> {
    // Below level 66 the proposal is refused with the upgrade hint.
    match port
        .propose(MetaCommand::ResealTenantEncryptionKey {
            tenant_id: tenant_id.to_string(),
            kid: kid.to_string(),
            sealed,
        })
        .await?
    {
        MetaResponse::EncryptionKeys { keys } => Ok(keys),
        _ => Err(unexpected_shape("encryption keys")),
    }
}

pub(crate) async fn claim_jti(
    port: &dyn Propose,
    issuer: &str,
    jti: &str,
    until: i64,
    now_secs: i64,
) -> StoreResult<JtiClaim> {
    // A write decided at apply, never a read of any replica's record: the
    // log orders concurrent claims, and the record outlives restarts and
    // leader changes. Below level 58 the proposal is refused, so the
    // exchange is too.
    match port
        .propose(MetaCommand::ClaimJti {
            issuer: issuer.to_string(),
            jti: jti.to_string(),
            until,
            now_secs,
        })
        .await?
    {
        MetaResponse::JtiClaim { claim } => Ok(claim),
        _ => Err(unexpected_shape("jti claim")),
    }
}

pub(crate) async fn revoke_principals(
    port: &dyn Propose,
    tenant_id: &str,
    principal_ids: Vec<String>,
    revoked_at: i64,
) -> StoreResult<()> {
    unit(
        port,
        MetaCommand::RevokePrincipals {
            tenant_id: tenant_id.to_string(),
            principal_ids,
            revoked_at,
            assertions: false,
        },
    )
    .await
}

pub(crate) async fn revoke_principals_explicitly(
    port: &dyn Propose,
    tenant_id: &str,
    principal_ids: Vec<String>,
    revoked_at: i64,
) -> StoreResult<()> {
    // Below the level a member would drop the assertion cutoff, so the
    // revocation is the one older builds write.
    let assertions = port.group_level().await? >= ASSERTION_CUTOFF_LEVEL;
    unit(
        port,
        MetaCommand::RevokePrincipals {
            tenant_id: tenant_id.to_string(),
            principal_ids,
            revoked_at,
            assertions,
        },
    )
    .await
}
