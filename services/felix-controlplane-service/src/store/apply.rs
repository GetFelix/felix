//! The one apply function: a decoded [`MetaCommand`] against the applied
//! state. The Raft state machine runs it for every committed entry and a
//! standalone store runs it in place of a proposal, so both answer the same.
use crate::store::AssignmentWrite;
use crate::store::memory::{DeadRule, Decide, FleetRule, InMemoryStore, ShardCleanup};
use crate::store::raft::command::{MetaCommand, MetaError, MetaResponse, MetaResult};

/// What applying a command needs from whoever runs it: the join floor that
/// settles the flags an entry may leave unsaid, and the bookkeeping kept
/// beside the state.
#[async_trait::async_trait]
pub(crate) trait ApplyHooks: Send + Sync {
    /// The level every member is known to apply, as [`crate::raft::AppStateMachine::join_floor`].
    fn join_floor(&self) -> u16;
    /// A node record was replaced or removed, or `None` when all were.
    fn node_reset(&self, node_id: Option<&str>);
    fn raise_floor(&self, level: u16);
    /// Work the floor out again from the whole state, after it was replaced.
    async fn recompute_floor(&self);
    /// Whether a replicated group applies this, which decides the engine
    /// only from the group's recorded identity.
    fn in_group(&self) -> bool {
        true
    }
    /// Whether a heartbeat entry moves the stamp of a node that has left.
    /// The log has always applied it that way; a store with no log keeps
    /// the stamp placement waits out.
    fn stamps_left_nodes(&self) -> bool {
        true
    }
    /// What an entry's `incarnations` and `names` flags mean.
    fn decide(&self, incarnations: bool, names: bool) -> Decide {
        decide(incarnations, names)
    }
    /// Persist checkpointed shard storage usage rows in the state machine.
    async fn checkpoint_storage_usage(
        &self,
        _rows: Vec<crate::store::storage_usage::StorageUsageCheckpoint>,
    ) {
    }
    /// Drop checkpointed and live storage usage rows for deleted resources.
    async fn prune_storage_usage(&self, _scope: &crate::store::storage_usage::StorageUsagePrune) {}
}

/// A store with no group applies every command as the newest build does.
pub(crate) struct Standalone;

#[async_trait::async_trait]
impl ApplyHooks for Standalone {
    fn join_floor(&self) -> u16 {
        u16::MAX
    }
    fn node_reset(&self, _: Option<&str>) {}
    fn raise_floor(&self, _: u16) {}
    async fn recompute_floor(&self) {}
    fn in_group(&self) -> bool {
        false
    }
    fn stamps_left_nodes(&self) -> bool {
        false
    }
    /// Incarnations and tombstones are settled here, from the finalizes as
    /// they stand: nothing proposed them.
    fn decide(&self, _: bool, _: bool) -> Decide {
        Decide::Here
    }
}

/// Whether an entry holds an unformed set and marks a group formed
/// (#2794): when it says so, or once the join floor is at the level
/// that knows the hold. The floor only rises and is the same on every
/// member at each entry, so a proposer that counted a down member low
/// cannot lift a hold the group has already relied on.
fn holds_unformed(floor: u16, carried: bool) -> bool {
    carried || floor >= crate::store::raft::FIRST_FORM_LEVEL
}

/// Whether a floor entry takes voters only from a vouched reporter
/// (#2909): carried by the entry, or the join floor is at the level
/// that knows it, so every member decides the same.
fn vouches_voters(floor: u16, carried: bool) -> bool {
    carried || floor >= crate::store::raft::VOUCHED_VOTERS_LEVEL
}

/// Whether a floor entry records its reporter as the group's elected
/// broker: carried by the entry, or the join floor is at the level
/// that knows it.
fn notes_leader(floor: u16, carried: bool) -> bool {
    carried || floor >= crate::store::raft::RAFT_LEADER_LEVEL
}

/// Whether a floor entry keeps the floor of a shard that started on Raft:
/// carried by the entry, or the join floor is at the level that knows it.
fn keeps_native_floor(floor: u16, carried: bool) -> bool {
    carried || floor >= crate::store::raft::RAFT_NATIVE_FLOOR_LEVEL
}

/// Whether a re-form's epoch start writes the epoch's first target: carried
/// by the entry, or the join floor is at the level that knows it.
fn settles_target(floor: u16, carried: bool) -> bool {
    carried || floor >= crate::store::raft::REFORM_TARGET_LEVEL
}

/// The set holds an entry applies: the unformed hold as
/// [`holds_unformed`] decides, and the formed group's hold (#2905)
/// once the join floor is at the level that knows it. The target counter
/// is kept when the entry says so or the floor knows it. Every member
/// reads the same floor at each entry, so all apply the same hold.
fn set_hold(
    floor: u16,
    carried: bool,
    keep_counter: bool,
    joint_top_up: bool,
) -> crate::store::memory::SetHold {
    crate::store::memory::SetHold {
        unformed: holds_unformed(floor, carried),
        formed: floor >= crate::store::raft::FORMED_SET_LEVEL,
        counter: keep_counter || floor >= crate::store::raft::TARGET_COUNTER_LEVEL,
        joint_top_up: joint_top_up || floor >= crate::store::raft::JOINT_TOP_UP_LEVEL,
    }
}

/// Whether a copy id entry keeps its epoch's seed and checks the
/// reported epoch: when it says so, or once the join floor is at the
/// level that knows both, like [`holds_unformed`].
fn keeps_epochs(floor: u16, carried: bool) -> bool {
    carried || floor >= crate::store::raft::REFORM_RECORD_LEVEL
}

/// A create proposed at level 32 is refused until the identity is
/// recorded, so it cannot make the record adopt brokers' data. Only such
/// an entry carries `needs`, so a member below 32 never sees one.
async fn require_identity(store: &InMemoryStore, needs: bool) -> Result<(), MetaError> {
    if needs && store.recorded_identity().await.is_none() {
        return Err(MetaError::IdentityPending(
            crate::store::identity::IdentityPending.to_string(),
        ));
    }
    Ok(())
}

/// Apply one already-decoded command. Public for the determinism
/// harness; the Raft path arrives through [`crate::raft::AppStateMachine::apply`].
pub(crate) async fn apply<H: ApplyHooks + ?Sized>(
    store: &InMemoryStore,
    hooks: &H,
    command: MetaCommand,
) -> MetaResult {
    match command {
        MetaCommand::CreateTenant { tenant } => store
            .apply_create_tenant(tenant)
            .await
            .map(|tenant| MetaResponse::Tenant { tenant })
            .map_err(Into::into),
        MetaCommand::DeleteTenant {
            tenant_id,
            take_shards,
            incarnations,
            unassign,
            names,
            fence,
            fence_memory,
            retire_keys,
        } => {
            store
                .apply_delete_tenant(
                    &tenant_id,
                    cleanup(take_shards, unassign),
                    hooks.decide(incarnations, names),
                    fence,
                    fence_memory,
                    retire_keys,
                )
                .await?;
            let scope = crate::store::storage_usage::StorageUsagePrune::Tenant(tenant_id);
            store.prune_storage_usage(&scope);
            hooks.prune_storage_usage(&scope).await;
            Ok(MetaResponse::Unit)
        }
        MetaCommand::CreateNamespace { namespace } => store
            .apply_create_namespace(namespace)
            .await
            .map(|namespace| MetaResponse::Namespace { namespace })
            .map_err(Into::into),
        MetaCommand::DeleteNamespace {
            key,
            take_shards,
            incarnations,
            unassign,
            names,
            fence,
            fence_memory,
        } => {
            store
                .apply_delete_namespace(
                    &key,
                    cleanup(take_shards, unassign),
                    hooks.decide(incarnations, names),
                    fence,
                    fence_memory,
                )
                .await?;
            let scope = crate::store::storage_usage::StorageUsagePrune::Namespace {
                tenant_id: key.tenant_id,
                namespace: key.namespace,
            };
            store.prune_storage_usage(&scope);
            hooks.prune_storage_usage(&scope).await;
            Ok(MetaResponse::Unit)
        }
        MetaCommand::CreateStream {
            stream,
            incarnations,
            names,
            needs_identity,
        } => {
            require_identity(store, needs_identity).await?;
            store
                .apply_create_stream(stream, hooks.decide(incarnations, names))
                .await
                .map(|stream| MetaResponse::Stream { stream })
                .map_err(Into::into)
        }
        MetaCommand::PatchStream { key, patch, fence } => store
            .apply_patch_stream(&key, patch, fence)
            .await
            .map(|stream| MetaResponse::Stream { stream })
            .map_err(Into::into),
        MetaCommand::DeleteStream {
            key,
            take_reports,
            incarnations,
            unassign,
            names,
            fence,
            fence_memory,
        } => {
            store
                .apply_delete_stream(
                    &key,
                    cleanup(take_reports, unassign),
                    hooks.decide(incarnations, names),
                    fence,
                    fence_memory,
                )
                .await?;
            let scope = crate::store::storage_usage::StorageUsagePrune::Resource {
                tenant_id: key.tenant_id,
                namespace: key.namespace,
                name: key.stream,
                kind: crate::model::ShardKind::Stream,
            };
            store.prune_storage_usage(&scope);
            hooks.prune_storage_usage(&scope).await;
            Ok(MetaResponse::Unit)
        }
        MetaCommand::CreateCache {
            cache,
            incarnations,
            names,
            needs_identity,
        } => {
            require_identity(store, needs_identity).await?;
            store
                .apply_create_cache(cache, hooks.decide(incarnations, names))
                .await
                .map(|cache| MetaResponse::Cache { cache })
                .map_err(Into::into)
        }
        MetaCommand::PatchCache { key, patch } => store
            .apply_patch_cache(&key, patch)
            .await
            .map(|cache| MetaResponse::Cache { cache })
            .map_err(Into::into),
        MetaCommand::DeleteCache {
            key,
            take_reports,
            incarnations,
            unassign,
            names,
            fence,
        } => {
            store
                .apply_delete_cache(
                    &key,
                    cleanup(take_reports, unassign),
                    hooks.decide(incarnations, names),
                    fence,
                )
                .await?;
            let scope = crate::store::storage_usage::StorageUsagePrune::Resource {
                tenant_id: key.tenant_id,
                namespace: key.namespace,
                name: key.cache,
                kind: crate::model::ShardKind::Cache,
            };
            store.prune_storage_usage(&scope);
            hooks.prune_storage_usage(&scope).await;
            Ok(MetaResponse::Unit)
        }
        MetaCommand::RegisterNode { node } => {
            let registered = store
                .apply_register_node(node, FleetRule::Ignore, DeadRule::default())
                .await?;
            hooks.node_reset(Some(&registered.node_id));
            Ok(MetaResponse::Node { node: registered })
        }
        MetaCommand::RegisterNodeInFleet {
            node,
            replaced_storage_id,
            dead_by_storage,
        } => {
            let dead = DeadRule {
                by_storage: dead_by_storage,
                replaced: replaced_storage_id.as_deref(),
            };
            let registered = store
                .apply_register_node(node, FleetRule::Enforce, dead)
                .await?;
            hooks.node_reset(Some(&registered.node_id));
            let fleet = store.enabled_fleet_features().await?;
            Ok(MetaResponse::RegisteredNode {
                node: registered,
                fleet,
            })
        }
        // Each shape only once something in it has an incarnation, which
        // needs every member at the level that decodes it; `Unit` before.
        MetaCommand::CreateResources {
            streams,
            caches,
            incarnations,
            names,
            needs_identity,
        } => {
            require_identity(store, needs_identity).await?;
            store
                .apply_create_resources(streams, caches, hooks.decide(incarnations, names))
                .await
                .map(|(streams, caches)| {
                    if caches.iter().any(|cache| cache.incarnation != 0) {
                        MetaResponse::Resources { streams, caches }
                    } else if streams.iter().any(|stream| stream.incarnation != 0) {
                        MetaResponse::Streams { streams }
                    } else {
                        MetaResponse::Unit
                    }
                })
                .map_err(Into::into)
        }
        MetaCommand::FinalizeFleetFeature { feature, .. } => {
            let level = crate::store::raft::state_machine::finalized_level(feature.clone());
            let enabled = store.apply_finalize_fleet_feature(&feature).await?;
            hooks.raise_floor(level);
            Ok(MetaResponse::FleetFeatures { enabled })
        }
        MetaCommand::PatchNode { node_id, patch } => store
            .apply_patch_node(&node_id, patch)
            .await
            .map(|node| MetaResponse::Node { node })
            .map_err(Into::into),
        // `forget_reports` dropped stamps from the replica reports, which
        // went with the hybrid.
        MetaCommand::DeleteNode {
            node_id,
            forget_reports: _,
            needs_dead,
        } => {
            store.apply_delete_node(&node_id, needs_dead).await?;
            hooks.node_reset(Some(&node_id));
            Ok(MetaResponse::Unit)
        }
        MetaCommand::RecordNodeHeartbeat {
            node_id,
            incarnation,
            at_millis,
        } => store
            .apply_node_heartbeat(&node_id, incarnation, at_millis, hooks.stamps_left_nodes())
            .await
            .map(|node| MetaResponse::Node { node })
            .map_err(Into::into),
        MetaCommand::ExpireStaleNodes {
            expiry_before_millis,
        } => store
            .apply_expire_stale_nodes(expiry_before_millis)
            .await
            .map(|nodes| MetaResponse::Nodes { nodes })
            .map_err(Into::into),
        MetaCommand::SetNodeLifecycle { node_id, lifecycle } => store
            .apply_set_node_lifecycle(&node_id, lifecycle)
            .await
            .map(|node| MetaResponse::MaybeNode { node })
            .map_err(Into::into),
        MetaCommand::PutShardAssignment {
            assignment,
            seq_generation,
            start_placed,
            hold_unformed,
            keep_counter,
            joint_top_up,
        } => store
            .apply_put_shard_assignment(
                assignment,
                seq_generation,
                start_placed,
                set_hold(
                    hooks.join_floor(),
                    hold_unformed,
                    keep_counter,
                    joint_top_up,
                ),
            )
            .await
            .map(|assignment| MetaResponse::Assignment { assignment })
            .map_err(Into::into),
        MetaCommand::PutShardAssignmentIf {
            assignment,
            expected_generation,
            seq_generation,
        } => store
            .put_shard_assignment_unfenced_if(
                assignment,
                expected_generation,
                seq_generation,
                set_hold(hooks.join_floor(), false, false, false),
            )
            .await
            .map(assignment_written)
            .map_err(Into::into),
        MetaCommand::PutShardAssignmentFenced {
            assignment,
            expected_generation,
            fence,
            seq_generation,
            at_least,
            record_previous,
            start_placed,
            hold_unformed,
            keep_counter,
            joint_top_up,
        } => store
            .apply_put_shard_assignment_if(
                assignment,
                expected_generation,
                fence,
                seq_generation,
                at_least,
                record_previous,
                start_placed,
                set_hold(
                    hooks.join_floor(),
                    hold_unformed,
                    keep_counter,
                    joint_top_up,
                ),
            )
            .await
            .map(assignment_written)
            .map_err(Into::into),
        MetaCommand::SealShard {
            key,
            expected_generation,
        } => store
            .apply_seal_shard(&key, expected_generation)
            .await
            .map(assignment_written)
            .map_err(Into::into),
        MetaCommand::AcceptSealReport {
            key,
            report,
            sealer,
            keep_ordered,
        } => store
            .apply_accept_seal_report(&key, report, &sealer, keep_ordered)
            .await
            .map(assignment_written)
            .map_err(Into::into),
        MetaCommand::GiveUpSeal {
            key,
            generation,
            sealer,
        } => store
            .apply_give_up_seal(&key, generation, &sealer)
            .await
            .map(assignment_written)
            .map_err(Into::into),
        MetaCommand::TakePlacementLease { holder } => {
            let lease = store.take_placement_lease(&holder).await;
            Ok(MetaResponse::PlacementLease {
                token: lease.token,
                taken: lease.taken,
            })
        }
        MetaCommand::RecordClusterIdentity {
            group_id,
            shard_engine,
        } => {
            let identity = store
                .apply_record_identity(crate::store::identity::ClusterIdentity {
                    group_id,
                    shard_engine,
                    adopts_existing: store.held_data_catalog().await,
                })
                .await;
            Ok(MetaResponse::ClusterIdentity { identity })
        }
        MetaCommand::RecordRootSequence { node_id, heard } => store
            .record_root_sequence(&node_id, heard)
            .await
            .map(|_| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::RecordAudit { entries } => {
            store.apply_record_audit(entries).await;
            Ok(MetaResponse::Unit)
        }
        MetaCommand::StartReformedEpoch {
            key,
            start,
            settle_target,
        } => store
            .apply_start_reformed_epoch(
                &key,
                &start,
                settles_target(hooks.join_floor(), settle_target),
            )
            .await
            .map(|assignment| MetaResponse::Assignment { assignment })
            .map_err(Into::into),
        MetaCommand::StartAloneEpoch {
            key,
            node_id,
            start,
            settle_target,
        } => store
            .apply_start_alone_epoch(
                &key,
                &node_id,
                &start,
                settles_target(hooks.join_floor(), settle_target),
            )
            .await
            .map(|assignment| MetaResponse::Assignment { assignment })
            .map_err(Into::into),
        MetaCommand::RecordStreamStopped {
            node_id,
            kind,
            key,
            incarnation,
        } => Ok(MetaResponse::StreamStopped {
            fenced: store
                .apply_record_stream_stopped(&node_id, kind, &key, incarnation)
                .await,
        }),
        MetaCommand::AbandonRaftEpoch { key, start } => store
            .apply_abandon_raft_epoch(&key, &start)
            .await
            .map(|assignment| MetaResponse::Assignment { assignment })
            .map_err(Into::into),
        MetaCommand::DeclareNodeDead { node_id, unstored } => store
            .apply_declare_node_dead(&node_id, unstored)
            .await
            .map(|declared| MetaResponse::DeclaredDead { declared })
            .map_err(Into::into),
        MetaCommand::RecordRaftFloors {
            node_id,
            floors,
            mark_formed,
            vouched_voters,
            note_leader,
            native_floor,
        } => Ok(MetaResponse::Count {
            count: u64::from(
                store
                    .apply_record_raft_floors(
                        &node_id,
                        &floors,
                        crate::store::memory::FloorRules {
                            mark_formed: holds_unformed(hooks.join_floor(), mark_formed),
                            vouched_voters: vouches_voters(hooks.join_floor(), vouched_voters),
                            note_leader: notes_leader(hooks.join_floor(), note_leader),
                            native_floor: keeps_native_floor(hooks.join_floor(), native_floor),
                        },
                    )
                    .await,
            ),
        }),
        MetaCommand::RecordRaftCopyId {
            key,
            node_id,
            node_registered_at_millis,
            node_incarnation,
            copy_id,
            keep_ordered,
            shard_incarnation,
            hold_target: _,
            group_epoch,
            keep_seed,
            if_unreported,
            joint_top_up,
        } => {
            let hold = set_hold(hooks.join_floor(), false, false, joint_top_up);
            store
                .apply_record_raft_copy_id(
                    &key,
                    &node_id,
                    node_registered_at_millis,
                    node_incarnation,
                    copy_id,
                    keep_ordered,
                    shard_incarnation,
                    hooks.in_group(),
                    hold.formed,
                    group_epoch,
                    keeps_epochs(hooks.join_floor(), keep_seed),
                    if_unreported,
                    hold.joint_top_up,
                )
                .await
                .map(|changed| MetaResponse::Count {
                    count: u64::from(changed),
                })
                .map_err(Into::into)
        }
        MetaCommand::RecordPlacementAck { node_id, heard } => store
            .record_placement_ack(&node_id, heard)
            .await
            .map(|_| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::SetMovesPaused { paused } => store
            .apply_set_moves_paused(paused)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::DeleteShardAssignment { key } => store
            .apply_delete_shard_assignment(&key)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::InsertRefreshToken { token } => store
            .apply_insert_refresh_token(token)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::TakeRefreshToken {
            tenant_id,
            token_id,
            now_secs,
        } => store
            .apply_take_refresh_token(&tenant_id, &token_id, now_secs)
            .await
            .map(|take| MetaResponse::RefreshTokenTake { take })
            .map_err(Into::into),
        MetaCommand::RevokeRefreshFamily {
            tenant_id,
            family_id,
        } => store
            .apply_revoke_refresh_family(&tenant_id, &family_id)
            .await
            .map(|count| MetaResponse::Count { count })
            .map_err(Into::into),
        MetaCommand::RevokeRefreshTokensForPrincipal {
            tenant_id,
            principal_id,
        } => store
            .apply_revoke_refresh_tokens_for_principal(&tenant_id, &principal_id)
            .await
            .map(|count| MetaResponse::Count { count })
            .map_err(Into::into),
        MetaCommand::ChangeAuthAndRevoke {
            tenant_id,
            change,
            revocation,
        } => store
            .apply_change_auth(&tenant_id, change, Some(revocation))
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::RotateRefreshToken {
            tenant_id,
            token_id,
            now_secs,
            next,
        } => store
            .apply_rotate_refresh_token(&tenant_id, &token_id, now_secs, next)
            .await
            .map(|take| MetaResponse::RefreshTokenTake { take })
            .map_err(Into::into),
        MetaCommand::RevokePrincipals {
            tenant_id,
            principal_ids,
            revoked_at,
            assertions,
        } => if assertions {
            store
                .apply_revoke_principals_explicitly(&tenant_id, principal_ids, revoked_at)
                .await
        } else {
            store
                .apply_revoke_principals(&tenant_id, principal_ids, revoked_at)
                .await
        }
        .map(|()| MetaResponse::Unit)
        .map_err(Into::into),
        MetaCommand::PurgeExpiredRefreshTokens { before_secs } => store
            .apply_purge_expired_refresh_tokens(before_secs)
            .await
            .map(|count| MetaResponse::Count { count })
            .map_err(Into::into),
        MetaCommand::ClaimJti {
            issuer,
            jti,
            until,
            now_secs,
        } => Ok(MetaResponse::JtiClaim {
            claim: store.apply_claim_jti(&issuer, &jti, until, now_secs).await,
        }),
        MetaCommand::UpsertIdpIssuer { tenant_id, issuer } => store
            .apply_upsert_idp_issuer(&tenant_id, issuer)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::DeleteIdpIssuer { tenant_id, issuer } => store
            .apply_delete_idp_issuer(&tenant_id, &issuer)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::AddRbacPolicy { tenant_id, policy } => store
            .apply_add_rbac_policy(&tenant_id, policy)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::AddRbacGrouping {
            tenant_id,
            grouping,
        } => store
            .apply_add_rbac_grouping(&tenant_id, grouping)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::RemoveRbacPolicy { tenant_id, policy } => store
            .apply_remove_rbac_policy(&tenant_id, policy)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::RemoveRbacGrouping {
            tenant_id,
            grouping,
        } => store
            .apply_remove_rbac_grouping(&tenant_id, grouping)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::AddTenantEncryptionKey {
            tenant_id,
            key,
            count,
        } => store
            .apply_add_tenant_encryption_key(&tenant_id, key, count)
            .await
            .map(|keys| MetaResponse::EncryptionKeys { keys })
            .map_err(Into::into),
        MetaCommand::StartTenantKeyCounter {} => Ok(MetaResponse::Count {
            count: store.apply_start_tenant_key_counter().await,
        }),
        // Checked here, not only by the proposer: a census or registration
        // committed between the two decides it, and every member sees the
        // same state at this entry.
        MetaCommand::RetireTenantEncryptionKey {
            tenant_id,
            kid,
            at_secs,
        } => store
            .apply_retire_tenant_encryption_key(&tenant_id, &kid, at_secs, hooks.join_floor())
            .await
            .map(|outcome| MetaResponse::KeyRetire { outcome })
            .map_err(Into::into),
        MetaCommand::RecordTenantKeyCensus { node_id, census } => store
            .apply_record_tenant_key_census(&node_id, census)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::ResealTenantEncryptionKey {
            tenant_id,
            kid,
            sealed,
        } => store
            .apply_reseal_tenant_encryption_key(&tenant_id, &kid, sealed)
            .await
            .map(|keys| MetaResponse::EncryptionKeys { keys })
            .map_err(Into::into),
        MetaCommand::StageSigningKey { tenant_id, key } => store
            .apply_stage_signing_key(&tenant_id, key)
            .await
            .map(|keys| MetaResponse::SigningKeys { keys })
            .map_err(Into::into),
        MetaCommand::ActivateSigningKey { tenant_id, kid } => store
            .apply_activate_signing_key(&tenant_id, &kid)
            .await
            .map(|keys| MetaResponse::SigningKeys { keys })
            .map_err(Into::into),
        MetaCommand::RetireSigningKey { tenant_id, kid } => store
            .apply_retire_signing_key(&tenant_id, &kid)
            .await
            .map(|keys| MetaResponse::SigningKeys { keys })
            .map_err(Into::into),
        MetaCommand::SetTenantSigningKeys { tenant_id, keys } => store
            .apply_set_tenant_signing_keys(&tenant_id, keys)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::EnsureSigningKeys {
            tenant_id,
            candidate,
        } => Ok(MetaResponse::SigningKeys {
            keys: crate::store::memory::install_signing_keys_if_absent(
                store, &tenant_id, candidate,
            )
            .await,
        }),
        MetaCommand::SetTenantAuthBootstrapped {
            tenant_id,
            bootstrapped,
        } => store
            .apply_set_tenant_auth_bootstrapped(&tenant_id, bootstrapped)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::SeedRbac {
            tenant_id,
            policies,
            groupings,
        } => store
            .apply_seed_rbac_policies_and_groupings(&tenant_id, policies, groupings)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::BootstrapTenantAuth { tenant_id, seed } => store
            .apply_bootstrap_tenant_auth(&tenant_id, seed)
            .await
            .map(|keys| MetaResponse::SigningKeys { keys })
            .map_err(Into::into),
        MetaCommand::ExpireNodes { nodes } => {
            let expired = store.expire_nodes(&nodes).await;
            Ok(MetaResponse::Nodes { nodes: expired })
        }
        MetaCommand::CheckpointHeartbeats { beats } => {
            for beat in beats {
                // A node deleted or re-registered since the leader saw it
                // answers an error here; that beat is simply moot.
                let _ = store
                    .apply_node_heartbeat(&beat.node_id, beat.incarnation, beat.at_millis, true)
                    .await;
            }
            Ok(MetaResponse::Unit)
        }
        MetaCommand::CheckpointStorageUsage { rows } => {
            hooks.checkpoint_storage_usage(rows).await;
            Ok(MetaResponse::Unit)
        }
        MetaCommand::ImportState {
            state,
            overwrite,
            mark_unplaced,
            raise_incarnation,
            lose_ordered,
            fence_keys,
        } => {
            // A store with any history has consumers whose checkpoints
            // this would silently invalidate; only an operator saying
            // `overwrite` — the restore ceremony — may replace it.
            if !overwrite && !store.is_unused().await {
                return Err(crate::store::raft::command::MetaError::Conflict(
                    "store already holds state; import requires overwrite".to_string(),
                ));
            }
            // A restore from an export is a restore of that group, so it
            // adopts the export's identity. An export with none (taken
            // before one was recorded, or from a memory store) keeps the
            // group's id, and adopts brokers' data if the import brought
            // streams or caches, as an in-place upgrade would.
            let kept = store.recorded_identity().await;
            let mut state = *state;
            state.forget_placed(mark_unplaced);
            if lose_ordered {
                state.lose_ordered();
            }
            if fence_keys {
                // From the store before the import, so every member keeps
                // the same records and raises to the same counter.
                let (nodes, dead, seq) = store.tenant_key_fence().await;
                state.fence_tenant_keys(nodes, dead, seq);
            }
            if raise_incarnation {
                // From the store before the import, so every member raises
                // to the same value. An acknowledgement above it, from
                // brokers that saw a control plane this one did not keep,
                // raises it again when heard (`record_placement_ack`).
                // Refused before anything changes: at the limit there is
                // no incarnation left that no target or delete has used.
                state.placement_incarnation =
                    felix_storage::raft_copy::restored_placement_incarnation(
                        store.placement_incarnation().await?,
                        state.placement_incarnation,
                    )
                    .ok_or_else(|| {
                        crate::store::raft::command::MetaError::Conflict(
                            "the placement incarnation is at its limit; this backup cannot \
                             be restored over this group"
                                .to_string(),
                        )
                    })?;
            }
            // An import replaces what the group holds, never its record
            // of who did what, the import included.
            state.audit = store.audit_log().await;
            store.import_state(state).await?;
            if let Some(identity) = kept {
                let adopts_existing = store.held_data_catalog().await;
                store
                    .apply_record_identity(crate::store::identity::ClusterIdentity {
                        adopts_existing,
                        ..identity
                    })
                    .await;
            }
            let scope = crate::store::storage_usage::StorageUsagePrune::All;
            store.prune_storage_usage(&scope);
            hooks.prune_storage_usage(&scope).await;
            hooks.recompute_floor().await;
            hooks.node_reset(None);
            Ok(MetaResponse::Unit)
        }
        MetaCommand::SetDefaultStorageLimit { bytes } => store
            .apply_set_default_storage_limit(bytes)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::SetTenantStorageLimit { tenant_id, limit } => store
            .apply_set_tenant_storage_limit(&tenant_id, limit)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
        MetaCommand::SetNamespaceStorageLimit {
            tenant_id,
            namespace,
            bytes,
        } => store
            .apply_set_namespace_storage_limit(&tenant_id, &namespace, bytes)
            .await
            .map(|()| MetaResponse::Unit)
            .map_err(Into::into),
    }
}

fn assignment_written(written: AssignmentWrite) -> MetaResponse {
    match written {
        AssignmentWrite::Written(assignment) => MetaResponse::Assignment { assignment },
        AssignmentWrite::Stale { current } => MetaResponse::StaleAssignment {
            current_generation: current,
        },
        AssignmentWrite::Fenced { token } => MetaResponse::FencedAssignment { token },
    }
}

/// What an entry's `incarnations` and `names` flags mean: decided from the
/// entry, or as a member before level 14 (or 18) decides.
fn decide(incarnations: bool, names: bool) -> Decide {
    match (incarnations, names) {
        (_, true) => Decide::Named,
        (true, false) => Decide::Entry,
        (false, false) => Decide::Legacy,
    }
}

/// What a delete entry's flags mean. Without them, the delete applies as a
/// member before metadata level 10 (or 17) applies it, which keeps such a
/// member identical.
fn cleanup(take: bool, unassign: bool) -> ShardCleanup {
    match (take, unassign) {
        (true, true) => ShardCleanup::Unassign,
        (true, false) => ShardCleanup::Full,
        (false, _) => ShardCleanup::Legacy,
    }
}
