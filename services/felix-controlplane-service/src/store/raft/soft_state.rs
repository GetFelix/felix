//! What only the Raft leader keeps: when each broker last heartbeated, and
//! until when the placement lease holder holds it.
//!
//! Neither goes through the log. A heartbeat per broker per interval would be
//! an fsync on a majority for a fact that is stale seconds later, and so would
//! a lease renewal per placement tick. The leader holds both in memory, ages
//! them on its monotonic clock, and puts in the log only what follows from
//! them: a node marked down, the lease changing hands.
//!
//! A new leader starts knowing nothing, and treats that as every broker
//! having heartbeated, and the lease having been renewed, the moment it began
//! judging. Nothing is expired and no lease taken over until a full window
//! has passed under the new leader. That is what makes a leader change safe:
//! a heartbeat the old leader answered was answered only after a quorum
//! confirmed its leadership, so the new term began after it, and the broker's
//! lease ends less than one window after that. It also bounds the wait: a
//! stamp in the log, however far ahead of this leader's clock, does not
//! extend it.
//!
//! The design is in `docs/metadata-raft-design.md` ("Liveness is leader
//! soft state").
use felix_common::random::HashMap;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::model::{Node, NodeLifecycle};
use crate::raft::{LeaderService, NotLeader, RaftHandle};
use crate::store::raft::command::{
    HeartbeatSeen, MetaCommand, MetaError, MetaResponse, MetaResult, NodeIncarnation,
    decode_result, encode_command, encode_result,
};
use crate::store::raft::state_machine::MetadataStateMachine;

/// How long a heartbeat waits for a quorum to confirm this member still
/// leads. Short: a broker retries, and one stuck here holds nothing.
const CONFIRM_WITHIN: Duration = Duration::from_secs(2);

/// How often the leader writes its heartbeat view into the log, for the
/// benefit of node listings on followers. One entry per interval for the
/// whole fleet, rather than one per heartbeat.
const CHECKPOINT_EVERY: Duration = Duration::from_secs(5);

/// A request only the leader answers. Forwarded as JSON by followers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub(crate) enum LeaderRequest {
    Heartbeat {
        node_id: String,
        incarnation: u64,
    },
    ExpireStaleNodes {
        expiry_before_millis: u64,
    },
    AcquirePlacementLease {
        holder: String,
        ttl_millis: u64,
    },
    ReleasePlacementLease {
        holder: String,
    },
    /// Principals' revocation cutoffs, read on the leader so a member that
    /// has not applied a revocation yet does not mint past it. A leader that
    /// predates it fails to read it, and the asker reads its own state.
    RevocationCutoffs {
        tenant_id: String,
        principal_ids: Vec<String>,
        /// Also answer the assertion cutoffs. A leader that predates them
        /// ignores this and leaves them out of its answer.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        assertions: bool,
    },
    /// A refresh token as the leader holds it, read without spending it, so
    /// a refresh does not miss a token this member has not applied yet.
    PeekRefreshToken {
        tenant_id: String,
        token_id: String,
    },
    /// The shard-assignment feed's `next_seq` as the leader holds it, for a
    /// broker that must not take a lagging member's feed as current. A leader
    /// that predates it fails to read it, and the asker answers without one.
    ShardAssignmentHead,
    /// The delete fences as the leader holds them, behind a read-index: a
    /// follower that forwarded a delete may not have applied it yet, and
    /// would read no fence. A leader that predates it fails to read it, and
    /// the asker refuses to answer the delete.
    DeleteFences,
    /// A re-form plan request. Plans are this leader's, for this term. A
    /// leader that predates it fails to read it, and the asker refuses.
    Reform {
        request: crate::store::reform::ReformRequest,
    },
    /// The level the leader settles proposals at, behind a fresh read-index,
    /// for a follower whose own lagging join floor would decide it. A leader
    /// that predates it fails to read it, and the asker uses its own level.
    ProposalLevel,
    /// A broker's periodic storage-usage report and answer fetch. Answered by
    /// the leader from its in-memory usage table, seeded from level-73
    /// checkpoints.
    StorageUsageReport {
        node_id: String,
        request: crate::store::storage_usage::StorageUsageReportRequest,
    },
    /// One tenant's storage usage breakdown, read from the leader's table.
    TenantStorageUsage {
        tenant_id: String,
    },
    /// Force an immediate checkpoint pass of dirty storage usage rows (for
    /// tests and maintenance).
    CheckpointStorageUsageNow,
    /// Verify on the leader's usage table that a new durable stream or cache
    /// requiring `added_min_bytes` fits within the tenant and namespace limits.
    CheckStorageQuotaForCreate {
        tenant_id: String,
        namespace: String,
        added_min_bytes: u64,
    },
}

/// The leader's soft state and the rules for judging by it.
pub(crate) struct SoftState {
    handle: RaftHandle,
    machine: Arc<MetadataStateMachine>,
    /// One judgement at a time: a sweep deciding who is stale and a
    /// heartbeat for one of them must not interleave, or a node could be
    /// expired right after it was told it is alive.
    serial: tokio::sync::Mutex<()>,
    view: Mutex<Option<View>>,
    /// Re-form plans and the term they were made in. A new term starts
    /// with none: a plan is only good while its leader leads.
    reform: Mutex<(u64, Arc<crate::store::reform::ReformPlans>)>,
    /// Leader-side storage usage table for the current term, seeded from the
    /// state machine's checkpointed rows on term change.
    storage_usage: Mutex<Option<crate::store::storage_usage::StorageUsageTable>>,
    /// Serializes multi-batch storage usage checkpoint proposals.
    usage_checkpoint_serial: tokio::sync::Mutex<()>,
    /// This state, for the group port [`Self::group`] builds.
    me: Weak<Self>,
}

/// One term's view. Replaced whenever the term moves, so nothing a previous
/// leadership saw is trusted by the next.
struct View {
    term: u64,
    /// When this member began judging in `term`: the heartbeat every node is
    /// assumed to have sent, and the renewal the lease is assumed to have had.
    since: Instant,
    /// `since` on the wall clock, which is what listings carry.
    since_millis: u64,
    beats: HashMap<String, Beat>,
    /// Nodes (re)registered during this term, and when: a later start for
    /// their silence than `since`.
    registered: HashMap<String, Instant>,
    lease: Option<LeaseView>,
    last_checkpoint: Instant,
}

struct Beat {
    incarnation: u64,
    /// The leader's wall clock, which is what listings and the broker see.
    at_millis: u64,
    /// The same moment on the monotonic clock, which is what expiry uses: a
    /// wall-clock step on the leader must not age every broker at once.
    at: Instant,
    checkpointed: bool,
}

struct LeaseView {
    holder: String,
    expires: Instant,
}

impl SoftState {
    /// Register with the handle as its leader service and with the machine
    /// for node resets.
    pub(crate) fn install(handle: RaftHandle, machine: Arc<MetadataStateMachine>) -> Arc<Self> {
        let state = Arc::new_cyclic(|me| Self {
            handle: handle.clone(),
            machine: Arc::clone(&machine),
            serial: tokio::sync::Mutex::new(()),
            view: Mutex::new(None),
            reform: Mutex::new((0, Default::default())),
            storage_usage: Mutex::new(None),
            usage_checkpoint_serial: tokio::sync::Mutex::new(()),
            me: me.clone(),
        });
        // Weak: the machine outlives nothing it points at.
        let weak: Weak<Self> = Arc::downgrade(&state);
        machine.on_node_reset(Box::new(move |node_id| {
            if let Some(state) = weak.upgrade() {
                state.forget(node_id);
            }
        }));
        let weak_prune: Weak<Self> = Arc::downgrade(&state);
        machine.on_storage_usage_prune(Box::new(move |scope| {
            if let Some(state) = weak_prune.upgrade() {
                state.prune_storage_usage(scope);
            }
        }));
        handle.set_leader_service(Arc::clone(&state) as Arc<dyn LeaderService>);
        state
    }

    /// `node` with the last heartbeat this member saw as leader, if it has
    /// seen a newer one than the log holds. Unchanged on a follower.
    ///
    /// A node that has left and not been heard from this term is taken to
    /// have heartbeated when this member began judging, as expiry takes
    /// every node. Placement waits out a departed node's lease from its
    /// stamp, and the log's copy can be a checkpoint behind a beat the
    /// previous leader granted.
    pub(crate) fn overlay(&self, mut node: Node) -> Node {
        if !self.handle.is_leader() {
            return node;
        }
        let term = self.handle.current_term();
        let view = self.view.lock().expect("soft state lock");
        let view = view.as_ref().filter(|view| view.term == term);
        let beat = view
            .and_then(|view| view.beats.get(&node.node_id))
            .filter(|beat| beat.incarnation >= node.status.incarnation);
        // A stamp ahead of this leader's clock was taken on another clock, or
        // before a step back. Shown as now, never as later.
        let now_millis = crate::clock::now_millis();
        node.status.last_heartbeat_at_millis = node.status.last_heartbeat_at_millis.min(now_millis);
        let heard = match (beat, view) {
            (Some(beat), _) => Some(beat.at_millis),
            (None, _) if node.status.lifecycle != NodeLifecycle::Left => None,
            // Not judging yet in this term: as good as starting now.
            (None, None) => Some(now_millis),
            (None, Some(view)) => Some(view.since_millis),
        };
        if let Some(heard) = heard {
            node.status.last_heartbeat_at_millis = node.status.last_heartbeat_at_millis.max(heard);
        }
        node
    }

    async fn dispatch(&self, request: LeaderRequest) -> Result<MetaResult, NotLeader> {
        let term = self.leading_term()?;
        // Every answer below reads the applied state, so none is given
        // before this term's blank entry has applied.
        self.await_own_blank(term).await?;
        // Judging here ends in `ExpireNodes` and `CheckpointHeartbeats`,
        // which a member at an older level cannot apply. Until every member
        // can, decline it, so the caller keeps heartbeats and expiry on the
        // log as the older build does; mixing the two would
        // expire brokers whose heartbeats only this leader has seen.
        // The lease is judged here at every level: its only write,
        // `TakePlacementLease`, is one every member applies, and the log
        // holds no renewals to judge a take by.
        // The proposal level writes nothing, and a re-form's epoch write
        // checks the level it needs itself.
        let exempt = matches!(
            request,
            LeaderRequest::AcquirePlacementLease { .. }
                | LeaderRequest::ReleasePlacementLease { .. }
                | LeaderRequest::Reform { .. }
                | LeaderRequest::ProposalLevel
                | LeaderRequest::StorageUsageReport { .. }
                | LeaderRequest::TenantStorageUsage { .. }
                | LeaderRequest::CheckpointStorageUsageNow
        );
        let needs = MetaCommand::ExpireNodes { nodes: Vec::new() }.version();
        if !exempt && self.handle.cluster_version().await < needs {
            // A deposed leader's answer would send the caller to the log
            // path: let it ask the new leader instead.
            let mut view = self.view_in(term)?;
            // Whatever was seen before is not carried into the next time
            // this is enabled: that starts a fresh window. The lease is
            // still judged, so its view stays.
            let kept = view
                .take()
                .filter(|view| view.term == term)
                .and_then(|view| view.lease);
            if kept.is_some() {
                view_for(&mut view, term).lease = kept;
            }
            return Ok(Err(MetaError::Unsupported(format!(
                "leader soft state needs every member at metadata version {needs}"
            ))));
        }
        match request {
            LeaderRequest::Heartbeat {
                node_id,
                incarnation,
            } => self.heartbeat(term, &node_id, incarnation).await,
            LeaderRequest::ExpireStaleNodes {
                expiry_before_millis,
            } => self.expire(term, expiry_before_millis).await,
            LeaderRequest::AcquirePlacementLease { holder, ttl_millis } => {
                self.acquire_lease(term, &holder, ttl_millis).await
            }
            LeaderRequest::ReleasePlacementLease { holder } => {
                self.release_lease(term, &holder).await
            }
            LeaderRequest::RevocationCutoffs {
                tenant_id,
                principal_ids,
                assertions,
            } => {
                // Read-index first: a deposed leader may be missing the
                // revocation the asker needs.
                self.confirm_read().await?;
                let store = self.machine.store();
                let read = async {
                    if !assertions {
                        let cutoffs = store
                            .principals_revoked_at(&tenant_id, &principal_ids)
                            .await?;
                        return Ok(MetaResponse::RevokedAt {
                            cutoffs,
                            assertion_cutoffs: None,
                        });
                    }
                    let mut cutoffs = Vec::with_capacity(principal_ids.len());
                    let mut assertion_cutoffs = Vec::with_capacity(principal_ids.len());
                    for principal_id in &principal_ids {
                        let both = store.principal_cutoffs(&tenant_id, principal_id).await?;
                        cutoffs.push(both.tokens);
                        assertion_cutoffs.push(both.assertions);
                    }
                    Ok(MetaResponse::RevokedAt {
                        cutoffs,
                        assertion_cutoffs: Some(assertion_cutoffs),
                    })
                };
                Ok(read
                    .await
                    .map_err(|err: crate::store::StoreError| err.into()))
            }
            LeaderRequest::PeekRefreshToken {
                tenant_id,
                token_id,
            } => {
                self.confirm_read().await?;
                Ok(self
                    .machine
                    .store()
                    .peek_refresh_token(&tenant_id, &token_id)
                    .await
                    .map(|token| MetaResponse::RefreshToken { token })
                    .map_err(Into::into))
            }
            LeaderRequest::Reform { request } => {
                let plans = self.reform_plans(term);
                let reply = crate::store::reform::answer(
                    &plans,
                    self.machine.store(),
                    &self.group()?,
                    request,
                )
                .await;
                // Answered from a term that has ended: let the asker find
                // the leader whose plans these are not.
                self.leading_in(term)?;
                Ok(reply
                    .map(|reply| MetaResponse::Reform { reply })
                    .map_err(Into::into))
            }
            LeaderRequest::ProposalLevel => {
                let (_, level) = self
                    .handle
                    .leader_level(CONFIRM_WITHIN)
                    .await
                    .map_err(|_| NotLeader)?;
                Ok(Ok(MetaResponse::Level { level }))
            }
            LeaderRequest::DeleteFences => {
                self.confirm_read().await?;
                Ok(self
                    .machine
                    .store()
                    .stream_delete_fences()
                    .await
                    .map(|fences| MetaResponse::DeleteFences { fences })
                    .map_err(Into::into))
            }
            LeaderRequest::ShardAssignmentHead => {
                self.confirm_read().await?;
                Ok(self
                    .machine
                    .store()
                    .confirmed_shard_assignment_head()
                    .await
                    .map(|head| MetaResponse::AssignmentHead {
                        next_seq: head.unwrap_or_default(),
                    })
                    .map_err(Into::into))
            }
            LeaderRequest::StorageUsageReport { node_id, request } => {
                self.report_storage_usage(term, &node_id, request).await
            }
            LeaderRequest::TenantStorageUsage { tenant_id } => {
                self.tenant_storage_usage(term, &tenant_id).await
            }
            LeaderRequest::CheckpointStorageUsageNow => {
                self.ensure_storage_usage(term).await?;
                let count = self.maybe_checkpoint_storage_usage(term, true).await;
                Ok(Ok(MetaResponse::Count { count }))
            }
            LeaderRequest::CheckStorageQuotaForCreate {
                tenant_id,
                namespace,
                added_min_bytes,
            } => {
                self.confirm_read().await?;
                self.ensure_storage_usage(term).await?;
                let catalog = self.machine.store().storage_catalog_view().await;
                let check = {
                    let guard = self.storage_usage.lock().expect("soft state lock");
                    self.leading_in(term)?;
                    let table = guard.as_ref().expect("initialized for term");
                    table.check_create_quota(&tenant_id, &namespace, added_min_bytes, &catalog)
                };
                Ok(check.map(|()| MetaResponse::Unit).map_err(Into::into))
            }
        }
    }

    /// Wait until this member has applied the blank entry that opened `term`,
    /// so nothing is judged on state missing what earlier terms committed.
    async fn await_own_blank(&self, term: u64) -> Result<(), NotLeader> {
        if self.handle.await_own_blank(term, CONFIRM_WITHIN).await {
            Ok(())
        } else {
            Err(NotLeader)
        }
    }

    /// A read-index before answering a read, bounded as a heartbeat's is.
    async fn confirm_read(&self) -> Result<(), NotLeader> {
        if self.handle.confirm_leadership_within(CONFIRM_WITHIN).await {
            Ok(())
        } else {
            Err(NotLeader)
        }
    }

    /// Record a heartbeat, then confirm this member still leads before
    /// answering: an answer is a promise the broker builds its lease on.
    async fn heartbeat(
        &self,
        term: u64,
        node_id: &str,
        incarnation: u64,
    ) -> Result<MetaResult, NotLeader> {
        let at_millis = {
            let _serial = self.serial.lock().await;
            let node = match self.machine.store().get_node(node_id).await {
                Ok(node) => node,
                Err(err) => return Ok(Err(err.into())),
            };
            if incarnation < node.status.incarnation {
                return Ok(Err(MetaError::Conflict(format!(
                    "heartbeat for incarnation {incarnation} of {node_id}, which is now at {}",
                    node.status.incarnation
                ))));
            }
            // The answer grants a node that has left no lease, so there is
            // nothing to record; see `overlay`.
            if node.status.lifecycle == NodeLifecycle::Left {
                return Ok(Ok(MetaResponse::Node { node }));
            }
            let now_millis = crate::clock::now_millis();
            let mut guard = self.view_in(term)?;
            let view = view_for(&mut guard, term);
            let beat = view.beats.entry(node_id.to_string()).or_insert(Beat {
                incarnation,
                at_millis: 0,
                at: Instant::now(),
                checkpointed: false,
            });
            if incarnation > beat.incarnation {
                beat.at_millis = 0;
            }
            beat.incarnation = incarnation;
            // Never backwards: two connections' heartbeats can arrive out of
            // order, and a wall-clock step must not rewind what was shown.
            beat.at_millis = beat.at_millis.max(now_millis);
            beat.at = Instant::now();
            beat.checkpointed = false;
            beat.at_millis
        };
        if !self.handle.confirm_leadership_within(CONFIRM_WITHIN).await
            || self.handle.current_term() != term
        {
            return Err(NotLeader);
        }
        Ok(self
            .machine
            .store()
            .get_node(node_id)
            .await
            .map(|mut node| {
                node.status.last_heartbeat_at_millis =
                    node.status.last_heartbeat_at_millis.max(at_millis);
                MetaResponse::Node { node }
            })
            .map_err(Into::into))
    }

    /// Mark down every serving node this leader has not heard from since
    /// `expiry_before_millis`, counting the start of its leadership as a
    /// heartbeat from everyone.
    async fn expire(&self, term: u64, expiry_before_millis: u64) -> Result<MetaResult, NotLeader> {
        let _serial = self.serial.lock().await;
        let nodes = match self.machine.store().list_nodes().await {
            Ok(nodes) => nodes,
            Err(err) => return Ok(Err(err.into())),
        };
        let now_millis = crate::clock::now_millis();
        let now = Instant::now();
        let (stale, checkpoint) = {
            let mut guard = self.view_in(term)?;
            let view = view_for(&mut guard, term);
            // Aged on the monotonic clock, then expressed as the wall-clock
            // time the caller's cutoff is in.
            let seen_at = |age: Duration| now_millis.saturating_sub(age.as_millis() as u64);
            let stale: Vec<NodeIncarnation> = nodes
                .iter()
                .filter(|node| {
                    matches!(
                        node.status.lifecycle,
                        NodeLifecycle::Live | NodeLifecycle::Draining
                    )
                })
                .filter(|node| {
                    let beat = view
                        .beats
                        .get(&node.node_id)
                        .filter(|beat| beat.incarnation >= node.status.incarnation);
                    // Only monotonic ages, never the log's stamp. That stamp
                    // is a checkpoint from before this term, so it adds
                    // nothing unless it is ahead of this leader's clock, and
                    // then waiting it out would keep a dead broker placeable
                    // for as long as the clocks disagree.
                    let heard = match beat {
                        Some(beat) => beat.at,
                        None => view
                            .registered
                            .get(&node.node_id)
                            .copied()
                            .unwrap_or(view.since),
                    };
                    let last = seen_at(now.saturating_duration_since(heard));
                    last < expiry_before_millis
                })
                .map(|node| NodeIncarnation {
                    node_id: node.node_id.clone(),
                    incarnation: node.status.incarnation,
                })
                .collect();
            let checkpoint =
                if now.saturating_duration_since(view.last_checkpoint) >= CHECKPOINT_EVERY {
                    view.last_checkpoint = now;
                    let mut beats: Vec<HeartbeatSeen> = view
                        .beats
                        .iter_mut()
                        .filter(|(_, beat)| !beat.checkpointed)
                        .map(|(node_id, beat)| {
                            beat.checkpointed = true;
                            HeartbeatSeen {
                                node_id: node_id.clone(),
                                incarnation: beat.incarnation,
                                at_millis: beat.at_millis,
                            }
                        })
                        .collect();
                    beats.sort_by(|a, b| a.node_id.cmp(&b.node_id));
                    beats
                } else {
                    Vec::new()
                };
            (stale, checkpoint)
        };

        let expired = if stale.is_empty() {
            Vec::new()
        } else {
            match self
                .propose(term, MetaCommand::ExpireNodes { nodes: stale })
                .await?
            {
                Ok(MetaResponse::Nodes { nodes }) => nodes,
                Ok(_) => return Ok(Err(MetaError::Internal("unexpected expiry answer".into()))),
                Err(err) => return Ok(Err(err)),
            }
        };
        if !checkpoint.is_empty() {
            let written = self
                .propose(
                    term,
                    MetaCommand::CheckpointHeartbeats { beats: checkpoint },
                )
                .await;
            if !matches!(written, Ok(Ok(_))) {
                // Only listings on followers are behind for it; expiry never
                // reads the checkpoint on the leader that wrote it.
                tracing::debug!(?written, "could not checkpoint heartbeats");
            }
        }
        let usage_due = {
            let guard = self.storage_usage.lock().expect("soft state lock");
            guard.as_ref().is_some_and(|table| {
                table.term() == term && table.checkpoint_due(std::time::Instant::now())
            })
        };
        if usage_due {
            let _ = self.maybe_checkpoint_storage_usage(term, false).await;
        }
        Ok(Ok(MetaResponse::Nodes { nodes: expired }))
    }

    async fn ensure_storage_usage(&self, term: u64) -> Result<(), NotLeader> {
        {
            let guard = self.storage_usage.lock().expect("soft state lock");
            if guard.as_ref().is_some_and(|table| table.term() == term) {
                self.leading_in(term)?;
                return Ok(());
            }
        }
        let checkpoints = self.machine.storage_usage_checkpoints().await;
        let mut guard = self.storage_usage.lock().expect("soft state lock");
        self.leading_in(term)?;
        if !guard.as_ref().is_some_and(|table| table.term() == term) {
            *guard = Some(crate::store::storage_usage::StorageUsageTable::new(
                term,
                checkpoints,
            ));
        }
        Ok(())
    }

    async fn report_storage_usage(
        &self,
        term: u64,
        node_id: &str,
        request: crate::store::storage_usage::StorageUsageReportRequest,
    ) -> Result<MetaResult, NotLeader> {
        self.ensure_storage_usage(term).await?;
        let node = match self.machine.store().get_node(node_id).await {
            Ok(node) => node,
            Err(err) => return Ok(Err(err.into())),
        };
        let catalog = self.machine.store().storage_catalog_view().await;
        let (result, checkpoint_due) = {
            let mut guard = self.storage_usage.lock().expect("soft state lock");
            self.leading_in(term)?;
            let table = guard.as_mut().expect("initialized for term");
            let result = table.apply_report(node_id, &node, &catalog, &request);
            let due = result.is_ok() && table.checkpoint_due(std::time::Instant::now());
            (result, due)
        };
        if checkpoint_due {
            let _ = self.maybe_checkpoint_storage_usage(term, false).await;
        }
        self.leading_in(term)?;
        Ok(result
            .map(|response| MetaResponse::StorageUsageReport { response })
            .map_err(Into::into))
    }

    async fn tenant_storage_usage(
        &self,
        term: u64,
        tenant_id: &str,
    ) -> Result<MetaResult, NotLeader> {
        self.confirm_read().await?;
        self.ensure_storage_usage(term).await?;
        match self.machine.store().tenant_exists(tenant_id).await {
            Ok(true) => {}
            Ok(false) => {
                return Ok(Err(
                    crate::store::StoreError::NotFound("tenant".into()).into()
                ));
            }
            Err(err) => return Ok(Err(err.into())),
        }
        let catalog = self.machine.store().storage_catalog_view().await;
        let usage = {
            let guard = self.storage_usage.lock().expect("soft state lock");
            self.leading_in(term)?;
            let table = guard.as_ref().expect("initialized for term");
            table.tenant_usage(tenant_id, &catalog)
        };
        Ok(Ok(MetaResponse::TenantStorageUsage { usage }))
    }

    async fn maybe_checkpoint_storage_usage(&self, term: u64, force: bool) -> u64 {
        if self.handle.cluster_version().await < super::STORAGE_USAGE_CHECKPOINT_LEVEL {
            return 0;
        }
        let _serial = self.usage_checkpoint_serial.lock().await;
        let batches = {
            let mut guard = self.storage_usage.lock().expect("soft state lock");
            if self.leading_in(term).is_err() {
                return 0;
            }
            let Some(table) = guard.as_mut().filter(|table| table.term() == term) else {
                return 0;
            };
            table.collect_checkpoint_batches(std::time::Instant::now(), force)
        };
        let mut written = 0u64;
        for batch in batches {
            match self
                .propose(
                    term,
                    MetaCommand::CheckpointStorageUsage {
                        rows: batch.clone(),
                    },
                )
                .await
            {
                Ok(Ok(_)) => {
                    written += 1;
                    let mut guard = self.storage_usage.lock().expect("soft state lock");
                    if let Some(table) = guard.as_mut().filter(|table| table.term() == term) {
                        table.mark_checkpointed(&batch);
                    }
                }
                other => {
                    tracing::debug!(?other, "could not checkpoint storage usage batch");
                    break;
                }
            }
        }
        written
    }

    fn prune_storage_usage(&self, scope: &crate::store::storage_usage::StorageUsagePrune) {
        let mut guard = self.storage_usage.lock().expect("soft state lock");
        if let Some(table) = guard.as_mut() {
            table.prune(scope);
        }
    }

    /// Take or renew the placement lease. A renewal is soft state; only a
    /// change of holder is written, because only that advances the token.
    async fn acquire_lease(
        &self,
        term: u64,
        holder: &str,
        ttl_millis: u64,
    ) -> Result<MetaResult, NotLeader> {
        let _serial = self.serial.lock().await;
        let store = self.machine.store();
        let recorded = store.placement_holder().await;
        let ttl = Duration::from_millis(ttl_millis);
        let now = Instant::now();
        let current = {
            let mut guard = self.view_in(term)?;
            let view = view_for(&mut guard, term);
            if view.lease.is_none()
                && let Some(recorded) = &recorded
            {
                // A holder this leadership has not seen renew gets a full
                // window from when it started judging, as a broker does.
                view.lease = Some(LeaseView {
                    holder: recorded.clone(),
                    expires: view.since + ttl,
                });
            }
            view.lease
                .as_ref()
                .map(|lease| (lease.holder.clone(), lease.expires))
        };
        match current {
            Some((current, _)) if current == holder && recorded.as_deref() == Some(holder) => {
                self.set_lease(term, holder, now + ttl)?;
                Ok(store
                    .placement_token()
                    .await
                    .map(|token| MetaResponse::PlacementLease {
                        token,
                        taken: false,
                    })
                    .map_err(Into::into))
            }
            Some((_, expires)) if expires > now => Ok(Ok(MetaResponse::NoPlacementLease)),
            _ => {
                let taken = self
                    .propose(
                        term,
                        MetaCommand::TakePlacementLease {
                            holder: holder.to_string(),
                        },
                    )
                    .await?;
                if matches!(taken, Ok(MetaResponse::PlacementLease { .. })) {
                    // Committed, so answered. If the term has moved since,
                    // the next leader judges from the holder in the log.
                    if self.set_lease(term, holder, Instant::now() + ttl).is_err() {
                        tracing::debug!(term, holder, "lease taken as the term moved");
                    }
                }
                Ok(taken)
            }
        }
    }

    /// Let the lease lapse now if `holder` has it. The holder stays named, so
    /// whoever takes it next still advances the token.
    async fn release_lease(&self, term: u64, holder: &str) -> Result<MetaResult, NotLeader> {
        let _serial = self.serial.lock().await;
        let recorded = self.machine.store().placement_holder().await;
        let mut guard = self.view_in(term)?;
        let view = view_for(&mut guard, term);
        let holds = match &view.lease {
            Some(lease) => lease.holder == holder,
            None => recorded.as_deref() == Some(holder),
        };
        if holds {
            view.lease = Some(LeaseView {
                holder: holder.to_string(),
                expires: Instant::now(),
            });
        }
        Ok(Ok(MetaResponse::Unit))
    }

    fn set_lease(&self, term: u64, holder: &str, expires: Instant) -> Result<(), NotLeader> {
        let mut guard = self.view_in(term)?;
        view_for(&mut guard, term).lease = Some(LeaseView {
            holder: holder.to_string(),
            expires,
        });
        Ok(())
    }

    /// Still leading in `term`, the term [`Self::dispatch`] waited out the
    /// blank entry of. A later term has not been through that wait.
    fn leading_in(&self, term: u64) -> Result<(), NotLeader> {
        match self.leading_term()? == term {
            true => Ok(()),
            false => Err(NotLeader),
        }
    }

    fn leading_term(&self) -> Result<u64, NotLeader> {
        let term = self.handle.current_term();
        if self.handle.is_leader() {
            Ok(term)
        } else {
            Err(NotLeader)
        }
    }

    /// This member's group as a write port, for a request that writes as
    /// any client would: through the log, answered once applied. The
    /// machine's own store applies in place and would skip the log.
    fn group(&self) -> Result<crate::store::raft::RaftGroup, NotLeader> {
        Ok(crate::store::raft::RaftGroup {
            handle: self.handle.clone(),
            machine: Arc::clone(&self.machine),
            soft: self.me.upgrade().ok_or(NotLeader)?,
        })
    }

    /// This term's re-form plans, started empty when the term moved.
    fn reform_plans(&self, term: u64) -> Arc<crate::store::reform::ReformPlans> {
        let mut held = self.reform.lock().expect("soft state lock");
        if held.0 != term {
            *held = (term, Default::default());
        }
        Arc::clone(&held.1)
    }

    /// The view for `term`, locked, while this member still leads `term`.
    /// Checked under the lock, so no view of an ended term is written over
    /// a later one, and nothing is judged from it after the term moved:
    /// any handler can reach here after an await.
    fn view_in(&self, term: u64) -> Result<std::sync::MutexGuard<'_, Option<View>>, NotLeader> {
        let guard = self.view.lock().expect("soft state lock");
        self.leading_in(term)?;
        Ok(guard)
    }

    /// Append a decision made in `term`, as leader of `term` only. Never
    /// forwarded: another leader has not seen what this one judged from.
    async fn propose(&self, term: u64, command: MetaCommand) -> Result<MetaResult, NotLeader> {
        match self
            .handle
            .write_as_leader_of(term, encode_command(&command))
            .await
        {
            Ok(Some(bytes)) => Ok(decode_result(&bytes).and_then(|result| result)),
            Ok(None) => Err(NotLeader),
            Err(err) => Ok(Err(MetaError::Internal(format!("{err:#}")))),
        }
    }

    /// A node record was replaced or removed; what was seen of the old one
    /// no longer describes anything.
    fn forget(&self, node_id: Option<&str>) {
        let mut guard = self.view.lock().expect("soft state lock");
        if let Some(view) = guard.as_mut() {
            match node_id {
                Some(node_id) => {
                    view.beats.remove(node_id);
                    view.registered.insert(node_id.to_string(), Instant::now());
                }
                None => {
                    // Every record may have been replaced: judge them all as
                    // if this leadership had just begun.
                    view.beats.clear();
                    view.registered.clear();
                    view.lease = None;
                    view.since = Instant::now();
                    view.since_millis = crate::clock::now_millis();
                }
            }
        }
        let mut usage = self.storage_usage.lock().expect("soft state lock");
        if let Some(table) = usage.as_mut() {
            table.forget_node(node_id);
        }
    }
}

#[async_trait::async_trait]
impl LeaderService for SoftState {
    async fn handle(&self, request: &[u8]) -> Result<Vec<u8>, NotLeader> {
        let result = match serde_json::from_slice::<LeaderRequest>(request) {
            Ok(request) => self.dispatch(request).await?,
            // A request from a newer build: answered, never guessed at.
            Err(err) => Err(MetaError::Unsupported(format!(
                "undecodable leader request: {err}"
            ))),
        };
        Ok(encode_result(&result))
    }
}

/// The view for `term`, started fresh if the one held is from another term.
fn view_for(slot: &mut Option<View>, term: u64) -> &mut View {
    if slot.as_ref().is_none_or(|view| view.term != term) {
        let now = Instant::now();
        *slot = Some(View {
            term,
            since: now,
            since_millis: crate::clock::now_millis(),
            beats: HashMap::default(),
            registered: HashMap::default(),
            lease: None,
            last_checkpoint: now,
        });
    }
    slot.as_mut().expect("just set")
}

#[cfg(test)]
mod tests;
