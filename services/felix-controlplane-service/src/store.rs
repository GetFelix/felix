//! The metadata store: the traits every backend implements, and the types
//! they share.
//!
//! Two backends implement them (`memory` and `raft`) and both
//! run the same contract tests. Callers cannot tell which backend they
//! are talking to, so change ordering, conflicts and not-found must behave
//! the same on each.
pub mod export;
pub mod identity;
pub mod memory;
pub mod raft;
pub mod reform;

#[cfg(test)]
pub(crate) mod contract;

use async_trait::async_trait;
use thiserror::Error;

use crate::auth::felix_token::{SigningKey, TenantSigningKeys};
use crate::auth::idp_registry::IdpIssuerConfig;
use crate::auth::rbac::policy_store::{GroupingRule, PolicyRule};
use crate::auth::refresh_token::{RefreshToken, RefreshTokenTake};
use crate::model::{
    Cache, CacheChange, CacheKey, CachePatchRequest, Namespace, NamespaceChange, NamespaceKey,
    Node, NodeChange, NodePatchRequest, ReplicaReport, ShardAssignment, ShardAssignmentChange,
    ShardKey, Stream, StreamChange, StreamKey, StreamPatchRequest, Tenant, TenantChange,
};

/// Tenants, namespaces, streams, caches, nodes and shard assignments: every
/// operation the API and the background loops need.
#[async_trait]
pub trait ControlPlaneStore: Send + Sync {
    async fn list_tenants(&self) -> StoreResult<Vec<Tenant>>;
    /// Tenants in `tenant_id` order, one page at a time.
    async fn list_tenants_page(&self, page: PageRequest<String>) -> StoreResult<Page<Tenant>>;
    async fn create_tenant(&self, tenant: Tenant) -> StoreResult<Tenant>;
    async fn delete_tenant(&self, tenant_id: &str) -> StoreResult<()>;
    async fn tenant_snapshot(&self) -> StoreResult<Snapshot<Tenant>>;
    async fn tenant_changes(&self, since: u64) -> StoreResult<ChangeSet<TenantChange>>;

    async fn list_namespaces(&self, tenant_id: &str) -> StoreResult<Vec<Namespace>>;
    /// A tenant's namespaces in name order, one page at a time.
    async fn list_namespaces_page(
        &self,
        tenant_id: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Namespace>>;
    async fn create_namespace(&self, namespace: Namespace) -> StoreResult<Namespace>;
    async fn delete_namespace(&self, key: &NamespaceKey) -> StoreResult<()>;
    async fn namespace_snapshot(&self) -> StoreResult<Snapshot<Namespace>>;
    async fn namespace_changes(&self, since: u64) -> StoreResult<ChangeSet<NamespaceChange>>;

    async fn list_streams(&self, tenant_id: &str, namespace: &str) -> StoreResult<Vec<Stream>>;
    /// A namespace's streams in name order, one page at a time.
    async fn list_streams_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Stream>>;
    async fn get_stream(&self, key: &StreamKey) -> StoreResult<Stream>;
    /// The streams among `keys` whose routing is not modulo. A stream that is
    /// missing, or modulo, is left out, which is how every caller reads it.
    ///
    /// The shard-assignment feeds call this per answer, so a store that pays
    /// per query answers it in one.
    async fn stream_routings(
        &self,
        keys: &[StreamKey],
    ) -> StoreResult<felix_common::random::HashMap<StreamKey, crate::model::StreamRouting>> {
        let mut routings = felix_common::random::HashMap::default();
        for key in keys {
            match self.get_stream(key).await {
                Ok(stream) if !stream.routing.is_modulo() => {
                    routings.insert(key.clone(), stream.routing);
                }
                Ok(_) | Err(StoreError::NotFound(_)) => {}
                Err(err) => return Err(err),
            }
        }
        Ok(routings)
    }
    async fn create_stream(&self, stream: Stream) -> StoreResult<Stream>;
    async fn patch_stream(&self, key: &StreamKey, patch: StreamPatchRequest)
    -> StoreResult<Stream>;
    async fn delete_stream(&self, key: &StreamKey) -> StoreResult<()>;
    async fn stream_snapshot(&self) -> StoreResult<Snapshot<Stream>>;
    /// Every stream tombstone. Each records a delete for good, so it may be
    /// read apart from the snapshot it is served with.
    async fn stream_tombstones(&self) -> StoreResult<Vec<crate::model::StreamTombstone>>;
    async fn stream_changes(&self, since: u64) -> StoreResult<ChangeSet<StreamChange>>;
    /// Every stream delete whose deleted incarnation's Raft groups may still
    /// commit, ordered by name. Its name is refused to a create meanwhile.
    async fn stream_delete_fences(&self) -> StoreResult<Vec<crate::model::StreamDeleteFence>>;
    /// Record that `node_id` holds no member of `incarnation` of `key` and
    /// opens none again. Returns whether that incarnation's delete has no
    /// fence left.
    async fn record_stream_stopped(
        &self,
        node_id: &str,
        key: &StreamKey,
        incarnation: u64,
    ) -> StoreResult<bool>;

    async fn list_caches(&self, tenant_id: &str, namespace: &str) -> StoreResult<Vec<Cache>>;
    /// A namespace's caches in name order, one page at a time.
    async fn list_caches_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Cache>>;
    async fn get_cache(&self, key: &CacheKey) -> StoreResult<Cache>;
    async fn create_cache(&self, cache: Cache) -> StoreResult<Cache>;
    async fn patch_cache(&self, key: &CacheKey, patch: CachePatchRequest) -> StoreResult<Cache>;
    async fn delete_cache(&self, key: &CacheKey) -> StoreResult<()>;
    async fn cache_snapshot(&self) -> StoreResult<Snapshot<Cache>>;
    /// Every cache tombstone, as [`Self::stream_tombstones`] for streams.
    async fn cache_tombstones(&self) -> StoreResult<Vec<crate::model::CacheTombstone>>;
    /// Every stream name ever deleted on this store, which a create refuses
    /// before `stream_incarnations` is finalized (#1447). For an export.
    async fn deleted_stream_names(&self) -> StoreResult<Vec<StreamKey>> {
        Ok(Vec::new())
    }
    /// As [`Self::deleted_stream_names`], for caches.
    async fn deleted_cache_names(&self) -> StoreResult<Vec<CacheKey>> {
        Ok(Vec::new())
    }
    async fn cache_changes(&self, since: u64) -> StoreResult<ChangeSet<CacheChange>>;

    /// Create every stream and cache in one write: all of them, or none.
    ///
    /// `NotFound` when an item's namespace does not exist, and `Conflict` when
    /// one already exists or the batch names it twice. Either way nothing is
    /// written. Returns the streams and caches as stored, with the
    /// incarnations the store gave them.
    async fn create_resources(
        &self,
        streams: Vec<Stream>,
        caches: Vec<Cache>,
    ) -> StoreResult<(Vec<Stream>, Vec<Cache>)>;
    /// Whether a stream create may carry a proposed incarnation. Only a Raft
    /// group with a member below the metadata level that stores one answers
    /// no.
    async fn takes_incarnation_proposals(&self) -> bool {
        true
    }
    /// [`Self::takes_incarnation_proposals`], for a cache create.
    async fn takes_cache_incarnation_proposals(&self) -> bool {
        true
    }

    /// Whether [`Self::create_resources`] can be used yet. Only a Raft group
    /// part-way through an upgrade answers no. An error when the level
    /// cannot be read, such as a leader that cannot confirm its term.
    async fn create_resources_ready(&self) -> StoreResult<bool> {
        Ok(true)
    }

    /// Whether every control-plane member runs this build's metadata level.
    /// Only a Raft group with a member that is older, or has not answered,
    /// answers no.
    async fn every_member_current(&self) -> bool {
        true
    }

    /// Answer a re-form plan request where the plans live: on the metadata
    /// Raft leader, or on this store when it is the only member. Writes
    /// nothing.
    async fn reform(&self, request: reform::ReformRequest) -> StoreResult<reform::ReformReply>;

    /// Register a node, or revive the record a restarting node already has.
    ///
    /// `node_id` identifies a broker across restarts, so registering an id that
    /// already exists updates its spec and bumps `incarnation` rather than
    /// conflicting. `registered_at_millis` is preserved from the first
    /// registration; the caller's value is used only for a new node.
    ///
    /// Conflicts when `advertise_addr` belongs to a different node, and when
    /// the node lacks a fleet feature an operator has enabled
    /// ([`crate::cluster::fleet::admit`]); the check is atomic with the write.
    async fn register_node(&self, node: Node) -> StoreResult<Node>;
    /// [`Self::register_node`], answering with the enabled fleet features as
    /// of that registration or later, never earlier.
    ///
    /// The default reads after the write, which is enough wherever a read
    /// sees every committed write; Raft overrides it, because a follower's
    /// copy may not have applied its own registration yet.
    async fn register_node_in_fleet(
        &self,
        node: Node,
    ) -> StoreResult<(Node, std::collections::BTreeSet<String>)> {
        let node = self.register_node(node).await?;
        let enabled = self.enabled_fleet_features().await?;
        Ok((node, enabled))
    }
    /// The features every live or draining node reported
    /// ([`crate::cluster::fleet::supported`]). Supported is not enabled.
    async fn supported_fleet_features(&self) -> StoreResult<std::collections::BTreeSet<String>> {
        Ok(crate::cluster::fleet::supported(&self.list_nodes().await?))
    }
    /// The fleet features an operator has finalized. Only ever grows.
    async fn enabled_fleet_features(&self) -> StoreResult<std::collections::BTreeSet<String>>;
    /// Enable `feature` for the whole fleet, answering with the enabled set
    /// after it. Finalizing an enabled feature again is a no-op.
    ///
    /// Conflicts unless every serving node reported the feature
    /// ([`crate::cluster::fleet::check_finalize`]). The check is serialized
    /// with [`Self::register_node`], so no node lacking the feature registers
    /// between the check and the write.
    async fn finalize_fleet_feature(
        &self,
        feature: &str,
    ) -> StoreResult<std::collections::BTreeSet<String>>;
    /// Declare `node_id`'s data directory dead, under the storage id it is
    /// registered with, and answer with what was recorded. Idempotent.
    ///
    /// The record is kept for good, through a node delete too: the node
    /// registers again only under another storage id, and no registration
    /// without one is taken from it. Conflicts while the node is live or
    /// draining, when it reported no storage id, and on a Raft store below
    /// metadata level 42. See `docs/per-shard-raft.md`, "Declaring a broker
    /// dead".
    async fn declare_node_dead(&self, node_id: &str) -> StoreResult<crate::model::DeclaredDead>;
    /// Every data directory declared dead, in (node, storage id) order.
    async fn declared_dead(&self) -> StoreResult<Vec<crate::model::DeclaredDead>>;
    /// Commit audit entries in order. `false` when the group is below the
    /// metadata level that carries them, and nothing was recorded.
    async fn record_audit(&self, entries: Vec<crate::audit::AuditEntry>) -> StoreResult<bool>;
    /// The committed audit records after `after`, at most `limit`.
    async fn audit_records(&self, after: u64, limit: usize)
    -> StoreResult<crate::audit::AuditPage>;
    /// The nodes whose registered storage id was declared dead, and those
    /// declared dead and since deleted: the dead set a re-form plans with
    /// ([`ShardAssignment::reform_record`]). A node that registered again
    /// under a new storage id is not in it.
    async fn dead_nodes(&self) -> StoreResult<std::collections::BTreeSet<String>> {
        let declared = self.declared_dead().await?;
        let registered: std::collections::HashMap<String, Option<String>> = self
            .list_nodes()
            .await?
            .into_iter()
            .map(|node| (node.node_id, node.status.storage_id))
            .collect();
        Ok(declared
            .into_iter()
            .filter(|dead| match registered.get(&dead.node_id) {
                None => true,
                Some(storage_id) => storage_id.as_ref() == Some(&dead.storage_id),
            })
            .map(|dead| dead.node_id)
            .collect())
    }
    async fn get_node(&self, node_id: &str) -> StoreResult<Node>;
    async fn list_nodes(&self) -> StoreResult<Vec<Node>>;
    /// Nodes in `node_id` order, one page at a time.
    async fn list_nodes_page(&self, page: PageRequest<String>) -> StoreResult<Page<Node>>;
    /// Apply an operator patch. Rejects a lifecycle transition the model
    /// disallows, and never touches heartbeat-derived fields.
    async fn patch_node(&self, node_id: &str, patch: NodePatchRequest) -> StoreResult<Node>;
    /// Remove a node.
    ///
    /// Rejected while the node still leads or replicates a shard. Cascading instead would
    /// delete the only record of where that shard's data lives, turning an
    /// operator's tidy-up into silent data orphaning; refusing forces the shard
    /// to be reassigned first. There is deliberately no foreign key doing this,
    /// because a database-level cascade is exactly the behaviour being avoided.
    async fn delete_node(&self, node_id: &str) -> StoreResult<()>;
    /// Record liveness without emitting a change.
    ///
    /// Heartbeats arrive per node per interval; putting each one in the
    /// changefeed would evict every real membership change from the retention
    /// window. Only a lifecycle move a heartbeat causes is worth publishing,
    /// and that is [`ControlPlaneStore::set_node_lifecycle`].
    ///
    /// `incarnation` is the caller's own, and one older than the stored value
    /// is rejected: it comes from a process the broker has already replaced,
    /// and honouring it would report a dead incarnation as live.
    ///
    /// Never revives. A node the cluster marked `Down` stays down until it
    /// registers again, because a heartbeat proves a process is running, not
    /// that it still owns the identity.
    ///
    /// `at_millis` never moves the stored value backwards, so a delayed
    /// heartbeat is a no-op rather than a regression.
    ///
    /// The stored time may not be the `at_millis` passed in. Under Raft the
    /// leader overwrites it as it accepts the proposal, because the instance
    /// a broker's heartbeat happens to reach is not the one that later judges
    /// it stale. Pass [`ControlPlaneStore::now_millis`] and treat the returned
    /// node as the record of what was stored.
    async fn record_node_heartbeat(
        &self,
        node_id: &str,
        incarnation: u64,
        at_millis: u64,
    ) -> StoreResult<Node>;
    /// The clock that heartbeats are stamped with and expiry is judged against.
    ///
    /// One clock, because the two sides are compared. With several stateless
    /// instances over one database, the instance that records a heartbeat and
    /// the instance that runs the expiry sweep are different processes, so
    /// reading each one's own `SystemTime` makes safety depend on their wall
    /// clocks agreeing to within the margin — a much stronger assumption than
    /// the bound on drift *rate* the design assumes, and one NTP steps break
    /// outright.
    ///
    /// The default is the process clock, which is
    /// correct for a single-process store and for the Raft backend, where
    /// the leader overwrites a proposer's reading before the command enters
    /// the log (`store::raft::command::restamp`) and the sweep that reads it back
    /// runs only on that same leader. Both sides of the comparison are one
    /// process's clock.
    async fn now_millis(&self) -> StoreResult<u64> {
        Ok(crate::clock::now_millis())
    }
    /// Mark every node whose last heartbeat predates `expiry_before_millis` as
    /// down, and return the ones this call moved.
    ///
    /// Safe to run from several control-plane instances at once: each node is
    /// moved by exactly one of them, and only that one publishes the change.
    async fn expire_stale_nodes(&self, expiry_before_millis: u64) -> StoreResult<Vec<Node>>;
    /// Pull every heartbeat stamp later than `now_millis` back to it, and
    /// return how many moved.
    ///
    /// Stamps never move backwards on a heartbeat, so after the store's clock
    /// steps back they sit in the future, and a broker that dies then looks
    /// fresh to [`Self::expire_stale_nodes`] until real time catches up. The
    /// sweep calls this when it sees such a stamp. Lowering a stamp to now
    /// cannot expire anyone early: the broker was last heard no later than
    /// now, and the sweep still waits a full window on its monotonic clock.
    async fn clamp_future_heartbeats(&self, now_millis: u64) -> StoreResult<u64>;
    /// Move a node's lifecycle from an observed signal rather than an operator.
    ///
    /// Unlike [`ControlPlaneStore::patch_node`] this may drive transitions an
    /// operator cannot, because liveness expiry and graceful shutdown are not
    /// admin actions. Returns `Ok(None)` when the node is already there, so a
    /// repeated sweep does not publish a change per pass.
    async fn set_node_lifecycle(
        &self,
        node_id: &str,
        lifecycle: crate::model::NodeLifecycle,
    ) -> StoreResult<Option<Node>>;
    async fn node_snapshot(&self) -> StoreResult<Snapshot<Node>>;
    async fn node_changes(&self, since: u64) -> StoreResult<ChangeSet<NodeChange>>;

    /// Write the assignment for one shard, replacing whatever it had.
    ///
    /// The caller supplies the assignment; the store owns `generation` and
    /// increments it on every write, so a broker reporting against a generation
    /// it read earlier can be told it is stale.
    ///
    /// Rejects a shard outside the stream's shard count, a leader or replica
    /// that is not a registered node, and a state transition the model
    /// disallows. Referential integrity is checked here rather than left to the
    /// database because the node reference deliberately has no foreign key --
    /// see [`ControlPlaneStore::delete_node`].
    async fn put_shard_assignment(
        &self,
        assignment: ShardAssignment,
    ) -> StoreResult<ShardAssignment>;
    /// [`ControlPlaneStore::put_shard_assignment`], but only if the shard is
    /// still at `expected_generation` (`None`: still has no assignment).
    ///
    /// Placement writes through this. Every instance may run it, each deciding
    /// from its own read, and an unconditional write planned from an old read
    /// can undo a newer step -- a fence written after the cut-over it preceded
    /// hands the shard back to a leader missing writes the new one acknowledged.
    ///
    /// A changed shard is [`AssignmentWrite::Stale`], not an error: nothing is
    /// written, and the caller re-plans from a fresh read. It is checked before
    /// the state transition, so a stale write is reported as stale rather than
    /// as a transition the model disallows.
    ///
    /// It is also fenced: it lands only if the placement token is still
    /// `fence`, and landing advances the token by one. A generation guards one
    /// shard, but the move limits are about all of them, and two writers that
    /// each read a free slot would otherwise start moves on two different
    /// shards. The caller reads [`ControlPlaneStore::placement_token`] before
    /// it reads anything it decides from, and a write that finds another
    /// placement write since is [`AssignmentWrite::Fenced`]. Checked before the
    /// generation, under the same lock or log entry as the write.
    async fn put_shard_assignment_if(
        &self,
        assignment: ShardAssignment,
        expected_generation: Option<u64>,
        fence: u64,
    ) -> StoreResult<AssignmentWrite> {
        self.put_shard_assignment_at_least(assignment, expected_generation, fence, 0)
            .await
    }
    /// [`ControlPlaneStore::put_shard_assignment_if`], written at `at_least`
    /// when that is above the next generation. 0 is the next generation.
    ///
    /// Placement names a leader past a newer ballot its own copy holds this
    /// way (`MoveStep::SetUnknown`). [`StoreError::Conflict`] when `at_least`
    /// is more than the election window past the
    /// shard's generation, as for an adoption. Under Raft it needs metadata
    /// level 28 on every member, and below it the write takes the next
    /// generation instead.
    async fn put_shard_assignment_at_least(
        &self,
        assignment: ShardAssignment,
        expected_generation: Option<u64>,
        fence: u64,
        at_least: u64,
    ) -> StoreResult<AssignmentWrite>;
    /// Adopt a leader that elected itself, if the shard is still at
    /// `expected_generation`: [`ShardAssignment::adopting_elected_set`],
    /// written at the generation it gives (the elected one, or the one after
    /// for a leader elected on another set within this one) rather than the
    /// next, so every later write issues above it. Not fenced by the
    /// placement token: it starts no move, and any placement write planned
    /// from an older read is stale.
    ///
    /// [`AssignmentWrite::Stale`] when the shard has moved on, or when the
    /// elected generation is not above `expected_generation`. A write whose
    /// leader is not `elected.leader` recorded the generation only.
    ///
    /// Under Raft it needs metadata level 21 on every member, and is
    /// refused below it. Below level 26 it applies
    /// [`ShardAssignment::adopting`], which takes only the generation of a
    /// leader elected on another set.
    async fn adopt_elected_leader(
        &self,
        key: &ShardKey,
        expected_generation: u64,
        elected: crate::model::ElectedLeader,
    ) -> StoreResult<AssignmentWrite>;
    /// Order the seal that starts a stream shard's switch to Raft, if the
    /// shard is still at `expected_generation`: its leader and set are
    /// named again at the next generation with a seal order
    /// ([`crate::model::ShardSwitch`]). The leader fences as for any
    /// promotion but leaves the shard closed, and reports the seal.
    ///
    /// [`StoreError::Conflict`] when the shard cannot be sealed
    /// ([`ShardAssignment::can_seal`]). Not fenced by the placement token:
    /// it starts no move, and a placement write planned from an older read
    /// is stale. Under Raft it needs metadata level 34 on every member, and
    /// is refused below it.
    async fn seal_shard(
        &self,
        key: &ShardKey,
        expected_generation: u64,
    ) -> StoreResult<AssignmentWrite>;
    /// Record `report` as the shard's switch to Raft: its engine, its base
    /// and its voters, in one write. A compare-and-swap on the seal order:
    /// it lands only while the order of `report.generation` stands at the
    /// shard's generation with no report recorded, so one report wins a
    /// generation and a seal that was given up never switches the shard.
    /// The write keeps the generation, the seal's.
    ///
    /// `sealer` is the node reporting, and is part of the compare: a report
    /// from any node but the one the order names is a
    /// [`StoreError::Conflict`], whatever the caller read before.
    ///
    /// [`AssignmentWrite::Stale`] when the seal no longer stands. The report
    /// already recorded, sent again, is answered as written.
    /// [`StoreError::Conflict`] for a report whose voters cannot be the
    /// shard's ([`crate::model::SealReport::names_voters_of`]). Level 34,
    /// as for [`Self::seal_shard`].
    async fn accept_seal_report(
        &self,
        key: &ShardKey,
        report: crate::model::SealReport,
        sealer: &str,
    ) -> StoreResult<AssignmentWrite>;
    /// Give up the seal standing at `generation`: the shard's leader and
    /// set are named again at the next generation without a seal order,
    /// which opens the hybrid again. The same compare as
    /// [`Self::accept_seal_report`], so a give-up never lands beside a
    /// recorded report. [`AssignmentWrite::Stale`] when no seal stands at
    /// `generation`, [`StoreError::Conflict`] when `sealer` is not the node
    /// the order names. Level 34.
    async fn give_up_seal(
        &self,
        key: &ShardKey,
        generation: u64,
        sealer: &str,
    ) -> StoreResult<AssignmentWrite>;
    async fn get_shard_assignment(&self, key: &ShardKey) -> StoreResult<ShardAssignment>;
    /// The assignment for `key`, read no earlier than every write
    /// acknowledged before the call. [`Self::get_shard_assignment`] on a
    /// Raft member answers from what that member has applied, which can lag.
    async fn confirmed_shard_assignment(&self, key: &ShardKey) -> StoreResult<ConfirmedAssignment>;
    /// [`Self::confirmed_shard_assignment`] for every key, in order, all
    /// read no earlier than every write acknowledged before the call.
    async fn confirmed_shard_assignments(
        &self,
        keys: &[ShardKey],
    ) -> StoreResult<Vec<ConfirmedAssignment>> {
        let mut confirmed = Vec::with_capacity(keys.len());
        for key in keys {
            confirmed.push(self.confirmed_shard_assignment(key).await?);
        }
        Ok(confirmed)
    }
    /// The shard-assignment feed's `next_seq`, read no earlier than every
    /// write acknowledged before the call, so every change committed by then
    /// has a lower seq. `None` from a Raft leader that predates the read.
    async fn confirmed_shard_assignment_head(&self) -> StoreResult<Option<u64>>;
    /// Every assignment, ordered by stream then shard.
    async fn list_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>>;
    /// Assignments ordered by tenant, namespace, kind, name, then shard, one
    /// page at a time; only those `leader` leads when it is set.
    async fn list_shard_assignments_page(
        &self,
        leader: Option<&str>,
        page: PageRequest<ShardKey>,
    ) -> StoreResult<Page<ShardAssignment>>;
    /// Assignments a node currently leads. The question placement asks when a
    /// node fails or is drained.
    async fn list_shard_assignments_for_node(
        &self,
        node_id: &str,
    ) -> StoreResult<Vec<ShardAssignment>>;
    /// Remove one assignment, leaving the shard unowned. Refused with
    /// [`StoreError::Conflict`] for a shard that switched to Raft, which only
    /// deleting its stream removes.
    async fn delete_shard_assignment(&self, key: &ShardKey) -> StoreResult<()>;
    async fn shard_assignment_snapshot(&self) -> StoreResult<Snapshot<ShardAssignment>>;
    /// Each shard's first assignment still in the retained change log, as
    /// `(key, incarnation, generation)`: the assignment written when the
    /// store had none for the shard, at an incarnation above 0. A snapshot
    /// marks an item found here so a broker learning it there knows nothing
    /// came before it, as the `assigned` change tells a watching one. One
    /// evicted from the log is not listed, and its item is not marked.
    async fn first_shard_assignments(&self) -> StoreResult<Vec<(ShardKey, u64, u64)>>;
    /// For each shard, the assignment the retained change log shows right
    /// before its current one: the payload of the change before the one that
    /// wrote it, when both are assignments. A snapshot carries it so a broker
    /// that learns the shard there can tell the set its generation leaves,
    /// as a watching broker tells it from the change it saw before (#2024).
    /// None for a shard whose earlier change was evicted, or was an
    /// unassignment.
    async fn previous_shard_assignments(&self) -> StoreResult<Vec<ShardAssignment>>;
    async fn shard_assignment_changes(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<ShardAssignmentChange>>;
    /// Changes each time a shard assignment change is recorded on this
    /// instance, by any writer: a long-poll on `shard_assignment_changes`
    /// waits on it instead of re-reading. Subscribe before reading, so a
    /// change landing between the read and the wait still wakes it.
    async fn watch_shard_assignment_changes(&self) -> tokio::sync::watch::Receiver<u64>;

    /// Record what a shard's leader reports about its replicas.
    ///
    /// Stored only if `leader` still leads the shard at `report.generation`,
    /// checked atomically with the write: a report judged against an earlier
    /// read could land after a promotion and speak for a deposed leader.
    /// Another leader is [`ReportWrite::NotLeader`]; another generation is
    /// [`ReportWrite::Stale`].
    ///
    /// A report that does not supersede the one held is dropped and answered
    /// [`ReportWrite::Stale`], not an error: an older generation's view is
    /// about a replica set that may no longer exist, and an older report in
    /// the same generation would roll the positions back. The caller must
    /// not treat a stale report as recorded. `NotFound` when the shard has no
    /// assignment -- nobody leads it, so nobody can report on it -- and a
    /// deleted assignment takes its report with it, so a shard that is
    /// removed and recreated does not inherit the old one's promotability.
    ///
    /// Stamp it with [`ControlPlaneStore::now_millis`]: freshness is judged
    /// against that same clock by whichever instance runs placement, which
    /// is the whole reason the report is in the store. Under Raft the leader
    /// overwrites the stamp as it accepts the proposal, as for a heartbeat.
    async fn record_replica_report(
        &self,
        report: ReplicaReport,
        leader: &str,
    ) -> StoreResult<ReportWrite> {
        self.record_replica_report_with(report, leader, true).await
    }
    /// [`Self::record_replica_report`], recording no
    /// [`ShardAssignment::readmitted`](crate::model::ShardAssignment::readmitted)
    /// entry unless `readmits`. A leader that elected itself may have opened
    /// before a copy was replaced, at a generation the control plane later
    /// adopted for a set naming the new copy, so its report is no evidence
    /// the copy holds what the old one acknowledged.
    async fn record_replica_report_with(
        &self,
        report: ReplicaReport,
        leader: &str,
        readmits: bool,
    ) -> StoreResult<ReportWrite>;
    /// Every report held, fresh or not; the reader judges freshness.
    async fn list_replica_reports(&self) -> StoreResult<Vec<ReplicaReport>>;
    /// The report held for `key`, if any.
    async fn get_replica_report(&self, key: &ShardKey) -> StoreResult<Option<ReplicaReport>> {
        Ok(self
            .list_replica_reports()
            .await?
            .into_iter()
            .find(|report| report.key == *key))
    }

    /// Keep what a broker's heartbeat said about the leaders it cannot reach,
    /// replacing what it said before. Stamp it with
    /// [`ControlPlaneStore::now_millis`], which placement judges it against.
    /// Under Raft it is the leader's soft state, as heartbeats are, and a
    /// leader that predates it drops it.
    async fn record_suspicion(&self, suspicion: crate::model::NodeSuspicion) -> StoreResult<()>;
    /// Every suspicion held, fresh or not; the reader judges freshness.
    async fn list_suspicions(&self) -> StoreResult<Vec<crate::model::NodeSuspicion>>;

    /// The highest root sequence `node_id`'s heartbeats carried, under the
    /// storage id they carried it for. `None` when none is held, which the
    /// broker's gate reads as no copy at all, never as a zero.
    async fn root_sequence(
        &self,
        node_id: &str,
    ) -> StoreResult<Option<crate::model::RootSequence>> {
        let _ = node_id;
        Ok(None)
    }
    /// Keep `heard` for `node_id` if it moves what is held
    /// ([`crate::model::RootSequence::moved_by`]). Returns whether it did.
    /// The default keeps nothing, which leaves a broker that cannot vouch
    /// for its root by other means holding its Raft groups.
    async fn record_root_sequence(
        &self,
        node_id: &str,
        heard: crate::model::RootSequence,
    ) -> StoreResult<bool> {
        let _ = (node_id, heard);
        Ok(false)
    }
    /// Every root sequence held, by node, for an export.
    async fn root_sequences(&self) -> StoreResult<Vec<(String, crate::model::RootSequence)>> {
        Ok(Vec::new())
    }

    /// The placement incarnation: 0 until a restore, and raised by every
    /// restore above both the incarnation it replaces and the backup's. See
    /// `docs/per-shard-raft.md`, "The restore incarnation".
    async fn placement_incarnation(&self) -> StoreResult<u64> {
        Ok(0)
    }
    /// Keep `heard` for `node_id` if it moves what is held
    /// ([`crate::model::PlacementAck::moved_by`]). Returns whether it did.
    async fn record_placement_ack(
        &self,
        node_id: &str,
        heard: crate::model::PlacementAck,
    ) -> StoreResult<bool> {
        let _ = (node_id, heard);
        Ok(false)
    }
    /// Every placement acknowledgement held, by node.
    async fn placement_acks(&self) -> StoreResult<Vec<(String, crate::model::PlacementAck)>> {
        Ok(Vec::new())
    }
    /// Whether every broker in `brokers` has acknowledged the current
    /// placement incarnation. A Raft target write, its delivery and a copy
    /// delete go out only while this holds: a broker still on an older
    /// incarnation could take a target or delete issued before the restore
    /// as current. Only an acknowledgement from the process the node record
    /// holds counts, so a broker that registered again (its root perhaps
    /// wiped) is not counted at its predecessor's. A broker with none counts
    /// as 0, which is only enough before the first restore. An
    /// acknowledgement above the incarnation does not count; recording one
    /// raises the incarnation past it. The answer is this store's own copy:
    /// callers act on it only where that copy is current, as on the Raft
    /// leader after a confirmed read.
    async fn placement_acked_by(&self, brokers: &[String]) -> StoreResult<bool> {
        let incarnation = self.placement_incarnation().await?;
        let processes: std::collections::BTreeMap<String, u64> = self
            .list_nodes()
            .await?
            .into_iter()
            .map(|node| (node.node_id, node.status.incarnation))
            .collect();
        let acked = self
            .placement_acks()
            .await?
            .into_iter()
            .filter(|(node, ack)| processes.get(node) == Some(&ack.node_incarnation))
            .map(|(node, ack)| (node, ack.incarnation))
            .collect();
        Ok(felix_storage::raft_copy::all_acked_placement_incarnation(
            incarnation,
            brokers,
            &acked,
        ))
    }

    /// [`Self::placement_acked_by`] over every registered broker, serving or
    /// not. A Raft target goes out on the assignment feed only while this
    /// holds.
    async fn placement_acked_by_all(&self) -> StoreResult<bool> {
        let brokers: Vec<String> = self
            .list_nodes()
            .await?
            .into_iter()
            .map(|node| node.node_id)
            .collect();
        self.placement_acked_by(&brokers).await
    }
    /// Keep `copy_id` as the Raft copy `node_id` holds for the shard at
    /// `key`, and write the shard's next target if that completes or
    /// changes it ([`crate::model::ShardAssignment::raft_target`]). Returns
    /// whether anything changed; the id already held is a no-op.
    ///
    /// `shard_incarnation` is the stream incarnation of the copy's group.
    /// With it a shard that started on Raft takes ids too: a durable
    /// stream's shard on a cluster whose engine is Raft, with no switch
    /// record. Without it only a shard that switched from the hybrid does.
    ///
    /// [`StoreError::Conflict`] when the shard is not on Raft as above,
    /// `shard_incarnation` is not the shard's incarnation,
    /// `node_id` is not in its set, or the write would move the target while
    /// some registered broker has not acknowledged the current placement
    /// incarnation, or `node_registered_at_millis` and `node_incarnation`
    /// are not `node_id`'s current registration. Both, because a node
    /// registered again after a delete restarts at incarnation 0. Decided
    /// against the record it lands on. Level 36, and 41 with
    /// `shard_incarnation`.
    ///
    /// `group_epoch` is the group epoch the copy runs. From level 47 a
    /// report whose epoch (0 when absent) is not the shard's
    /// `PlacedInEpoch::epoch` is a [`StoreError::Conflict`] (#2882), and the
    /// epoch's first target is kept as its seed
    /// ([`crate::model::ShardAssignment::raft_seed`]). Level 47 with
    /// `group_epoch`.
    #[allow(clippy::too_many_arguments)]
    async fn record_raft_copy_id(
        &self,
        key: &ShardKey,
        node_id: &str,
        node_registered_at_millis: u64,
        node_incarnation: u64,
        copy_id: u64,
        shard_incarnation: Option<u64>,
        group_epoch: Option<u64>,
    ) -> StoreResult<bool> {
        let _ = (
            key,
            node_id,
            node_registered_at_millis,
            node_incarnation,
            copy_id,
            shard_incarnation,
            group_epoch,
        );
        Err(StoreError::Conflict(
            "this store keeps no Raft copy ids".to_string(),
        ))
    }

    /// Raise each reported shard's offset floor
    /// ([`crate::model::ShardAssignment::raft_floor`]) where the report is
    /// above it, and return how many moved. Decided per entry against the
    /// record it lands on ([`crate::model::ShardAssignment::raise_raft_floor`]):
    /// an entry for a missing shard, a shard not on Raft, another stream
    /// incarnation or reform epoch, or a lower term is skipped on its own,
    /// so one stale entry never costs the batch.
    ///
    /// [`StoreError::Conflict`] for the whole batch when a control-plane
    /// member is below metadata level 38 or its level is unknown.
    async fn record_raft_floors(
        &self,
        node_id: &str,
        floors: Vec<crate::model::RaftFloorReport>,
    ) -> StoreResult<u32> {
        let _ = (node_id, floors);
        Err(StoreError::Conflict(
            "this store keeps no Raft offset floors".to_string(),
        ))
    }

    /// Start the next epoch of `key`'s Raft group from a re-form plan, by
    /// compare and swap on the group epoch, and answer the shard as
    /// written. The new `placed` record, the base, the voters as the
    /// epoch's seed and an empty ordered list land in one write, which the
    /// shard feed carries to the brokers.
    ///
    /// [`StoreError::Conflict`] when the shard moved past the plan (another
    /// incarnation or epoch, or a floor raised after it), when the base
    /// would give out an offset again, and on a Raft store below metadata
    /// level 51. See `docs/per-shard-raft.md`, "Re-forming a group".
    async fn start_reformed_epoch(
        &self,
        key: &ShardKey,
        start: crate::model::ReformEpochStart,
    ) -> StoreResult<ShardAssignment> {
        let _ = (key, start);
        Err(StoreError::Conflict(
            "this store does not re-form Raft groups".to_string(),
        ))
    }

    /// Start the next epoch of `key`'s Raft group for a group of one, on the
    /// word of `node_id`, the broker that holds its only copy, and answer
    /// the shard as written. The control plane checks in the same apply as
    /// the epoch compare and swap that the group is alone on `node_id`: a
    /// replication factor of 1, only `node_id` placed, ordered and seeded,
    /// no set change or move in flight, and `node_id` not declared dead.
    /// The plan the broker made with the alone rules must name `node_id`
    /// alone (voters and starts, no dead).
    ///
    /// A request the shard already holds the result of answers the record
    /// without a second write. [`StoreError::Conflict`] when the group is
    /// not alone, when the shard moved past the plan (as for
    /// [`Self::start_reformed_epoch`]), and on a Raft store below metadata
    /// level 55. See `docs/per-shard-raft.md`, "A standalone broker
    /// re-forms itself".
    async fn start_alone_epoch(
        &self,
        key: &ShardKey,
        node_id: &str,
        start: crate::model::ReformEpochStart,
    ) -> StoreResult<ShardAssignment> {
        let _ = (key, node_id, start);
        Err(StoreError::Conflict(
            "this store does not re-form Raft groups".to_string(),
        ))
    }

    /// Give up the log of `key`'s Raft group and start its next epoch empty
    /// on `start.leader`, by compare and swap on the incarnation, epoch and
    /// generation, and answer the shard as written. Every broker placed in
    /// the epoch must be dead by the store's own records at the write
    /// ([`Self::dead_nodes`]). The new assignment, the next
    /// `placed` record and the empty base with its first index land in one
    /// write, before any broker can start the epoch.
    ///
    /// A request the shard already holds the result of answers the record
    /// without a second write. [`StoreError::Conflict`] when a placed broker
    /// is not declared dead, when the shard moved past the request, and on
    /// a Raft store below metadata level 56. See `docs/per-shard-raft.md`,
    /// "Abandoning a lost group".
    async fn abandon_raft_epoch(
        &self,
        key: &ShardKey,
        start: crate::model::AbandonEpochStart,
    ) -> StoreResult<ShardAssignment> {
        let _ = (key, start);
        Err(StoreError::Conflict(
            "this store does not abandon Raft groups".to_string(),
        ))
    }

    /// The identity the metadata group recorded at formation. The default is
    /// a backend with no group, which forgets everything at restart.
    async fn group_identity(&self) -> StoreResult<identity::GroupIdentity> {
        Ok(identity::GroupIdentity::NoGroup {
            shard_engine: "hybrid".to_string(),
        })
    }

    /// Replace the whole store with `state`: an operator's restore, from the
    /// bootstrap listener only. [`StoreError::Conflict`] unless the store has
    /// never held anything or `overwrite` is set. A replicated store writes
    /// it on the leader alone and never forwards it, so no member relays a
    /// whole-store replacement for another.
    async fn import_state(
        &self,
        state: export::ExportedState,
        overwrite: bool,
    ) -> StoreResult<ImportOutcome> {
        let _ = (state, overwrite);
        Err(StoreError::Conflict(
            "this store takes no operator import".to_string(),
        ))
    }

    /// Accept `members` as lost for this member's Raft floor block, so it
    /// serves leaders again past the failure tolerance; acknowledged writes
    /// held only by those members may be lost. From the bootstrap listener
    /// only. [`StoreError::Conflict`] when this member is not blocked, the
    /// waiver does not name every member it waits on, or the store has no
    /// floor.
    async fn waive_lost(
        &self,
        members: std::collections::BTreeSet<u64>,
        reason: String,
    ) -> StoreResult<()> {
        let _ = (members, reason);
        Err(StoreError::Conflict(
            "this store has no raft floor to waive".to_string(),
        ))
    }

    /// Whether placement is paused: it starts no moves of its own, while
    /// moves in flight finish and an operator may still start one. Read by
    /// every instance's placement on every pass, so it lives in the store.
    async fn moves_paused(&self) -> StoreResult<bool>;
    /// Pause or resume placement's moves. Setting the value it already has is
    /// not an error.
    async fn set_moves_paused(&self, paused: bool) -> StoreResult<()>;

    /// The placement token: advanced by every placement write, and by every
    /// change of lease holder. See [`ControlPlaneStore::put_shard_assignment_if`].
    async fn placement_token(&self) -> StoreResult<u64>;
    /// Take or renew the placement lease for `holder`, until `ttl_millis` from
    /// now by the store's clock. `None` while another holder's lease is
    /// unexpired.
    ///
    /// The lease decides which instance runs placement's timed passes, so
    /// several instances do not plan the same moves over and over. It is not
    /// what keeps them safe: the token is. A new holder advances it, so an
    /// ex-holder that paused past its lease finds its next write fenced.
    ///
    /// Under Raft the metadata leader judges expiry by its own clock, and a
    /// new leader waits out a full `ttl_millis` for the recorded holder.
    async fn acquire_placement_lease(
        &self,
        holder: &str,
        ttl_millis: u64,
    ) -> StoreResult<Option<PlacementLease>>;
    /// Give up the lease if `holder` has it, so another instance takes over
    /// without waiting for it to expire.
    async fn release_placement_lease(&self, holder: &str) -> StoreResult<()>;

    async fn tenant_exists(&self, tenant_id: &str) -> StoreResult<bool>;
    async fn namespace_exists(&self, key: &NamespaceKey) -> StoreResult<bool>;

    async fn health_check(&self) -> StoreResult<()>;
    fn is_durable(&self) -> bool;
    fn backend_name(&self) -> &'static str;
}

/// Per-tenant auth state: IdP issuers, RBAC rules, signing keys, the
/// bootstrap flag, and refresh tokens.
#[async_trait]
pub trait AuthStore: Send + Sync {
    async fn list_idp_issuers(&self, tenant_id: &str) -> StoreResult<Vec<IdpIssuerConfig>>;
    async fn upsert_idp_issuer(&self, tenant_id: &str, issuer: IdpIssuerConfig) -> StoreResult<()>;
    async fn delete_idp_issuer(&self, tenant_id: &str, issuer: &str) -> StoreResult<()>;

    async fn list_rbac_policies(&self, tenant_id: &str) -> StoreResult<Vec<PolicyRule>>;
    async fn list_rbac_groupings(&self, tenant_id: &str) -> StoreResult<Vec<GroupingRule>>;
    /// A tenant's policy rules ordered by subject, object, then action, one
    /// page at a time.
    async fn list_rbac_policies_page(
        &self,
        tenant_id: &str,
        page: PageRequest<PolicyRule>,
    ) -> StoreResult<Page<PolicyRule>>;
    /// A tenant's role assignments ordered by user, then role, one page at a
    /// time.
    async fn list_rbac_groupings_page(
        &self,
        tenant_id: &str,
        page: PageRequest<GroupingRule>,
    ) -> StoreResult<Page<GroupingRule>>;
    async fn add_rbac_policy(&self, tenant_id: &str, policy: PolicyRule) -> StoreResult<()>;
    async fn add_rbac_grouping(&self, tenant_id: &str, grouping: GroupingRule) -> StoreResult<()>;
    /// Remove one policy rule, matched on all three fields. `NotFound` when
    /// the tenant holds no such rule.
    async fn remove_rbac_policy(&self, tenant_id: &str, policy: PolicyRule) -> StoreResult<()>;
    /// Remove one role assignment. `NotFound` when the tenant holds no such
    /// assignment.
    async fn remove_rbac_grouping(
        &self,
        tenant_id: &str,
        grouping: GroupingRule,
    ) -> StoreResult<()>;

    /// Make `change` and record `revocation` with it, both or neither, so a
    /// change that takes rights back never commits without ending the
    /// sessions it reached. `NotFound` as for the plain change.
    async fn change_auth(
        &self,
        tenant_id: &str,
        change: AuthChange,
        revocation: Option<Revocation>,
    ) -> StoreResult<()>;

    async fn get_tenant_signing_keys(&self, tenant_id: &str) -> StoreResult<TenantSigningKeys>;
    async fn set_tenant_signing_keys(
        &self,
        tenant_id: &str,
        keys: TenantSigningKeys,
    ) -> StoreResult<()>;

    /// Add `key` to the tenant's verification keys without signing with it.
    ///
    /// The first step of a rotation: the key is published in the JWKS so
    /// brokers learn it before any token they are shown carries it. `key` is
    /// generated by the caller, for the same reason bootstrap's keys are.
    /// `NotFound` when the tenant has no keys at all; `Conflict` when the
    /// `kid` is already in use.
    async fn stage_signing_key(
        &self,
        tenant_id: &str,
        key: SigningKey,
    ) -> StoreResult<TenantSigningKeys>;
    /// Make the non-current key `kid` the signing key. The key it replaces
    /// keeps verifying until it is retired. Activating the current key is a
    /// no-op; an unknown `kid` is `NotFound`.
    async fn activate_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys>;
    /// Stop publishing and accepting the non-current key `kid`. `Conflict` for
    /// the current key, which would leave nothing to sign with; `NotFound` for
    /// an unknown one.
    async fn retire_signing_key(
        &self,
        tenant_id: &str,
        kid: &str,
    ) -> StoreResult<TenantSigningKeys>;

    async fn tenant_auth_is_bootstrapped(&self, tenant_id: &str) -> StoreResult<bool>;
    async fn set_tenant_auth_bootstrapped(
        &self,
        tenant_id: &str,
        bootstrapped: bool,
    ) -> StoreResult<()>;

    async fn ensure_signing_key_current(&self, tenant_id: &str) -> StoreResult<TenantSigningKeys>;
    async fn seed_rbac_policies_and_groupings(
        &self,
        tenant_id: &str,
        policies: Vec<PolicyRule>,
        groupings: Vec<GroupingRule>,
    ) -> StoreResult<()>;

    /// Perform the whole tenant auth bootstrap — signing keys, issuers, RBAC
    /// seed, and the bootstrapped flag — as one atomic, exactly-once operation.
    ///
    /// Any number of control-plane instances may receive the same bootstrap
    /// request concurrently; exactly one wins and returns the signing keys the
    /// tenant ends up with, and every other caller gets
    /// [`StoreError::Conflict`]. Written as a single store operation because
    /// the pieces are only correct together: a winner decided by a check
    /// outside the transaction can interleave with another instance's writes —
    /// two racing initializes each generating keys leaves one caller holding a
    /// `kid` the other overwrote.
    ///
    /// A failure part-way must leave the tenant *not* bootstrapped, so the
    /// operator can simply retry.
    async fn bootstrap_tenant_auth(
        &self,
        tenant_id: &str,
        seed: TenantAuthSeed,
    ) -> StoreResult<TenantSigningKeys>;

    /// Record a freshly minted refresh token.
    ///
    /// The record carries the secret's hash, never the secret.
    async fn insert_refresh_token(&self, token: RefreshToken) -> StoreResult<()>;

    /// Spend a refresh token, if it is live, and say what was found.
    ///
    /// **This is one atomic step, and that is the whole point.** Checking
    /// liveness and marking the token spent as two operations lets two
    /// concurrent refreshes both pass the check, which turns a single-use token
    /// into a reusable one exactly when someone is racing to use a stolen copy.
    ///
    /// It does not verify the secret — the caller does that against the
    /// returned record. A store that compared secrets would need the secret,
    /// and the secret is the one thing that must not travel to the store.
    async fn take_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
    ) -> StoreResult<RefreshTokenTake>;

    /// A refresh token as stored, without spending it.
    async fn peek_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
    ) -> StoreResult<Option<RefreshToken>>;

    /// Spend `token_id` and store `next` in its place, both or neither, so a
    /// failed write cannot leave the chain spent with nothing to replace it.
    /// Answers as [`AuthStore::take_refresh_token`]; `next` is stored only on
    /// `Taken`.
    async fn rotate_refresh_token(
        &self,
        tenant_id: &str,
        token_id: &str,
        now_secs: i64,
        next: RefreshToken,
    ) -> StoreResult<RefreshTokenTake>;

    /// Revoke every token in one rotation chain, returning how many were live.
    ///
    /// The response to a replay. One of the two holders is an attacker and the
    /// store cannot tell which, so the chain ends for both.
    async fn revoke_refresh_family(&self, tenant_id: &str, family_id: &str) -> StoreResult<u64>;

    /// Revoke every refresh token a principal holds in this tenant.
    ///
    /// The operator-facing half: a compromised principal is cut off without
    /// waiting out any token's expiry.
    async fn revoke_refresh_tokens_for_principal(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<u64>;

    /// Drop records that expired before `before_secs`.
    ///
    /// Housekeeping, not security: an expired token is already refused. This
    /// stops the table growing without bound, and the record of a replay is
    /// worth keeping until it can no longer be presented.
    async fn purge_expired_refresh_tokens(&self, before_secs: i64) -> StoreResult<u64>;

    /// Revoke every broker token these principals of `tenant_id` were issued
    /// at or before `revoked_at` (seconds since the epoch). Brokers end the
    /// sessions those tokens opened. A principal already revoked later keeps
    /// the later time. `revoked_at` is the caller's, so every Raft member
    /// records the same one.
    async fn revoke_principals(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()>;

    /// [`AuthStore::revoke_principals`] for an explicit revocation. It also
    /// records `revoked_at` as the principals' assertion cutoff, so an IdP
    /// token of theirs issued at or before it no longer exchanges. An RBAC
    /// edit's revocation records none: it takes back what Felix minted, not
    /// the IdP identity. Under Raft, below metadata level 53 it records only
    /// the broker-token cutoff, as before.
    async fn revoke_principals_explicitly(
        &self,
        tenant_id: &str,
        principal_ids: Vec<String>,
        revoked_at: i64,
    ) -> StoreResult<()>;

    /// Both cutoffs of `principal_id` in `tenant_id`, each counting one of
    /// the whole tenant, read together.
    async fn principal_cutoffs(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<PrincipalCutoffs>;

    /// Revocations written at or after `since`, oldest first, at most the
    /// store's change limit. Each principal appears once, at its latest
    /// revocation, so a `since` of 0 is the whole set. A `since` past the end,
    /// as from a store that was replaced, is answered from 0: applying a
    /// revocation twice changes nothing.
    async fn principal_revocations(
        &self,
        since: u64,
    ) -> StoreResult<ChangeSet<crate::auth::revocation::PrincipalRevocation>>;

    /// The latest revocation of `principal_id` in `tenant_id`, counting one
    /// of the whole tenant.
    async fn principal_revoked_at(
        &self,
        tenant_id: &str,
        principal_id: &str,
    ) -> StoreResult<Option<i64>>;

    /// [`AuthStore::principal_revoked_at`] for each of `principal_ids`, in
    /// order, read together.
    async fn principals_revoked_at(
        &self,
        tenant_id: &str,
        principal_ids: &[String],
    ) -> StoreResult<Vec<Option<i64>>> {
        let mut cutoffs = Vec::with_capacity(principal_ids.len());
        for principal_id in principal_ids {
            cutoffs.push(self.principal_revoked_at(tenant_id, principal_id).await?);
        }
        Ok(cutoffs)
    }
}

/// A principal's revocation cutoffs; see [`AuthStore::principal_cutoffs`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PrincipalCutoffs {
    /// Broker tokens issued at or before it are revoked.
    pub tokens: Option<i64>,
    /// IdP tokens issued at or before it, plus the clock skew, do not
    /// exchange. Only an explicit revocation sets it.
    pub assertions: Option<i64>,
}

/// A change to a tenant's auth rules that can take rights back; see
/// [`AuthStore::change_auth`].
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthChange {
    RemovePolicy(PolicyRule),
    RemoveGrouping(GroupingRule),
    UpsertIssuer(IdpIssuerConfig),
    DeleteIssuer(String),
}

/// Principals whose broker tokens issued at or before `revoked_at` are
/// revoked; see [`AuthStore::revoke_principals`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Revocation {
    pub principal_ids: Vec<String>,
    pub revoked_at: i64,
}

/// Everything [`AuthStore::bootstrap_tenant_auth`] writes besides the keys it
/// generates.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TenantAuthSeed {
    pub issuers: Vec<IdpIssuerConfig>,
    pub policies: Vec<PolicyRule>,
    pub groupings: Vec<GroupingRule>,
    /// The signing keys to install **if the tenant has none yet** — a tenant
    /// that already holds keys keeps them, and these are ignored.
    ///
    /// Generated by the caller rather than inside the store, because key
    /// generation is randomness and the Raft state machine applies this
    /// operation on every replica: whatever is nondeterministic must be
    /// decided once, before the operation is proposed, and carried in it.
    pub signing_keys: TenantSigningKeys,
}

pub trait ControlPlaneAuthStore: ControlPlaneStore + AuthStore {}

impl<T> ControlPlaneAuthStore for T where T: ControlPlaneStore + AuthStore {}

/// Where a page of a listing starts, and how long it may be.
///
/// Keyset rather than offset: `after` is the key of the last entry the caller
/// already has, so a write between two pages cannot make the next one repeat or
/// skip an entry that was there all along.
#[derive(Debug, Clone)]
pub struct PageRequest<K> {
    /// Only entries ordered strictly after this key; `None` from the start.
    pub after: Option<K>,
    /// At most this many entries.
    pub limit: usize,
}

impl<K> PageRequest<K> {
    /// The first `limit` entries.
    pub fn first(limit: usize) -> Self {
        Self { after: None, limit }
    }
}

/// One page of a listing, in key order.
#[derive(Debug, Clone)]
pub struct Page<T> {
    pub items: Vec<T>,
    /// Whether entries follow the last one here.
    pub more: bool,
}

impl<T> Page<T> {
    /// Build a page from entries past the cursor, in key order, of which up to
    /// `limit + 1` were read: the extra one only says there is more.
    pub(crate) fn from_overfetch(mut items: Vec<T>, limit: usize) -> Self {
        let more = items.len() > limit;
        items.truncate(limit);
        Self { items, more }
    }

    /// Page a listing held in no particular order, as the in-memory maps are.
    pub(crate) fn from_unordered<K: Ord>(
        items: impl IntoIterator<Item = T>,
        key: impl Fn(&T) -> K,
        after: Option<&K>,
        limit: usize,
    ) -> Self {
        let mut keyed: Vec<(K, T)> = items
            .into_iter()
            .map(|item| (key(&item), item))
            .filter(|(k, _)| after.is_none_or(|after| k > after))
            .collect();
        keyed.sort_by(|a, b| a.0.cmp(&b.0));
        keyed.truncate(limit.saturating_add(1));
        Self::from_overfetch(keyed.into_iter().map(|(_, item)| item).collect(), limit)
    }
}

#[derive(Debug, Clone)]
pub struct Snapshot<T> {
    pub items: Vec<T>,
    pub next_seq: u64,
}

#[derive(Debug, Clone)]
pub struct ChangeSet<T> {
    pub items: Vec<T>,
    pub next_seq: u64,
}

impl<T> ChangeSet<T> {
    /// A page of at most `limit` changes, read at the same instant as `head`,
    /// the first seq the feed has not handed out.
    ///
    /// A full page can stop short of `head`, so its cursor is the seq after its
    /// last change. Resuming at `head` would skip everything past the page.
    pub(crate) fn page(items: Vec<T>, limit: usize, head: u64, seq: impl Fn(&T) -> u64) -> Self {
        let next_seq = match items.last() {
            Some(last) if items.len() >= limit => seq(last) + 1,
            _ => head,
        };
        Self { items, next_seq }
    }
}

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("not found: {0}")]
    NotFound(String),
    #[error("conflict: {0}")]
    Conflict(String),
    #[error(transparent)]
    Unexpected(#[from] anyhow::Error),
}

/// The refusal of a create reusing a name deleted before `feature`, the
/// name's incarnations, was finalized. The same words from every store.
pub(crate) fn reused_name(
    kind: &str,
    name: &str,
    feature: felix_common::fleet::FleetFeature,
) -> StoreError {
    let feature = feature.name();
    StoreError::Conflict(format!(
        "a {kind} named {name} was deleted on this cluster; finalize {feature} before reusing \
         the name (POST /v1/fleet/features/{feature}/finalize)"
    ))
}

/// Whether `err` is [`reused_name`]'s refusal, and its words if so: a create
/// that must not be retried or reported as a different configuration.
pub(crate) fn reused_name_refusal(err: &StoreError) -> Option<&str> {
    match err {
        StoreError::Conflict(message) if message.contains("was deleted on this cluster") => {
            Some(message)
        }
        _ => None,
    }
}

/// A create of a name whose deleted incarnation's groups may still commit.
pub(crate) fn still_deleting(kind: &str, name: &str) -> StoreError {
    StoreError::Conflict(format!(
        "the {kind} {name} is still being deleted: its old Raft groups have not stopped yet; \
         retry the delete, then the create"
    ))
}

/// Whether `err` is [`still_deleting`]'s refusal, and its words if so: one to
/// retry, unlike a name in use.
pub(crate) fn still_deleting_refusal(err: &StoreError) -> Option<&str> {
    match err {
        StoreError::Conflict(message) if message.contains("is still being deleted") => {
            Some(message)
        }
        _ => None,
    }
}

/// Ends the refusal of a Raft write that needs a newer metadata level than
/// the group has reached.
pub(crate) const UPGRADE_HINT: &str = "finish upgrading every member first";

/// Whether `err` is that refusal, and its words if so: the write was valid
/// but the group cannot take it yet, which is not the same as a name in use.
pub(crate) fn upgrade_refusal(err: &StoreError) -> Option<&str> {
    match err {
        StoreError::Conflict(message) if message.ends_with(UPGRADE_HINT) => Some(message),
        _ => None,
    }
}

impl From<serde_json::Error> for StoreError {
    fn from(err: serde_json::Error) -> Self {
        StoreError::Unexpected(err.into())
    }
}

pub type StoreResult<T> = Result<T, StoreError>;

/// What [`ControlPlaneStore::confirmed_shard_assignment`] found.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfirmedAssignment {
    Assigned(ShardAssignment),
    Unassigned,
    /// No confirmed read could be made: a Raft leader that predates the
    /// request, mid-way through a rolling upgrade.
    NotServed,
}

impl ConfirmedAssignment {
    /// From a read of a store every instance writes to, which is current.
    pub(crate) fn from_read(read: StoreResult<ShardAssignment>) -> StoreResult<Self> {
        match read {
            Ok(assignment) => Ok(Self::Assigned(assignment)),
            Err(StoreError::NotFound(_)) => Ok(Self::Unassigned),
            Err(err) => Err(err),
        }
    }
}

/// What [`ControlPlaneStore::put_shard_assignment_if`] did.
// One per write, so the size of the written variant costs nothing worth a box
// at every match.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssignmentWrite {
    Written(ShardAssignment),
    /// The shard was not at the expected generation, and nothing was written.
    Stale {
        /// The generation it is at, or `None` if it has no assignment.
        current: Option<u64>,
    },
    /// Another placement write landed since the caller read the token, and
    /// nothing was written.
    Fenced {
        /// The token now.
        token: u64,
    },
}

/// What [`ControlPlaneStore::record_replica_report`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReportWrite {
    /// The report is now the one held for its shard.
    Stored,
    /// The store holds a report this one does not supersede (see
    /// [`ReplicaReport::supersedes`]), and kept it; or the assignment is no
    /// longer at the report's generation.
    Stale,
    /// The reporting node does not lead the shard.
    NotLeader,
}

/// What [`ControlPlaneStore::import_state`] did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ImportOutcome {
    Imported,
    /// This member does not lead, and nothing was written. `leader` is the
    /// member that does, when this one knows.
    NotLeader {
        leader: Option<u64>,
    },
}

/// What [`ControlPlaneStore::acquire_placement_lease`] granted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PlacementLease {
    /// The placement token as of the grant.
    pub token: u64,
    /// Whether the lease changed hands, rather than being renewed.
    pub taken: bool,
}

#[derive(Debug, Clone)]
pub struct StoreConfig {
    pub changes_limit: u64,
    pub change_retention_max_rows: Option<i64>,
}

impl StoreConfig {
    pub fn change_window(&self) -> usize {
        // Clamp to at least changes_limit; the DB retention may be higher but never lower.
        self.change_retention_max_rows
            .unwrap_or(self.changes_limit as i64)
            .max(self.changes_limit as i64) as usize
    }
}

#[cfg(test)]
mod tests;
