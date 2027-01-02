//! Nodes, fleet features and the audit log.
use super::*;
use crate::model::{Node, NodeChange, NodePatchRequest};
use crate::store::MetadataStore;
use crate::store::raft::command::MetaResponse;
use crate::store::raft::soft_state::LeaderRequest;
use crate::store::{ChangeSet, Page, PageRequest, Snapshot};

impl MetadataStore {
    /// Answer a re-form plan request where the plans live: on the metadata
    /// Raft leader, or on this store when it is the only member. The one
    /// write, an epoch start the request made due, goes through the log.
    pub async fn reform(
        &self,
        request: crate::store::reform::ReformRequest,
    ) -> StoreResult<crate::store::reform::ReformReply> {
        match self
            .port
            .ask_leader(LeaderRequest::Reform { request })
            .await?
        {
            Some(MetaResponse::Reform { reply }) => Ok(reply),
            Some(_) => Err(unexpected_shape("re-form reply")),
            None => Err(StoreError::Conflict(
                "the metadata Raft leader does not serve re-form plans yet".to_string(),
            )),
        }
    }

    /// Record a broker's storage-usage report on the control-plane leader and
    /// return its usage answer.
    pub async fn report_storage_usage(
        &self,
        node_id: &str,
        request: crate::store::storage_usage::StorageUsageReportRequest,
    ) -> StoreResult<crate::store::storage_usage::StorageUsageReportResponse> {
        match self
            .port
            .ask_leader(LeaderRequest::StorageUsageReport {
                node_id: node_id.to_string(),
                request,
            })
            .await?
        {
            Some(MetaResponse::StorageUsageReport { response }) => Ok(response),
            Some(_) => Err(unexpected_shape("storage usage report response")),
            None => Err(StoreError::Conflict(
                "the metadata Raft leader does not accept storage usage reports yet".to_string(),
            )),
        }
    }

    /// Read one tenant's storage usage breakdown from the control-plane leader.
    pub async fn tenant_storage_usage(
        &self,
        tenant_id: &str,
    ) -> StoreResult<crate::store::storage_usage::TenantStorageUsageResponse> {
        match self
            .port
            .ask_leader(LeaderRequest::TenantStorageUsage {
                tenant_id: tenant_id.to_string(),
            })
            .await?
        {
            Some(MetaResponse::TenantStorageUsage { usage }) => Ok(usage),
            Some(_) => Err(unexpected_shape("tenant storage usage")),
            None => Err(StoreError::Conflict(
                "the metadata Raft leader does not serve tenant storage usage yet".to_string(),
            )),
        }
    }

    /// Force an immediate checkpoint pass of dirty storage usage rows to the
    /// metadata log. Returns the number of checkpoint log entries proposed.
    #[cfg(test)]
    pub(crate) async fn checkpoint_storage_usage_now(&self) -> StoreResult<u64> {
        match self
            .port
            .ask_leader(LeaderRequest::CheckpointStorageUsageNow)
            .await?
        {
            Some(MetaResponse::Count { count }) => Ok(count),
            Some(_) => Err(unexpected_shape("storage usage checkpoint count")),
            None => Ok(0),
        }
    }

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
    pub async fn register_node(&self, node: Node) -> StoreResult<Node> {
        self.register_node_in_fleet(node)
            .await
            .map(|(node, _)| node)
    }

    /// [`Self::register_node`], answering with the enabled fleet features as
    /// of that registration or later, never earlier.
    ///
    /// A standalone store reads after the write; a group member waits for its
    /// own copy to apply the registration first, because a follower's copy
    /// may not have applied it yet.
    pub async fn register_node_in_fleet(
        &self,
        node: Node,
    ) -> StoreResult<(Node, std::collections::BTreeSet<String>)> {
        writes::register_node_in_fleet(self.port(), node, None).await
    }

    /// [`Self::register_node_in_fleet`] for a broker that rotated its
    /// storage id from `replaced` before registering. From metadata level 67
    /// the registration is refused if `replaced` was declared dead, so a
    /// dead disk does not come back under a fresh storage id.
    pub async fn register_node_replacing(
        &self,
        node: Node,
        replaced: Option<String>,
    ) -> StoreResult<(Node, std::collections::BTreeSet<String>)> {
        writes::register_node_in_fleet(self.port(), node, replaced).await
    }

    /// The features every live or draining node reported
    /// ([`crate::cluster::fleet::supported`]). Supported is not enabled.
    pub async fn supported_fleet_features(
        &self,
    ) -> StoreResult<std::collections::BTreeSet<String>> {
        Ok(crate::cluster::fleet::supported(&self.list_nodes().await?))
    }

    /// The fleet features an operator has finalized. Only ever grows.
    pub async fn enabled_fleet_features(&self) -> StoreResult<std::collections::BTreeSet<String>> {
        self.applied()?.enabled_fleet_features().await
    }

    /// Enable `feature` for the whole fleet, answering with the enabled set
    /// after it. Finalizing an enabled feature again is a no-op.
    ///
    /// Conflicts unless every serving node reported the feature
    /// ([`crate::cluster::fleet::check_finalize`]). The check is serialized
    /// with [`Self::register_node`], so no node lacking the feature registers
    /// between the check and the write.
    pub async fn finalize_fleet_feature(
        &self,
        feature: &str,
    ) -> StoreResult<std::collections::BTreeSet<String>> {
        writes::finalize_fleet_feature(self.port(), feature).await
    }

    /// Declare `node_id`'s data directory dead, under the storage id it is
    /// registered with, and answer with what was recorded. Idempotent.
    ///
    /// The record is kept for good, through a node delete too: the node
    /// registers again only under another storage id, and no registration
    /// without one is taken from it. Conflicts while the node is live or
    /// draining, when it reported no storage id, and on a Raft store below
    /// metadata level 42. From level 67 a node that reported no storage id
    /// is declared by its node id alone. See `docs/per-shard-raft.md`,
    /// "Declaring a broker dead".
    pub async fn declare_node_dead(
        &self,
        node_id: &str,
    ) -> StoreResult<crate::model::DeclaredDead> {
        writes::declare_node_dead(self.port(), node_id).await
    }

    /// Every data directory declared dead, in (node, storage id) order.
    pub async fn declared_dead(&self) -> StoreResult<Vec<crate::model::DeclaredDead>> {
        self.applied()?.declared_dead().await
    }

    /// Commit audit entries in order. `false` when the group is below the
    /// metadata level that carries them, and nothing was recorded.
    pub async fn record_audit(&self, entries: Vec<crate::audit::AuditEntry>) -> StoreResult<bool> {
        writes::record_audit(self.port(), entries).await
    }

    /// The committed audit records after `after`, at most `limit`.
    pub async fn audit_records(
        &self,
        after: u64,
        limit: usize,
    ) -> StoreResult<crate::audit::AuditPage> {
        self.applied()?.audit_records(after, limit).await
    }

    /// The nodes whose registered storage id was declared dead, and those
    /// declared dead and since deleted: the dead set a re-form plans with
    /// ([`crate::model::ShardAssignment::reform_record`]). A node that registered again
    /// under a new storage id is not in it.
    pub async fn dead_nodes(&self) -> StoreResult<std::collections::BTreeSet<String>> {
        self.applied()?.dead_nodes().await
    }

    pub async fn get_node(&self, node_id: &str) -> StoreResult<Node> {
        let node = self.applied()?.get_node(node_id).await?;
        Ok(self.port.overlay(node))
    }

    pub async fn list_nodes(&self) -> StoreResult<Vec<Node>> {
        Ok(self
            .applied()?
            .list_nodes()
            .await?
            .into_iter()
            .map(|node| self.port.overlay(node))
            .collect())
    }

    /// Nodes in `node_id` order, one page at a time.
    pub async fn list_nodes_page(&self, page: PageRequest<String>) -> StoreResult<Page<Node>> {
        let page = self.applied()?.list_nodes_page(page).await?;
        Ok(Page {
            items: page
                .items
                .into_iter()
                .map(|node| self.port.overlay(node))
                .collect(),
            more: page.more,
        })
    }

    /// Apply an operator patch. Rejects a lifecycle transition the model
    /// disallows, and never touches heartbeat-derived fields.
    pub async fn patch_node(&self, node_id: &str, patch: NodePatchRequest) -> StoreResult<Node> {
        writes::patch_node(self.port(), node_id, patch).await
    }

    /// Remove a node.
    ///
    /// Rejected while the node still leads or replicates a shard. Cascading instead would
    /// delete the only record of where that shard's data lives, turning an
    /// operator's tidy-up into silent data orphaning; refusing forces the shard
    /// to be reassigned first. There is deliberately no foreign key doing this,
    /// because a database-level cascade is exactly the behaviour being avoided.
    ///
    /// From metadata level 67 a node not declared dead is refused too: its
    /// record is what holds a tenant key retire back for its disk.
    pub async fn delete_node(&self, node_id: &str) -> StoreResult<()> {
        writes::delete_node(self.port(), node_id).await
    }

    /// Record liveness without emitting a change.
    ///
    /// Heartbeats arrive per node per interval; putting each one in the
    /// changefeed would evict every real membership change from the retention
    /// window. Only a lifecycle move a heartbeat causes is worth publishing,
    /// and that is [`MetadataStore::set_node_lifecycle`].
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
    /// it stale. Pass [`MetadataStore::now_millis`] and treat the returned
    /// node as the record of what was stored.
    pub async fn record_node_heartbeat(
        &self,
        node_id: &str,
        incarnation: u64,
        at_millis: u64,
    ) -> StoreResult<Node> {
        match self
            .port
            .ask_leader(LeaderRequest::Heartbeat {
                node_id: node_id.to_string(),
                incarnation,
            })
            .await?
        {
            Some(MetaResponse::Node { node }) => return Ok(node),
            Some(_) => return Err(unexpected_shape("node")),
            None => {}
        }
        writes::record_node_heartbeat(self.port(), node_id, incarnation, at_millis).await
    }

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
    /// This is the process clock, which is
    /// correct for a single-process store and for a Raft member, where
    /// the leader overwrites a proposer's reading before the command enters
    /// the log (`store::raft::command::restamp`) and the sweep that reads it back
    /// runs only on that same leader. Both sides of the comparison are one
    /// process's clock.
    pub async fn now_millis(&self) -> StoreResult<u64> {
        Ok(crate::clock::now_millis())
    }

    /// Mark every node whose last heartbeat predates `expiry_before_millis` as
    /// down, and return the ones this call moved.
    ///
    /// Safe to run from several control-plane instances at once: each node is
    /// moved by exactly one of them, and only that one publishes the change.
    pub async fn expire_stale_nodes(&self, expiry_before_millis: u64) -> StoreResult<Vec<Node>> {
        match self
            .port
            .ask_leader(LeaderRequest::ExpireStaleNodes {
                expiry_before_millis,
            })
            .await?
        {
            Some(MetaResponse::Nodes { nodes }) => return Ok(nodes),
            Some(_) => return Err(unexpected_shape("nodes")),
            None => {}
        }
        writes::expire_stale_nodes(self.port(), expiry_before_millis).await
    }

    /// Pull every heartbeat stamp later than `now_millis` back to it, and
    /// return how many moved.
    ///
    /// Stamps never move backwards on a heartbeat, so after the store's clock
    /// steps back they sit in the future, and a broker that dies then looks
    /// fresh to [`Self::expire_stale_nodes`] until real time catches up. The
    /// sweep calls this when it sees such a stamp. Lowering a stamp to now
    /// cannot expire anyone early: the broker was last heard no later than
    /// now, and the sweep still waits a full window on its monotonic clock.
    pub async fn clamp_future_heartbeats(&self, now_millis: u64) -> StoreResult<u64> {
        if self.port.in_group() {
            return Ok(0);
        }
        self.applied()?.clamp_future_heartbeats(now_millis).await
    }

    /// Move a node's lifecycle from an observed signal rather than an operator.
    ///
    /// Unlike [`MetadataStore::patch_node`] this may drive transitions an
    /// operator cannot, because liveness expiry and graceful shutdown are not
    /// admin actions. Returns `Ok(None)` when the node is already there, so a
    /// repeated sweep does not publish a change per pass.
    pub async fn set_node_lifecycle(
        &self,
        node_id: &str,
        lifecycle: crate::model::NodeLifecycle,
    ) -> StoreResult<Option<Node>> {
        writes::set_node_lifecycle(self.port(), node_id, lifecycle).await
    }

    pub async fn node_snapshot(&self) -> StoreResult<Snapshot<Node>> {
        self.applied()?.node_snapshot().await
    }

    pub async fn node_changes(&self, since: u64) -> StoreResult<ChangeSet<NodeChange>> {
        self.applied()?.node_changes(since).await
    }

    pub async fn health_check(&self) -> StoreResult<()> {
        self.port.health().await
    }

    pub fn is_durable(&self) -> bool {
        self.port.is_durable()
    }

    pub fn backend_name(&self) -> &'static str {
        self.port.backend_name()
    }

    /// Snapshot of all configured storage limits (cluster default, tenant
    /// overrides, and namespace limits).
    pub async fn storage_limits(&self) -> StoreResult<crate::model::StorageLimits> {
        Ok(self.applied()?.storage_limits().await)
    }

    /// Set (`Some(bytes)`) or clear (`None`) the cluster-wide default tenant
    /// storage limit. Setting a limit requires metadata level 74 and the
    /// `storage_quotas` fleet feature finalized.
    pub async fn set_default_storage_limit(&self, bytes: Option<u64>) -> StoreResult<()> {
        match self
            .port()
            .propose(crate::store::raft::command::MetaCommand::SetDefaultStorageLimit { bytes })
            .await?
        {
            MetaResponse::Unit => Ok(()),
            _ => Err(unexpected_shape("unit")),
        }
    }

    /// Set, override to unlimited, or clear a tenant's storage limit.
    /// Setting a limit requires metadata level 74 and `storage_quotas`
    /// finalized.
    pub async fn set_tenant_storage_limit(
        &self,
        tenant_id: &str,
        limit: Option<crate::model::TenantStorageLimit>,
    ) -> StoreResult<()> {
        match self
            .port()
            .propose(
                crate::store::raft::command::MetaCommand::SetTenantStorageLimit {
                    tenant_id: tenant_id.to_string(),
                    limit,
                },
            )
            .await?
        {
            MetaResponse::Unit => Ok(()),
            _ => Err(unexpected_shape("unit")),
        }
    }

    /// Set (`Some(bytes)`) or clear (`None`) a namespace's storage limit.
    /// Setting a limit requires metadata level 74 and `storage_quotas`
    /// finalized.
    pub async fn set_namespace_storage_limit(
        &self,
        tenant_id: &str,
        namespace: &str,
        bytes: Option<u64>,
    ) -> StoreResult<()> {
        match self
            .port()
            .propose(
                crate::store::raft::command::MetaCommand::SetNamespaceStorageLimit {
                    tenant_id: tenant_id.to_string(),
                    namespace: namespace.to_string(),
                    bytes,
                },
            )
            .await?
        {
            MetaResponse::Unit => Ok(()),
            _ => Err(unexpected_shape("unit")),
        }
    }

    /// Ask the control-plane leader whether a newly created durable stream or
    /// cache whose minimum footprint is `added_min_bytes` (`shards *
    /// replication_factor * 1 MiB`) fits within the tenant's effective limit
    /// and the namespace's limit.
    pub async fn check_storage_quota_for_create(
        &self,
        tenant_id: &str,
        namespace: &str,
        added_min_bytes: u64,
    ) -> StoreResult<()> {
        if added_min_bytes == 0 {
            return Ok(());
        }
        match self
            .port
            .ask_leader(LeaderRequest::CheckStorageQuotaForCreate {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                added_min_bytes,
            })
            .await?
        {
            Some(MetaResponse::Unit) => Ok(()),
            Some(_) => Err(unexpected_shape("unit")),
            None => Ok(()),
        }
    }
}
