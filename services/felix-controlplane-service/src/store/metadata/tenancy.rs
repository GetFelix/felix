//! Tenants, namespaces, streams and caches.
use super::*;
use crate::model::{
    Cache, CacheChange, CacheKey, CachePatchRequest, Namespace, NamespaceChange, NamespaceKey,
    Stream, StreamChange, StreamKey, StreamPatchRequest, Tenant, TenantChange,
};
use crate::store::MetadataStore;
use crate::store::raft::command::{self, MetaCommand};
use crate::store::raft::soft_state::LeaderRequest;
use crate::store::{ChangeSet, Page, PageRequest, Snapshot};

impl MetadataStore {
    pub async fn list_tenants(&self) -> StoreResult<Vec<Tenant>> {
        self.applied()?.list_tenants().await
    }

    /// Tenants in `tenant_id` order, one page at a time.
    pub async fn list_tenants_page(&self, page: PageRequest<String>) -> StoreResult<Page<Tenant>> {
        self.applied()?.list_tenants_page(page).await
    }

    pub async fn create_tenant(&self, tenant: Tenant) -> StoreResult<Tenant> {
        writes::create_tenant(self.port(), tenant).await
    }

    pub async fn delete_tenant(&self, tenant_id: &str) -> StoreResult<()> {
        writes::delete_tenant(self.port(), tenant_id).await
    }

    pub async fn tenant_snapshot(&self) -> StoreResult<Snapshot<Tenant>> {
        self.applied()?.tenant_snapshot().await
    }

    pub async fn tenant_changes(&self, since: u64) -> StoreResult<ChangeSet<TenantChange>> {
        self.applied()?.tenant_changes(since).await
    }

    pub async fn list_namespaces(&self, tenant_id: &str) -> StoreResult<Vec<Namespace>> {
        self.applied()?.list_namespaces(tenant_id).await
    }

    /// A tenant's namespaces in name order, one page at a time.
    pub async fn list_namespaces_page(
        &self,
        tenant_id: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Namespace>> {
        self.applied()?.list_namespaces_page(tenant_id, page).await
    }

    pub async fn create_namespace(&self, namespace: Namespace) -> StoreResult<Namespace> {
        writes::create_namespace(self.port(), namespace).await
    }

    pub async fn delete_namespace(&self, key: &NamespaceKey) -> StoreResult<()> {
        writes::delete_namespace(self.port(), key).await
    }

    pub async fn namespace_snapshot(&self) -> StoreResult<Snapshot<Namespace>> {
        self.applied()?.namespace_snapshot().await
    }

    pub async fn namespace_changes(&self, since: u64) -> StoreResult<ChangeSet<NamespaceChange>> {
        self.applied()?.namespace_changes(since).await
    }

    pub async fn list_streams(&self, tenant_id: &str, namespace: &str) -> StoreResult<Vec<Stream>> {
        self.applied()?.list_streams(tenant_id, namespace).await
    }

    /// Number of streams currently held by `tenant_id` across all namespaces.
    pub async fn count_tenant_streams(&self, tenant_id: &str) -> StoreResult<usize> {
        self.applied()?.count_tenant_streams(tenant_id).await
    }

    /// A namespace's streams in name order, one page at a time.
    pub async fn list_streams_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Stream>> {
        self.applied()?
            .list_streams_page(tenant_id, namespace, page)
            .await
    }

    pub async fn get_stream(&self, key: &StreamKey) -> StoreResult<Stream> {
        self.applied()?.get_stream(key).await
    }

    /// The streams among `keys` whose routing is not modulo. A stream that is
    /// missing, or modulo, is left out, which is how every caller reads it.
    ///
    /// The shard-assignment feeds call this per answer, so a store that pays
    /// per query answers it in one.
    pub async fn stream_routings(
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

    pub async fn create_stream(&self, stream: Stream) -> StoreResult<Stream> {
        writes::create_stream(self.port(), stream).await
    }

    pub async fn patch_stream(
        &self,
        key: &StreamKey,
        patch: StreamPatchRequest,
    ) -> StoreResult<Stream> {
        writes::patch_stream(self.port(), key, patch).await
    }

    pub async fn delete_stream(&self, key: &StreamKey) -> StoreResult<()> {
        writes::delete_stream(self.port(), key).await
    }

    pub async fn stream_snapshot(&self) -> StoreResult<Snapshot<Stream>> {
        self.applied()?.stream_snapshot().await
    }

    /// Every stream tombstone. Each records a delete for good, so it may be
    /// read apart from the snapshot it is served with.
    pub async fn stream_tombstones(&self) -> StoreResult<Vec<crate::model::StreamTombstone>> {
        self.applied()?.stream_tombstones().await
    }

    pub async fn stream_changes(&self, since: u64) -> StoreResult<ChangeSet<StreamChange>> {
        self.applied()?.stream_changes(since).await
    }

    /// Every stream delete whose deleted incarnation's Raft groups may still
    /// commit, ordered by name. Its name is refused to a create meanwhile.
    pub async fn stream_delete_fences(&self) -> StoreResult<Vec<crate::model::StreamDeleteFence>> {
        self.applied()?.stream_delete_fences().await
    }

    /// [`Self::stream_delete_fences`] as of every write committed before the
    /// call, including one this instance forwarded and has not applied. A
    /// delete reads this before it answers.
    pub async fn confirmed_delete_fences(
        &self,
    ) -> StoreResult<Vec<crate::model::StreamDeleteFence>> {
        let answer = self.port.ask_leader(LeaderRequest::DeleteFences).await?;
        let level = match answer {
            None => self.port.group_level().await?,
            Some(_) => STREAM_FENCE_LEVEL,
        };
        fences_from(answer, level)
    }

    /// Record that `node_id` holds no member of `incarnation` of `key`, a
    /// stream or cache of `kind` (a cache's name as `stream`), and opens none
    /// again. Returns whether that incarnation's delete has no
    /// fence left.
    pub async fn record_stream_stopped(
        &self,
        node_id: &str,
        kind: crate::model::ShardKind,
        key: &StreamKey,
        incarnation: u64,
    ) -> StoreResult<bool> {
        writes::record_stream_stopped(self.port(), node_id, kind, key, incarnation).await
    }

    pub async fn list_caches(&self, tenant_id: &str, namespace: &str) -> StoreResult<Vec<Cache>> {
        self.applied()?.list_caches(tenant_id, namespace).await
    }

    /// A namespace's caches in name order, one page at a time.
    pub async fn list_caches_page(
        &self,
        tenant_id: &str,
        namespace: &str,
        page: PageRequest<String>,
    ) -> StoreResult<Page<Cache>> {
        self.applied()?
            .list_caches_page(tenant_id, namespace, page)
            .await
    }

    pub async fn get_cache(&self, key: &CacheKey) -> StoreResult<Cache> {
        self.applied()?.get_cache(key).await
    }

    pub async fn create_cache(&self, cache: Cache) -> StoreResult<Cache> {
        writes::create_cache(self.port(), cache).await
    }

    pub async fn patch_cache(
        &self,
        key: &CacheKey,
        patch: CachePatchRequest,
    ) -> StoreResult<Cache> {
        writes::patch_cache(self.port(), key, patch).await
    }

    pub async fn delete_cache(&self, key: &CacheKey) -> StoreResult<()> {
        writes::delete_cache(self.port(), key).await
    }

    pub async fn cache_snapshot(&self) -> StoreResult<Snapshot<Cache>> {
        self.applied()?.cache_snapshot().await
    }

    /// Every cache tombstone, as [`Self::stream_tombstones`] for streams.
    pub async fn cache_tombstones(&self) -> StoreResult<Vec<crate::model::CacheTombstone>> {
        self.applied()?.cache_tombstones().await
    }

    /// Every stream name ever deleted on this store, which a create refuses
    /// before `stream_incarnations` is finalized (#1447). For an export.
    pub async fn deleted_stream_names(&self) -> StoreResult<Vec<StreamKey>> {
        self.applied()?.deleted_stream_names().await
    }

    /// As [`Self::deleted_stream_names`], for caches.
    pub async fn deleted_cache_names(&self) -> StoreResult<Vec<CacheKey>> {
        self.applied()?.deleted_cache_names().await
    }

    pub async fn cache_changes(&self, since: u64) -> StoreResult<ChangeSet<CacheChange>> {
        self.applied()?.cache_changes(since).await
    }

    /// Create every stream and cache in one write: all of them, or none.
    ///
    /// `NotFound` when an item's namespace does not exist, and `Conflict` when
    /// one already exists or the batch names it twice. Either way nothing is
    /// written. Returns the streams and caches as stored, with the
    /// incarnations the store gave them.
    pub async fn create_resources(
        &self,
        streams: Vec<Stream>,
        caches: Vec<Cache>,
    ) -> StoreResult<(Vec<Stream>, Vec<Cache>)> {
        writes::create_resources(self.port(), streams, caches).await
    }

    /// Whether a stream create may carry a proposed incarnation. Only a Raft
    /// group with a member below the metadata level that stores one answers
    /// no.
    pub async fn takes_incarnation_proposals(&self) -> bool {
        self.port.cluster_version().await >= INCARNATION_LEVEL
    }

    /// [`Self::takes_incarnation_proposals`], for a cache create.
    pub async fn takes_cache_incarnation_proposals(&self) -> bool {
        self.port.cluster_version().await >= CACHE_INCARNATION_LEVEL
    }

    /// Whether [`Self::create_resources`] can be used yet. Only a Raft group
    /// part-way through an upgrade answers no. An error when the level
    /// cannot be read, such as a leader that cannot confirm its term.
    pub async fn create_resources_ready(&self) -> StoreResult<bool> {
        let needs = MetaCommand::CreateResources {
            streams: Vec::new(),
            caches: Vec::new(),
            incarnations: false,
            names: false,
            needs_identity: false,
        }
        .version();
        Ok(self.port.group_level().await? >= needs)
    }

    /// Whether every control-plane member runs this build's metadata level.
    /// Only a Raft group with a member that is older, or has not answered,
    /// answers no.
    pub async fn every_member_current(&self) -> bool {
        self.port.cluster_version().await >= command::METADATA_VERSION
    }

    pub async fn tenant_exists(&self, tenant_id: &str) -> StoreResult<bool> {
        self.gated()?.tenant_exists(tenant_id).await
    }

    pub async fn namespace_exists(&self, key: &NamespaceKey) -> StoreResult<bool> {
        self.gated()?.namespace_exists(key).await
    }
}
