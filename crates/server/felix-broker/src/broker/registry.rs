//! Tenant, namespace, stream and cache registries.
//!
//! These maps mirror control-plane state and gate every data-path operation.
//! Lock order is tenants -> namespaces -> streams -> topics; keep it that way.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use ahash::RandomState;
use hashbrown::HashMap;

use super::Broker;
use super::keys::{
    CacheKey, CacheKeyRef, NamespaceKey, NamespaceKeyRef, StreamKey, StreamKeyRef, TopicKey,
    TopicKeyRef,
};
use super::metadata::{CacheMetadata, ConsistencyLevel, StreamMetadata};
use crate::error::{BrokerError, Result};
use crate::stream::StreamState;

impl Broker {
    /// Register a tenant. `false` if it was already registered.
    pub async fn register_tenant(&self, tenant_id: impl Into<String>) -> Result<bool> {
        let tenant_id = tenant_id.into();
        let mut guard = self.tenants.write().await;
        // Fast-path guard: no-op if tenant already exists.
        if guard.contains_key(&tenant_id) {
            return Ok(false);
        }
        guard.insert(tenant_id.clone(), ());
        drop(guard);
        if let Some(hook) = self.tenant_added.get() {
            (hook.0)(&tenant_id);
        }
        Ok(true)
    }

    /// Whether a tenant is registered.
    pub async fn tenant_exists(&self, tenant_id: &str) -> bool {
        self.tenants.read().await.contains_key(tenant_id)
    }

    /// Every registered tenant, in no particular order.
    pub async fn tenant_ids(&self) -> Vec<String> {
        self.tenants.read().await.keys().cloned().collect()
    }

    /// Remove a tenant. `false` if it was not registered.
    pub async fn remove_tenant(&self, tenant_id: &str) -> Result<bool> {
        let mut guard = self.tenants.write().await;
        // Fast-path guard: no-op if tenant doesn't even exist.
        if !guard.contains_key(tenant_id) {
            return Ok(false);
        }
        let removed = guard.remove(tenant_id).is_some();
        drop(guard);
        if removed && let Some(hook) = self.tenant_removed.get() {
            (hook.0)(tenant_id);
        }
        Ok(removed)
    }

    /// Register a namespace under a registered tenant. `false` if it was
    /// already registered.
    pub async fn register_namespace(
        &self,
        tenant_id: impl Into<String>,
        namespace: impl Into<String>,
    ) -> Result<bool> {
        let tenant_id = tenant_id.into();
        let namespace = namespace.into();
        // Fast-path guard: reject unknown tenant before creating namespace.
        if !self.tenants.read().await.contains_key(&tenant_id) {
            return Err(BrokerError::TenantNotFound(tenant_id));
        }
        let key = NamespaceKey::new(tenant_id, namespace);
        let mut guard = self.namespaces.write().await;
        // Fast-path guard: no-op if namespace already exists.
        if guard.contains_key(&key) {
            return Ok(false);
        }
        guard.insert(key, ());
        Ok(true)
    }

    /// Remove a namespace. `false` if it was not registered.
    pub async fn remove_namespace(&self, tenant_id: &str, namespace: &str) -> Result<bool> {
        let key = NamespaceKey::new(tenant_id, namespace);
        let mut guard = self.namespaces.write().await;
        // Fast-path guard: no-op if namespace doesn't even exist.
        if !guard.contains_key(&key) {
            return Ok(false);
        }
        Ok(guard.remove(&key).is_some())
    }

    /// Whether the tenant and the namespace are both registered.
    pub async fn namespace_exists(&self, tenant_id: &str, namespace: &str) -> bool {
        if !self.tenants.read().await.contains_key(tenant_id) {
            return false;
        }
        self.namespaces
            .read()
            .await
            .contains_key(&NamespaceKeyRef::new(tenant_id, namespace))
    }

    /// Register a stream, or refresh a registered one's metadata.
    ///
    /// A durable stream's log is opened and its replay ring refilled before
    /// the stream becomes visible. Changing durability in place is refused.
    pub async fn register_stream(
        &self,
        tenant_id: impl Into<String>,
        namespace: impl Into<String>,
        stream: impl Into<String>,
        mut metadata: StreamMetadata,
    ) -> Result<()> {
        // Fast-path guard: reject unknown scopes before attempting to create the stream.
        let tenant_id = tenant_id.into();
        let namespace = namespace.into();
        let stream = stream.into();
        if !self.tenants.read().await.contains_key(&tenant_id) {
            return Err(BrokerError::TenantNotFound(tenant_id));
        }
        let namespace_key = NamespaceKey::new(tenant_id.clone(), namespace.clone());
        // Fast-path guard: reject unknown namespace.
        if !self.namespaces.read().await.contains_key(&namespace_key) {
            return Err(BrokerError::NamespaceNotFound {
                tenant_id,
                namespace,
            });
        }
        let key = StreamKey::new(tenant_id, namespace, stream);

        // A durability change of the stream registered is refused before
        // anything is written; another incarnation is a new stream, which may
        // differ.
        if let Some(existing) = self.streams.read().await.get(&key)
            && (metadata.incarnation == existing.incarnation || metadata.incarnation == 0)
            && existing.durable != metadata.durable
        {
            return Err(Self::durability_change_error(&key, existing, &metadata));
        }

        // Before anything opens: which incarnation's logs this registration
        // means, with any other incarnation this broker holds out of service.
        let previous = self
            .streams
            .read()
            .await
            .get(&key)
            .map(|existing| existing.incarnation);
        match self.settle_incarnation(&key, previous, &metadata).await? {
            Some(incarnation) => metadata.incarnation = incarnation,
            // Refused; the stream stays as it is.
            None => return Ok(()),
        }

        // Before any shard opens, so each opens under its stream's bounds; on
        // an update it also reaches the shards already open.
        if metadata.durable
            && let Some(storage) = &self.durable_storage
        {
            storage.set_stream_retention(
                &key.tenant_id,
                &key.namespace,
                &key.stream,
                metadata.retention,
            )?;
            // Held before anything is acknowledged under `Quorum`, and before
            // a shard opens. Only on a change: a shard with no follower has
            // its hold lifted by replication, and a resync must not put it
            // back.
            let previous = self
                .streams
                .read()
                .await
                .get(&key)
                .map(|existing| existing.consistency);
            if previous != Some(metadata.consistency) {
                storage
                    .set_stream_retention_hold(
                        &key.tenant_id,
                        &key.namespace,
                        &key.stream,
                        metadata.consistency == ConsistencyLevel::Quorum,
                    )
                    .await?;
            }
        }

        // Cursor sequence numbers and durable offsets share one identity. An
        // existing ephemeral stream may already have cursor history that was
        // never written to disk, so toggling durability in place would make
        // those two sequences disagree. Require an explicit remove/recreate,
        // which also invalidates old handles and subscriptions.
        if let Some(existing) = self.streams.read().await.get(&key)
            && existing.durable != metadata.durable
        {
            return Err(Self::durability_change_error(&key, existing, &metadata));
        }

        // Everything fallible happens before the stream is registered.
        //
        // Opening the log and refilling the replay ring both read from disk and
        // both can fail. Registering first and hydrating after left a window
        // where a durable stream was already publishable with an empty ring: a
        // hydration failure meant the stream existed, accepted writes, and
        // answered `CursorTooOld` for every pre-restart cursor, with nothing
        // upstream aware that it was never initialised.
        //
        // The loop exists because the state has to be built without holding the
        // registry locks — hydration awaits — so another registration can win
        // the race in between. The retry then takes the fast path.
        loop {
            // Nothing to build: shard 0 is live, or the stream's engine opens
            // each shard, shard 0 included.
            //
            // Registration opens shard 0 only. A broker opens the other shards
            // of a stream when it is asked to serve one, because it may own any
            // subset of them and opening all of them would create a log per
            // shard on every broker in the cluster.
            let topic = TopicKey::new(&key.tenant_id, &key.namespace, &key.stream, 0);
            // Its own statement, so the guard is gone before `streams` is
            // waited for, against the lock order.
            let live = self.topics.read().await.contains_key(&topic);
            if live || (metadata.durable && self.engines_open_durable_streams()) {
                let mut streams = self.streams.write().await;
                if let Some(existing) = streams.get(&key)
                    && existing.durable != metadata.durable
                {
                    return Err(Self::durability_change_error(&key, existing, &metadata));
                }
                apply_consistency(&*self.topics.read().await, &key, &metadata);
                self.mounts.set(&key, metadata.mount.as_deref());
                self.set_in_memory(&key, !metadata.durable);
                streams.insert(key, metadata);
                self.catalog_changed();
                return Ok(());
            }

            let durable = self
                .open_durable_log(&key.tenant_id, &key.namespace, &key.stream, 0, &metadata)
                .await?;
            let handle_id = self.next_stream_handle.fetch_add(1, Ordering::Relaxed);
            let state = StreamState::new(
                handle_id,
                self.topic_capacity,
                self.subscriber_queue_policy,
                self.subscriber_queue_bytes.clone(),
                &self.ring_bytes,
                durable,
                metadata.consistency,
            );
            let state = state
                .of_tenant(&key.tenant_id)
                .of_incarnation(metadata.incarnation);
            let state = Arc::new(state);
            self.bind_reads(&state, &topic);
            self.hydrate_durable_stream(&state).await?;

            // Keep the documented registry lock order: streams before topics.
            let mut streams = self.streams.write().await;
            if let Some(existing) = streams.get(&key)
                && existing.durable != metadata.durable
            {
                return Err(Self::durability_change_error(&key, existing, &metadata));
            }
            let mut topics = self.topics.write().await;
            if topics.contains_key(&topic) {
                // Lost the race while hydrating; the winner's state is the live
                // one, so discard this one and take the fast path.
                drop(topics);
                drop(streams);
                continue;
            }
            topics.insert(topic, state);
            // This broker may have been serving other shards without shard 0.
            apply_consistency(&topics, &key, &metadata);
            self.mounts.set(&key, metadata.mount.as_deref());
            self.set_in_memory(&key, !metadata.durable);
            streams.insert(key.clone(), metadata);
            self.catalog_changed();
            return Ok(());
        }
    }

    /// Remove a stream and every shard of it this broker holds. Handles to it
    /// stop working, its subscriptions end, each told the stream was deleted,
    /// and its records, group positions and dead letters on this broker are
    /// deleted. For an operator or a tool: the caller is the evidence.
    ///
    /// A stream still registered is removed even when its tenant or namespace
    /// was removed first, as a cascading delete does.
    pub async fn remove_stream(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<bool> {
        let key = StreamKey::new(tenant_id, namespace, stream);
        if !self.streams.read().await.contains_key(&key) {
            // Fast-path guard: reject unknown scopes.
            if !self.tenants.read().await.contains_key(tenant_id) {
                return Err(BrokerError::TenantNotFound(tenant_id.to_string()));
            }
            self.assert_namespace_exists(tenant_id, namespace).await?;
        }
        self.remove_registered(&key).await
    }

    /// Apply the control plane's delete of a stream. With `incarnation`, the
    /// change names the stream it deleted, so it and every earlier
    /// incarnation of the name are gone: see [`Broker::delete_stream_through`].
    /// Without, it is the delete of a stream from before incarnations, which
    /// unregisters it and keeps its data; see `Broker::close_unincarnated`.
    pub async fn remove_stream_from_catalog(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        incarnation: Option<u64>,
    ) -> Result<bool> {
        match incarnation {
            Some(through) => {
                self.delete_stream_through(tenant_id, namespace, stream, through)
                    .await
            }
            None => {
                self.close_unincarnated(&StreamKey::new(tenant_id, namespace, stream))
                    .await
            }
        }
    }

    /// Unregister `key` and end everything reading it, returning what was
    /// registered. Its logs and data are the caller's to close or delete.
    pub(super) async fn drop_stream(&self, key: &StreamKey) -> Option<StreamMetadata> {
        let metadata = {
            let mut streams = self.streams.write().await;
            let metadata = streams.remove(key)?;
            self.mounts.set(key, None);
            self.set_in_memory(key, false);
            self.catalog_changed();
            metadata
        };
        let mut topics = self.topics.write().await;
        // Every shard of the stream, not just the one registration opened:
        // a broker may have been asked to serve several.
        topics.retain(|topic, state| {
            let same_stream = topic.tenant_id == key.tenant_id
                && topic.namespace == key.namespace
                && topic.stream == key.stream;
            if same_stream {
                state.deactivate();
                state.end_subscribers(Some(crate::handoff::Ending::Deleted));
            }
            !same_stream
        });
        Some(metadata)
    }

    /// Whether the stream and its tenant and namespace are all registered.
    pub async fn stream_exists(&self, tenant_id: &str, namespace: &str, stream: &str) -> bool {
        // Scope checks are in-memory and intended for per-request enforcement.
        if !self.tenants.read().await.contains_key(tenant_id) {
            return false;
        }
        if !self
            .namespaces
            .read()
            .await
            .contains_key(&NamespaceKeyRef::new(tenant_id, namespace))
        {
            return false;
        }
        self.streams
            .read()
            .await
            .contains_key(&StreamKeyRef::new(tenant_id, namespace, stream))
    }

    /// Register a cache, or replace a registered one's metadata.
    pub async fn register_cache(
        &self,
        tenant_id: impl Into<String>,
        namespace: impl Into<String>,
        cache: impl Into<String>,
        mut metadata: CacheMetadata,
    ) -> Result<()> {
        // Fast-path guard: reject unknown scopes before attempting to create the cache.
        let tenant_id = tenant_id.into();
        let namespace = namespace.into();
        let cache = cache.into();
        if !self.tenants.read().await.contains_key(&tenant_id) {
            return Err(BrokerError::TenantNotFound(tenant_id));
        }
        let namespace_key = NamespaceKey::new(tenant_id.clone(), namespace.clone());
        if !self.namespaces.read().await.contains_key(&namespace_key) {
            return Err(BrokerError::NamespaceNotFound {
                tenant_id,
                namespace,
            });
        }
        let key = CacheKey::new(tenant_id, namespace, cache);
        // Before anything opens: which incarnation's logs this registration
        // means, with any other incarnation this broker holds out of service.
        let previous = self
            .caches
            .read()
            .await
            .get(&key)
            .map(|existing| existing.incarnation);
        match self
            .settle_cache_incarnation(&key, previous, &metadata)
            .await?
        {
            Some(incarnation) => metadata.incarnation = incarnation,
            // Refused; the cache stays as it is.
            None => return Ok(()),
        }
        // Held before a write is acknowledged under `Quorum`; only on a
        // change, as for a stream.
        let previous = self
            .caches
            .read()
            .await
            .get(&key)
            .map(|existing| existing.consistency);
        if previous != Some(metadata.consistency) {
            self.cache
                .set_retention_hold(
                    &key.tenant_id,
                    &key.namespace,
                    &key.cache,
                    metadata.consistency == ConsistencyLevel::Quorum,
                )
                .await
                .map_err(BrokerError::from)?;
        }
        self.caches.write().await.insert(key, metadata);
        self.catalog_changed();
        Ok(())
    }

    /// Remove a cache and delete its entries and counters on this broker.
    /// `false` if it was not registered. For an operator or a tool: the
    /// caller is the evidence. The control plane's deletes go through
    /// [`Broker::remove_cache_from_catalog`].
    ///
    /// A cache still registered is removed even when its tenant or namespace
    /// was removed first, as a cascading delete does.
    pub async fn remove_cache(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
    ) -> Result<bool> {
        let key = CacheKey::new(tenant_id, namespace, cache);
        if !self.caches.read().await.contains_key(&key) {
            // Fast-path guard: reject unknown scopes.
            if !self.tenants.read().await.contains_key(tenant_id) {
                return Err(BrokerError::TenantNotFound(tenant_id.to_string()));
            }
            self.assert_namespace_exists(tenant_id, namespace).await?;
        }
        self.remove_registered_cache(&key).await
    }

    /// Whether the cache and its tenant and namespace are all registered.
    pub async fn cache_exists(&self, tenant_id: &str, namespace: &str, cache: &str) -> bool {
        if !self.tenants.read().await.contains_key(tenant_id) {
            return false;
        }
        if !self
            .namespaces
            .read()
            .await
            .contains_key(&NamespaceKeyRef::new(tenant_id, namespace))
        {
            return false;
        }
        self.caches
            .read()
            .await
            .contains_key(&CacheKeyRef::new(tenant_id, namespace, cache))
    }

    /// The consistency a registered stream asked for, or `None` if the stream
    /// is not registered here.
    pub async fn stream_consistency(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Option<ConsistencyLevel> {
        self.streams
            .read()
            .await
            .get(&StreamKeyRef::new(tenant_id, namespace, stream))
            .map(|metadata| metadata.consistency)
    }

    /// What a registered cache was created with, or `None` if it is not
    /// registered here.
    pub async fn cache_metadata(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
    ) -> Option<CacheMetadata> {
        self.caches
            .read()
            .await
            .get(&CacheKeyRef::new(tenant_id, namespace, cache))
            .cloned()
    }

    /// Every registered cache, as `(tenant, namespace, cache, metadata)`.
    pub async fn registered_caches(&self) -> Vec<(String, String, String, CacheMetadata)> {
        self.caches
            .read()
            .await
            .iter()
            .map(|(key, metadata)| {
                (
                    key.tenant_id.clone(),
                    key.namespace.clone(),
                    key.cache.clone(),
                    metadata.clone(),
                )
            })
            .collect()
    }

    /// Every stream registered for a tenant, as `(namespace, stream, metadata)`,
    /// sorted by namespace then stream.
    pub async fn tenant_streams(&self, tenant_id: &str) -> Vec<(String, String, StreamMetadata)> {
        let mut streams: Vec<_> = self
            .streams
            .read()
            .await
            .iter()
            .filter(|(key, _)| key.tenant_id == tenant_id)
            .map(|(key, metadata)| (key.namespace.clone(), key.stream.clone(), metadata.clone()))
            .collect();
        streams.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        streams
    }

    /// What a registered stream was created with, or `None` if it is not
    /// registered here.
    pub async fn stream_metadata(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Option<StreamMetadata> {
        self.streams
            .read()
            .await
            .get(&StreamKeyRef::new(tenant_id, namespace, stream))
            .cloned()
    }

    /// Whether a stream is registered here as in memory (`durable: false`).
    /// `false` for a durable stream and for one not registered here. Reads no
    /// async lock, so a log open can ask it on every call.
    pub fn stream_in_memory(&self, tenant_id: &str, namespace: &str, stream: &str) -> bool {
        self.in_memory_streams
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(&StreamKeyRef::new(tenant_id, namespace, stream))
    }

    /// Keep `in_memory_streams` in step with `streams`. The caller holds the
    /// streams write lock.
    fn set_in_memory(&self, key: &StreamKey, in_memory: bool) {
        let mut set = self
            .in_memory_streams
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if in_memory {
            set.insert(key.clone());
        } else {
            set.remove(key);
        }
    }

    /// The consistency a registered cache asked for, or `None` if the cache is
    /// not registered here.
    pub async fn cache_consistency(
        &self,
        tenant_id: &str,
        namespace: &str,
        cache: &str,
    ) -> Option<ConsistencyLevel> {
        self.caches
            .read()
            .await
            .get(&CacheKeyRef::new(tenant_id, namespace, cache))
            .map(|metadata| metadata.consistency)
    }

    fn durability_change_error(
        key: &StreamKey,
        current: &StreamMetadata,
        requested: &StreamMetadata,
    ) -> BrokerError {
        BrokerError::DurabilityChangeRequiresRecreate {
            tenant_id: key.tenant_id.clone(),
            namespace: key.namespace.clone(),
            stream: key.stream.clone(),
            current: current.durable,
            requested: requested.durable,
        }
    }

    /// It is up to the caller to check for the error or not.
    async fn assert_namespace_exists(&self, tenant_id: &str, namespace: &str) -> Result<()> {
        if !self
            .namespaces
            .read()
            .await
            .contains_key(&NamespaceKeyRef::new(tenant_id, namespace))
        {
            return Err(BrokerError::NamespaceNotFound {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
            });
        }

        Ok(())
    }
}

/// Give every open shard of the stream its consistency level, which the
/// publish path reads from the shard's own state.
///
/// The caller holds `streams` for writing until the metadata is in the map.
/// `install_stream_state` holds it for reading across its insert, so a shard
/// being opened is either seen here or takes the new level itself.
fn apply_consistency(
    topics: &HashMap<TopicKey, Arc<StreamState>, RandomState>,
    key: &StreamKey,
    metadata: &StreamMetadata,
) {
    for shard in 0..metadata.shards.max(1) {
        let topic = TopicKeyRef::new(&key.tenant_id, &key.namespace, &key.stream, shard);
        if let Some(state) = topics.get(&topic)
            && state.incarnation == metadata.incarnation
        {
            state.set_consistency(metadata.consistency);
        }
    }
}

#[cfg(test)]
mod tests;
