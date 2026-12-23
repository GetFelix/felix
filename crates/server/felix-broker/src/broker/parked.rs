//! Streams the control plane lists that are not registered here yet, because
//! their tenant's encryption key is unavailable.
//!
//! A lookup of one answers [`BrokerError::TenantKeyUnavailable`], which a
//! client retries. "Not found" would tell it the stream does not exist.

use super::Broker;
use super::keys::{StreamKey, StreamKeyRef};
use super::metadata::StreamMetadata;
use crate::error::{BrokerError, Result};

type ParkedStreams = hashbrown::HashMap<StreamKey, StreamMetadata, ahash::RandomState>;

impl Broker {
    /// Keep `metadata` for a stream that could not be registered because its
    /// tenant's key is unavailable. Its topic mount routes meanwhile. `true`
    /// if the stream was not parked already.
    pub async fn park_stream(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        metadata: StreamMetadata,
    ) -> bool {
        let key = StreamKey::new(tenant_id, namespace, stream);
        let streams = self.streams.write().await;
        if !streams.contains_key(&key) {
            self.mounts.set(&key, metadata.mount.as_deref());
        }
        let before = self.parked_mut().insert(key, metadata.clone());
        // Not on every retry: each change rewrites the saved view.
        if before.as_ref() != Some(&metadata) {
            self.catalog_changed();
        }
        before.is_none()
    }

    /// Forget a parked stream: it registered, or it was deleted.
    pub async fn unpark_stream(&self, tenant_id: &str, namespace: &str, stream: &str) {
        self.retain_parked_streams(|t, n, s| (t, n, s) != (tenant_id, namespace, stream))
            .await;
    }

    /// Forget the parked streams that `keep`, given a tenant, namespace and
    /// stream, is false for.
    pub async fn retain_parked_streams(&self, keep: impl Fn(&str, &str, &str) -> bool) {
        if self.parked().is_empty() {
            return;
        }
        // Held so a lookup finds a stream that just registered in one place
        // or the other, and because it guards the mounts.
        let streams = self.streams.write().await;
        self.parked_mut().retain(|key, _| {
            let kept = keep(&key.tenant_id, &key.namespace, &key.stream);
            if !kept && !streams.contains_key(key) {
                self.mounts.set(key, None);
            }
            kept
        });
    }

    /// Every parked stream, as `(tenant, namespace, stream, metadata)`, sorted.
    pub fn parked_streams(&self) -> Vec<(String, String, String, StreamMetadata)> {
        let mut parked: Vec<_> = self
            .parked()
            .iter()
            .map(|(key, metadata)| {
                (
                    key.tenant_id.clone(),
                    key.namespace.clone(),
                    key.stream.clone(),
                    metadata.clone(),
                )
            })
            .collect();
        parked.sort_by(|a, b| (&a.0, &a.1, &a.2).cmp(&(&b.0, &b.1, &b.2)));
        parked
    }

    /// What a stream was created with, registered here or parked. `None`
    /// means this broker knows of no such stream.
    pub async fn listed_stream(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
    ) -> Option<StreamMetadata> {
        let key = StreamKeyRef::new(tenant_id, namespace, stream);
        let streams = self.streams.read().await;
        streams
            .get(&key)
            .cloned()
            .or_else(|| self.parked().get(&key).cloned())
    }

    /// [`Self::tenant_streams`] with the parked ones.
    pub async fn tenant_listed_streams(
        &self,
        tenant_id: &str,
    ) -> Vec<(String, String, StreamMetadata)> {
        let streams = self.streams.read().await;
        let parked = self.parked();
        let mut listed: Vec<_> = streams
            .iter()
            .chain(parked.iter().filter(|(key, _)| !streams.contains_key(*key)))
            .filter(|(key, _)| key.tenant_id == tenant_id)
            .map(|(key, metadata)| (key.namespace.clone(), key.stream.clone(), metadata.clone()))
            .collect();
        listed.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        listed
    }

    /// The metadata of a stream whose shard is about to open.
    pub(super) async fn registered_stream(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        shard: u32,
    ) -> Result<StreamMetadata> {
        let key = StreamKeyRef::new(tenant_id, namespace, stream);
        let streams = self.streams.read().await;
        if let Some(metadata) = streams.get(&key) {
            return Ok(metadata.clone());
        }
        let parked = self.parked().get(&key).map(|metadata| metadata.shards);
        match parked {
            Some(shards) if shard < shards.max(1) => Err(BrokerError::TenantKeyUnavailable(
                format!("stream {stream} opens once its tenant's key arrives"),
            )),
            _ => Err(BrokerError::StreamNotFound {
                tenant_id: tenant_id.to_string(),
                namespace: namespace.to_string(),
                stream: stream.to_string(),
            }),
        }
    }

    fn parked(&self) -> std::sync::RwLockReadGuard<'_, ParkedStreams> {
        self.parked_streams
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The caller holds the streams write lock.
    fn parked_mut(&self) -> std::sync::RwLockWriteGuard<'_, ParkedStreams> {
        self.parked_streams
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests;
