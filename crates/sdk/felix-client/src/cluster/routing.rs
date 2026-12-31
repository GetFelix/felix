//! The owner cache: which broker to send a shard's publishes to, learned
//! from acks that say the publish was forwarded.

use std::sync::Arc;

use anyhow::Result;
use bytes::Bytes;
use tokio::time::Instant;

use super::{Client, Owner, ShardKey, StreamKey};
use crate::publish::Width;

impl Client {
    /// Which shard a routing key resolves to, using the same function the
    /// broker routes with (`felix_wire::routing::shard_for_routing`) and the
    /// stream's own mapping.
    ///
    /// The width and mapping come from `widths`. A broker that cannot answer
    /// -- one predating `FEATURE_STREAM_SHARDS` -- yields shard 0, which is
    /// the safe answer: everything shares one cache entry and the worst case
    /// is the forwarding this exists to avoid.
    pub(super) async fn shard_of(&self, key: &StreamKey, routing_key: Option<&[u8]>) -> u32 {
        let Some(routing_key) = routing_key else {
            return 0;
        };
        self.widths
            .shard_of(&key.0, &key.1, &key.2, routing_key)
            .await
            .0
    }

    /// The shard `key` resolves to and the stream's width, or `None` if the
    /// broker has not said by `deadline`. The question stays open, so a later
    /// publish finds the answer.
    pub(super) async fn width_by(
        &self,
        deadline: Option<Instant>,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        key: &Bytes,
    ) -> Option<(u32, Arc<Width>)> {
        self.widths
            .shard_of_by(deadline, tenant_id, namespace, stream, key)
            .await
    }

    /// Drop the stream's width when a publish to it says the width may be
    /// stale, so the next keyed publish asks again.
    pub(super) fn forget_width_if_stale<T>(
        &self,
        tenant_id: &str,
        namespace: &str,
        stream: &str,
        outcome: &Result<T>,
    ) {
        if let Err(err) = outcome
            && crate::publish::width_went_stale(err)
        {
            self.widths.forget(tenant_id, namespace, stream);
            self.discovery.mark_stale(&(
                tenant_id.to_string(),
                namespace.to_string(),
                stream.to_string(),
            ));
        }
    }

    /// Record where a shard's publishes should go next time.
    ///
    /// Inserts the owner before connecting so concurrent publishes share the
    /// single connection attempt via `Owner.client` rather than continuing to
    /// forward while the handshake runs.
    ///
    /// A failure to connect is not an error: `connect_owner` forgets the
    /// unreachable owner, and publishes keep forwarding. That is the whole
    /// safety property of this cache -- it is an optimisation over a path that
    /// already works.
    #[cfg(test)]
    pub(super) async fn remember_owner(
        &self,
        key: ShardKey,
        owner: felix_wire::binary::PublishOwner,
        // The width the shard number was worked out by, if keyed.
        width: Option<(u32, felix_wire::routing::ShardRouting)>,
    ) {
        self.remember_owner_by(key, owner, width, None).await;
    }

    /// Record where a shard's publishes should go next time, waiting for the
    /// connection attempt at most until `deadline` (leaving it running for
    /// later publishes if `deadline` passes first).
    pub(super) async fn remember_owner_by(
        &self,
        key: ShardKey,
        owner: felix_wire::binary::PublishOwner,
        // The width the shard number was worked out by, if keyed.
        width: Option<(u32, felix_wire::routing::ShardRouting)>,
        deadline: Option<Instant>,
    ) {
        // Nowhere to route to. The cluster has not been told where clients
        // reach this broker, the same gap `NotLeader` has.
        let Some(addr) = owner.addr.as_deref() else {
            return;
        };
        let Some(addr) = self.resolve(addr).await else {
            return;
        };

        let cached = {
            let mut owners = self.owners.write().await;
            if let Some(existing) = owners.get(&key) {
                if existing.node_id == owner.node_id
                    && existing.addr == addr
                    && existing.generation == owner.generation
                    && existing.width == width
                {
                    // Same owner already cached (possibly still connecting):
                    // share its `Once` instead of replacing it.
                    Arc::clone(existing)
                } else if !replaces(existing, &owner, width) {
                    // A stale answer must not replace a fresher one.
                    return;
                } else {
                    tracing::debug!(
                        owner = %owner.node_id,
                        %addr,
                        generation = owner.generation,
                        "routing this stream's publishes to the shard owner",
                    );
                    let entry = Arc::new(Owner {
                        node_id: owner.node_id,
                        generation: owner.generation,
                        addr,
                        client: Arc::default(),
                        width,
                    });
                    owners.insert(key.clone(), Arc::clone(&entry));
                    entry
                }
            } else {
                tracing::debug!(
                    owner = %owner.node_id,
                    %addr,
                    generation = owner.generation,
                    "routing this stream's publishes to the shard owner",
                );
                let entry = Arc::new(Owner {
                    node_id: owner.node_id,
                    generation: owner.generation,
                    addr,
                    client: Arc::default(),
                    width,
                });
                owners.insert(key.clone(), Arc::clone(&entry));
                entry
            }
        };

        let _ = self.discovery.connect_owner(&key, &cached, deadline).await;
    }

    /// The owner a publish routed to did not answer or may no longer own the
    /// shard. Forget it only if it is still the cached entry so a late failure
    /// from an older owner cannot evict a fresher one learned meanwhile.
    pub(super) async fn forget_owner(
        &self,
        key: &ShardKey,
        owner: &Arc<Owner>,
        err: anyhow::Error,
    ) -> anyhow::Error {
        self.forget_owner_if_same(key, owner).await;
        err.context(format!(
            "publish to shard {}'s owner {} failed; forgetting it and \
             forwarding the next one",
            key.3, owner.node_id
        ))
    }

    /// Remove `owner` from `self.owners` only if it is still the entry stored
    /// for `key`, marking the stream's discovery snapshot stale when removed.
    pub(super) async fn forget_owner_if_same(&self, key: &ShardKey, owner: &Arc<Owner>) {
        let removed = {
            let mut owners = self.owners.write().await;
            if owners
                .get(key)
                .is_some_and(|current| Arc::ptr_eq(current, owner))
            {
                owners.remove(key);
                true
            } else {
                false
            }
        };
        if removed {
            self.discovery
                .mark_stale(&(key.0.clone(), key.1.clone(), key.2.clone()));
        }
    }
}

/// Whether an owner learned now should take the place of `existing`.
///
/// Generations order answers about one shard, so they decide whenever both
/// answers were worked out under the same width, or one of them under none.
/// Under two different known widths the shard number names different shards,
/// the generations say nothing about each other, and the newer report wins: an
/// entry from a stale width must not keep out the fresh owner. A keyed report
/// at the same generation for the same node upgrades a widthless entry, and
/// when neither side carries a generation (0) a different node wins.
fn replaces(
    existing: &super::Owner,
    owner: &felix_wire::binary::PublishOwner,
    width: Option<(u32, felix_wire::routing::ShardRouting)>,
) -> bool {
    match (existing.width, width) {
        (Some(known), Some(now)) if known != now => true,
        (None, Some(_))
            if existing.generation == owner.generation && existing.node_id == owner.node_id =>
        {
            true
        }
        _ if existing.generation == 0 && owner.generation == 0 => existing.node_id != owner.node_id,
        _ => existing.generation < owner.generation,
    }
}
