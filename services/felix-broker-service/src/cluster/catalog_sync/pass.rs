//! One sync pass: seed from snapshots on a cold start, then follow the change
//! feeds.

use std::collections::BTreeSet;
use std::sync::Arc;

use anyhow::Result;
use felix_broker::{Broker, BrokerError};

use super::SyncState;
use super::apply::{apply_cache_upsert, apply_namespace_create, apply_or_park, retry_parked};
use super::fetch::*;
use super::wire::*;
use crate::cluster::controlplane_group::Refusal;
use crate::cluster::feed_cursor::{BehindCursor, Verdict};

/// Snapshots and change-feed pages refused for naming another control-plane
/// metadata group.
const GROUP_MISMATCH_TOTAL: &str = "felix_broker_controlplane_group_mismatch_total";

/// Pages of one change feed applied per pass, so a broker far behind catches
/// up in one pass without a single feed starving the others forever.
const MAX_PAGES_PER_FEED: usize = 64;

/// Performs a single sync iteration: fetches and applies any new control-plane state.
///
/// Algorithm:
/// - On cold start (`next_seq == 0`), fetch full snapshots in dependency order:
///   1. Tenants
///   2. Namespaces
///   3. Caches
///   4. Streams
///      This ensures that hierarchical dependencies (tenants -> namespaces -> caches/streams)
///      are satisfied before applying more granular resources.
///
/// - After seeding, fetch incremental change feeds in the same order.
///   - Each feed is followed page by page until a page comes back empty, up to
///     `MAX_PAGES_PER_FEED` pages a pass.
///   - Each fetch is best-effort: errors are logged and the corresponding cursor is not advanced.
///   - On success, the cursor is advanced to the new `next_seq`.
///   - Deletion events use `remove_*` and ignore missing entries.
///
/// - The ordering ensures that removal of higher-level resources (e.g., tenant deletion)
///   occurs before dependent resources, preventing orphaned objects.
///
/// `state` moves past each change as it is applied. A change that fails stops
/// the pass with the cursor on it, so the next pass starts there instead of
/// applying the changes before it again. Replaying a delete that a create
/// already followed would remove the new stream.
pub(super) async fn sync_into(
    broker: &Arc<Broker>,
    source: &impl CatalogFetch,
    bearer: Option<&str>,
    state: &mut SyncState,
) -> Result<()> {
    let log_as_debug = cfg!(test) || std::env::var_os("RUST_TEST_THREADS").is_some();
    // === Cold start snapshot seeding ===
    // 1. Seed tenants first.
    if !state.seeded.tenants {
        match fetch_tenant_snapshot(source, bearer).await {
            Ok(snapshot) => {
                admit_group(state, snapshot.group_id.as_deref(), "tenant snapshot")?;
                let named: BTreeSet<&str> = snapshot
                    .items
                    .iter()
                    .map(|tenant| tenant.tenant_id.as_str())
                    .collect();
                // Only the registration goes, as a delete in the feed does:
                // the streams and caches under it are the snapshots' to judge.
                let missing: Vec<String> = state
                    .provisional
                    .tenants
                    .iter()
                    .filter(|tenant_id| !named.contains(tenant_id.as_str()))
                    .cloned()
                    .collect();
                for tenant_id in missing {
                    broker.remove_tenant(&tenant_id).await?;
                    tracing::warn!(
                        %tenant_id,
                        "the control plane does not list a tenant this broker registered from \
                         its view; unregistered it"
                    );
                }
                state.provisional.tenants.clear();
                for tenant in snapshot.items {
                    // Told even when it is registered already: a tenant deleted
                    // and made again while the feed was missed looks unchanged.
                    broker.tenant_listed(&tenant.tenant_id);
                    broker.register_tenant(tenant.tenant_id).await?;
                }
                state.next_tenant_seq = snapshot.next_seq;
                state.seeded.tenants = true;
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane tenant snapshot failed");
                } else {
                    tracing::warn!(error = %err, "control plane tenant snapshot failed");
                }
            }
        }
    }

    // 2. Seed namespaces after tenants.
    if !state.seeded.namespaces {
        match fetch_namespace_snapshot(source, bearer).await {
            Ok(snapshot) => {
                admit_group(state, snapshot.group_id.as_deref(), "namespace snapshot")?;
                let named: BTreeSet<(&str, &str)> = snapshot
                    .items
                    .iter()
                    .map(|namespace| (namespace.tenant_id.as_str(), namespace.namespace.as_str()))
                    .collect();
                let missing: Vec<(String, String)> = state
                    .provisional
                    .namespaces
                    .iter()
                    .filter(|(tenant_id, namespace)| {
                        !named.contains(&(tenant_id.as_str(), namespace.as_str()))
                    })
                    .cloned()
                    .collect();
                for (tenant_id, namespace) in missing {
                    match broker.remove_namespace(&tenant_id, &namespace).await {
                        Ok(_) | Err(BrokerError::TenantNotFound(_)) => {}
                        Err(err) => return Err(err.into()),
                    }
                    tracing::warn!(
                        %tenant_id,
                        %namespace,
                        "the control plane does not list a namespace this broker registered \
                         from its view; unregistered it"
                    );
                }
                state.provisional.namespaces.clear();
                for namespace in snapshot.items {
                    apply_namespace_create(broker, namespace.tenant_id, namespace.namespace)
                        .await?;
                }
                state.next_namespace_seq = snapshot.next_seq;
                state.seeded.namespaces = true;
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane namespace snapshot failed");
                } else {
                    tracing::warn!(error = %err, "control plane namespace snapshot failed");
                }
            }
        }
    }

    // 3. Seed caches after namespaces.
    if !state.seeded.caches {
        match fetch_cache_snapshot(source, bearer).await {
            Ok(snapshot) => {
                admit_group(state, snapshot.group_id.as_deref(), "cache snapshot")?;
                note_encrypting(
                    broker,
                    &snapshot.encrypting_tenants,
                    snapshot.encrypting_tenants_seq,
                );
                // Deletes first, as for streams.
                let tombstones: Vec<_> = snapshot
                    .tombstones
                    .iter()
                    .map(|tombstone| {
                        (
                            tombstone.tenant_id.as_str(),
                            tombstone.namespace.as_str(),
                            tombstone.cache.as_str(),
                            tombstone.incarnation,
                        )
                    })
                    .collect();
                broker.apply_cache_tombstones(&tombstones).await?;
                let named: BTreeSet<(String, String, String)> = snapshot
                    .items
                    .iter()
                    .map(|cache| {
                        (
                            cache.tenant_id.clone(),
                            cache.namespace.clone(),
                            cache.cache.clone(),
                        )
                    })
                    .collect();
                let missing: Vec<_> = state
                    .provisional
                    .caches
                    .difference(&named)
                    .cloned()
                    .collect();
                for entry in missing {
                    let (tenant_id, namespace, cache) = &entry;
                    broker.unregister_cache(tenant_id, namespace, cache).await?;
                    state.provisional.caches.remove(&entry);
                    tracing::warn!(
                        %tenant_id,
                        %namespace,
                        %cache,
                        "the control plane does not list a cache this broker registered from \
                         its view; unregistered it and kept its data"
                    );
                }
                for cache in snapshot.items {
                    let metadata = cache.metadata()?;
                    apply_cache_upsert(
                        broker,
                        cache.tenant_id,
                        cache.namespace,
                        cache.cache,
                        metadata,
                    )
                    .await?;
                }
                // What the snapshot named is the control plane's now.
                state.provisional.caches.clear();
                state.next_cache_seq = snapshot.next_seq;
                state.seeded.caches = true;
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane cache snapshot failed");
                } else {
                    tracing::warn!(error = %err, "control plane cache snapshot failed");
                }
            }
        }
    }

    // 4. Seed streams after caches.
    let reseeded = !state.seeded.streams;
    if !state.seeded.streams {
        match fetch_snapshot(source, bearer).await {
            Ok(snapshot) => {
                admit_group(state, snapshot.group_id.as_deref(), "stream snapshot")?;
                note_encrypting(
                    broker,
                    &snapshot.encrypting_tenants,
                    snapshot.encrypting_tenants_seq,
                );
                // Deletes first: the data of every incarnation a tombstone
                // covers goes, whether or not this broker heard of it.
                let tombstones: Vec<_> = snapshot
                    .tombstones
                    .iter()
                    .map(|tombstone| {
                        (
                            tombstone.tenant_id.as_str(),
                            tombstone.namespace.as_str(),
                            tombstone.stream.as_str(),
                            tombstone.incarnation,
                        )
                    })
                    .collect();
                broker.apply_tombstones(&tombstones).await?;
                let named: BTreeSet<(String, String, String)> = snapshot
                    .items
                    .iter()
                    .map(|stream| {
                        (
                            stream.tenant_id.clone(),
                            stream.namespace.clone(),
                            stream.stream.clone(),
                        )
                    })
                    .collect();
                let missing: Vec<_> = state
                    .provisional
                    .streams
                    .difference(&named)
                    .cloned()
                    .collect();
                for entry in missing {
                    let (tenant_id, namespace, stream) = &entry;
                    broker
                        .unregister_stream(tenant_id, namespace, stream)
                        .await?;
                    state.provisional.streams.remove(&entry);
                    tracing::warn!(
                        %tenant_id,
                        %namespace,
                        %stream,
                        "the control plane does not list a stream this broker registered from \
                         its view; unregistered it and kept its data"
                    );
                }
                // The snapshot is the whole catalog: what was parked and is
                // not in it is gone. The rest stay parked while it applies,
                // so none of them reads as unknown meanwhile.
                broker
                    .retain_parked_streams(|tenant_id, namespace, stream| {
                        named.contains(&(
                            tenant_id.to_owned(),
                            namespace.to_owned(),
                            stream.to_owned(),
                        ))
                    })
                    .await;
                for stream in snapshot.items {
                    let metadata = stream.metadata()?;
                    apply_or_park(
                        broker,
                        stream.tenant_id,
                        stream.namespace,
                        stream.stream,
                        metadata,
                    )
                    .await?;
                }
                state.provisional.streams.clear();
                state.next_stream_seq = snapshot.next_seq;
                state.seeded.streams = true;
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane snapshot failed");
                } else {
                    tracing::warn!(error = %err, "control plane snapshot failed");
                }
            }
        }
    }

    // === Incremental change feed application ===
    // 1. Apply tenant changes first (ensures proper revocation/creation).
    for _ in 0..MAX_PAGES_PER_FEED {
        match fetch_tenant_changes(source, bearer, state.next_tenant_seq).await {
            Ok(changes) => {
                admit_group(state, changes.group_id.as_deref(), "tenant change page")?;
                if !accept(
                    &mut state.behind.tenants,
                    &mut state.seeded.tenants,
                    state.next_tenant_seq,
                    changes.next_seq,
                    "tenant",
                ) {
                    break;
                }
                // Follow until a page comes back empty: a full page stops short of the tail.
                let more = !changes.items.is_empty() && changes.next_seq > state.next_tenant_seq;
                for change in changes.items {
                    let applied = change.seq;
                    match change.op {
                        TenantChangeOp::Created => {
                            if let Some(tenant) = change.tenant {
                                broker.register_tenant(tenant.tenant_id).await?;
                            }
                        }
                        TenantChangeOp::Deleted => {
                            let _ = broker.remove_tenant(&change.tenant_id).await?;
                            broker
                                .retain_parked_streams(|tenant_id, _, _| {
                                    tenant_id != change.tenant_id
                                })
                                .await;
                        }
                    }
                    if let Some(seq) = applied {
                        state.next_tenant_seq = state.next_tenant_seq.max(seq + 1);
                    }
                }
                state.next_tenant_seq = state.next_tenant_seq.max(changes.next_seq);
                if !more {
                    break;
                }
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane tenant change poll failed");
                } else {
                    tracing::warn!(error = %err, "control plane tenant change poll failed");
                }
                break;
            }
        }
    }

    // 2. Apply namespace changes after tenants.
    for _ in 0..MAX_PAGES_PER_FEED {
        match fetch_namespace_changes(source, bearer, state.next_namespace_seq).await {
            Ok(changes) => {
                admit_group(state, changes.group_id.as_deref(), "namespace change page")?;
                if !accept(
                    &mut state.behind.namespaces,
                    &mut state.seeded.namespaces,
                    state.next_namespace_seq,
                    changes.next_seq,
                    "namespace",
                ) {
                    break;
                }
                // Follow until a page comes back empty: a full page stops short of the tail.
                let more = !changes.items.is_empty() && changes.next_seq > state.next_namespace_seq;
                for change in changes.items {
                    let applied = change.seq;
                    match change.op {
                        NamespaceChangeOp::Created => {
                            if let Some(namespace) = change.namespace {
                                apply_namespace_create(
                                    broker,
                                    namespace.tenant_id,
                                    namespace.namespace,
                                )
                                .await?;
                            }
                        }
                        NamespaceChangeOp::Deleted => {
                            broker
                                .retain_parked_streams(|tenant_id, namespace, _| {
                                    (tenant_id, namespace)
                                        != (&change.key.tenant_id, &change.key.namespace)
                                })
                                .await;
                            match broker
                                .remove_namespace(&change.key.tenant_id, &change.key.namespace)
                                .await
                            {
                                Ok(_) => {}
                                Err(BrokerError::TenantNotFound(_)) => {}
                                Err(err) => return Err(err.into()),
                            }
                        }
                    }
                    if let Some(seq) = applied {
                        state.next_namespace_seq = state.next_namespace_seq.max(seq + 1);
                    }
                }
                state.next_namespace_seq = state.next_namespace_seq.max(changes.next_seq);
                if !more {
                    break;
                }
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane namespace change poll failed");
                } else {
                    tracing::warn!(error = %err, "control plane namespace change poll failed");
                }
                break;
            }
        }
    }

    // 3. Apply cache changes after namespaces.
    //    (Caches depend on tenant/namespace existence.)
    for _ in 0..MAX_PAGES_PER_FEED {
        match fetch_cache_changes(source, bearer, state.next_cache_seq).await {
            Ok(changes) => {
                admit_group(state, changes.group_id.as_deref(), "cache change page")?;
                if !accept(
                    &mut state.behind.caches,
                    &mut state.seeded.caches,
                    state.next_cache_seq,
                    changes.next_seq,
                    "cache",
                ) {
                    break;
                }
                // Follow until a page comes back empty: a full page stops short of the tail.
                let more = !changes.items.is_empty() && changes.next_seq > state.next_cache_seq;
                note_encrypting(
                    broker,
                    &changes.encrypting_tenants,
                    changes.encrypting_tenants_seq,
                );
                for change in changes.items {
                    let applied = change.seq;
                    match change.op {
                        CacheChangeOp::Created | CacheChangeOp::Updated => {
                            if let Some(cache) = change.cache {
                                let metadata = cache.metadata()?;
                                apply_cache_upsert(
                                    broker,
                                    cache.tenant_id,
                                    cache.namespace,
                                    cache.cache,
                                    metadata,
                                )
                                .await?;
                            }
                        }
                        CacheChangeOp::Deleted => {
                            // As for streams: a delete naming no incarnation
                            // is of a cache from before them, whose data stays.
                            let incarnation = change.deleted_through.or(change
                                .cache
                                .as_ref()
                                .map(|cache| cache.incarnation)
                                .filter(|incarnation| *incarnation != 0));
                            match broker
                                .remove_cache_from_catalog(
                                    &change.key.tenant_id,
                                    &change.key.namespace,
                                    &change.key.cache,
                                    incarnation,
                                )
                                .await
                            {
                                Ok(_) => {}
                                Err(BrokerError::TenantNotFound(_)) => {}
                                Err(BrokerError::NamespaceNotFound { .. }) => {}
                                Err(err) => return Err(err.into()),
                            }
                        }
                    }
                    if let Some(seq) = applied {
                        state.next_cache_seq = state.next_cache_seq.max(seq + 1);
                    }
                }
                state.next_cache_seq = state.next_cache_seq.max(changes.next_seq);
                if !more {
                    break;
                }
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane cache change poll failed");
                } else {
                    tracing::warn!(error = %err, "control plane cache change poll failed");
                }
                break;
            }
        }
    }

    // 4. Apply stream changes last so existence checks have up-to-date scopes.
    // Not in the pass that just parked them.
    if !reseeded {
        retry_parked(broker).await?;
    }
    for _ in 0..MAX_PAGES_PER_FEED {
        match fetch_changes(source, bearer, state.next_stream_seq).await {
            Ok(changes) => {
                admit_group(state, changes.group_id.as_deref(), "stream change page")?;
                if !accept(
                    &mut state.behind.streams,
                    &mut state.seeded.streams,
                    state.next_stream_seq,
                    changes.next_seq,
                    "stream",
                ) {
                    break;
                }
                // Follow until a page comes back empty: a full page stops short of the tail.
                let more = !changes.items.is_empty() && changes.next_seq > state.next_stream_seq;
                note_encrypting(
                    broker,
                    &changes.encrypting_tenants,
                    changes.encrypting_tenants_seq,
                );
                for change in changes.items {
                    let applied = change.seq;
                    match change.op {
                        StreamChangeOp::Created | StreamChangeOp::Updated => {
                            if let Some(stream) = change.stream {
                                let metadata = stream.metadata()?;
                                apply_or_park(
                                    broker,
                                    stream.tenant_id,
                                    stream.namespace,
                                    stream.stream,
                                    metadata,
                                )
                                .await?;
                            }
                        }
                        StreamChangeOp::Deleted => {
                            // From the finalize of incarnations on, the change
                            // says through which incarnation the name is
                            // deleted. One that says nothing is of a stream from
                            // before them, whose data stays; its payload, when it
                            // has one, names incarnation 0 either way.
                            let incarnation = change.deleted_through.or(change
                                .stream
                                .as_ref()
                                .map(|stream| stream.incarnation)
                                .filter(|incarnation| *incarnation != 0));
                            broker
                                .unpark_stream(
                                    &change.key.tenant_id,
                                    &change.key.namespace,
                                    &change.key.stream,
                                )
                                .await;
                            match broker
                                .remove_stream_from_catalog(
                                    &change.key.tenant_id,
                                    &change.key.namespace,
                                    &change.key.stream,
                                    incarnation,
                                )
                                .await
                            {
                                Ok(_) => {}
                                Err(BrokerError::TenantNotFound(_)) => {}
                                Err(BrokerError::NamespaceNotFound { .. }) => {}
                                Err(err) => return Err(err.into()),
                            }
                        }
                    }
                    if let Some(seq) = applied {
                        state.next_stream_seq = state.next_stream_seq.max(seq + 1);
                    }
                }
                state.next_stream_seq = state.next_stream_seq.max(changes.next_seq);
                if !more {
                    break;
                }
            }
            Err(err) => {
                if log_as_debug {
                    tracing::debug!(error = %err, "control plane change poll failed");
                } else {
                    tracing::warn!(error = %err, "control plane change poll failed");
                }
                break;
            }
        }
    }
    Ok(())
}

/// Tell the broker which tenants an answer names as encrypting, before any
/// of what it lists is registered: a shard opened by a "no key" answer from
/// before the tenant's first key would be written in the clear.
fn note_encrypting(broker: &Broker, tenants: &[String], seq: Option<u64>) {
    for tenant in tenants {
        broker.tenant_encrypts(tenant, seq);
    }
}

/// Check an answer's group before any of it is applied. Another group, or
/// any group for a directory checked without one, stops the broker: the
/// guard's `refused` token is what the node waits on. No group, while this
/// directory has one, ends the pass, which the next one asks again.
fn admit_group(state: &SyncState, claim: Option<&str>, what: &'static str) -> Result<()> {
    let Some(guard) = &state.group else {
        return Ok(());
    };
    guard.check(claim, what).map_err(|refusal| match refusal {
        Refusal::Mismatch(mismatch) => {
            metrics::counter!(GROUP_MISMATCH_TOTAL).increment(1);
            tracing::error!(what, error = %mismatch, "refused a control-plane answer");
            guard.refused.cancel();
            mismatch.into()
        }
        Refusal::Grouped(grouped) => {
            metrics::counter!(GROUP_MISMATCH_TOTAL).increment(1);
            tracing::error!(what, error = %grouped, "refused a control-plane answer");
            guard.refused.cancel();
            grouped.into()
        }
        Refusal::Unclaimed(unclaimed) => unclaimed.into(),
    })
}

/// [`sync_into`] on a state of its own, for tests.
#[cfg(test)]
pub(super) async fn sync_once(
    broker: &Arc<Broker>,
    source: &impl CatalogFetch,
    bearer: Option<&str>,
    mut state: SyncState,
) -> Result<SyncState> {
    sync_into(broker, source, bearer, &mut state).await?;
    Ok(state)
}

/// Whether to apply a page whose `next_seq` is `next_seq`, for a feed at
/// `cursor`. A page from behind the cursor came from a lagging control-plane
/// member: applying it would replay changes already applied, so it is skipped.
/// Once the feed has answered only from behind for long enough to be a reset,
/// its history started over and the changes before `next_seq` are not ones
/// this broker has seen, so the feed is marked unseeded and the next pass
/// takes a new snapshot.
fn accept(
    behind: &mut BehindCursor,
    seeded: &mut bool,
    cursor: u64,
    next_seq: u64,
    feed: &str,
) -> bool {
    match behind.judge(next_seq < cursor, tokio::time::Instant::now()) {
        Verdict::Fresh => true,
        Verdict::Stale => {
            tracing::debug!(
                feed,
                cursor,
                next_seq,
                "control plane answered from behind the cursor; ignored"
            );
            false
        }
        Verdict::Reset => {
            tracing::warn!(
                feed,
                cursor,
                next_seq,
                "control plane change feed stayed behind the cursor; taking it as a reset and resnapshotting",
            );
            *seeded = false;
            false
        }
    }
}
