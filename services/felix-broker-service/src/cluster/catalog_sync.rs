//! Broker-side control-plane sync client.
//!
//! This module runs **inside the broker service** and keeps the broker's local registries
//! (tenants / namespaces / streams / caches) aligned with the control-plane.
//!
//! Design goals
//! - Keep the **hot data path** (publish / subscribe / cache ops) free of control-plane I/O.
//! - Provide **eventual consistency**: brokers converge to the control-plane state over time.
//! - Allow a broker to cold-start with a full snapshot, then poll incremental change feeds.
//!
//! What this code assumes about the control-plane HTTP API
//! - For each resource type there is a `snapshot` endpoint that returns the full current set
//!   plus a monotonically increasing `next_seq` cursor.
//! - For each resource type there is a `changes?since=<seq>` endpoint that returns a page of
//!   changes at or after `since`, plus the `next_seq` cursor the next page starts at. A page
//!   is bounded, so catching up can take several.
//! - `next_seq` is **monotonic** per resource type (not necessarily contiguous).
//! - Change feeds are allowed to be empty; the broker will simply advance `next_seq`.
//!
//! Failure mode philosophy
//! - Snapshot/changes fetch failures are **non-fatal**: we log a warning and keep going.
//! - Local application failures (e.g., broker rejects a registration) are treated as real errors
//!   and bubble up, because they indicate an invariant mismatch or corrupted input.
//!
//! NOTE: This file is a *client* of the control-plane. Persisting control-plane data
//! is implemented on the **control-plane service**, not here.

mod apply;
mod fetch;
mod pass;
pub(crate) mod wire;

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use felix_broker::Broker;

use crate::cluster::controlplane_group::{Grouped, Guard, Mismatch};
use crate::cluster::credential::NodeCredential;
use crate::cluster::feed_cursor::BehindCursor;
use pass::sync_into;

pub(crate) use fetch::{CatalogFetch, HttpSource};

/// Polls the control plane forever, applying changes as they arrive.
///
/// Kept as the plain entry point because it is part of this crate's public API
/// and has consumers outside the workspace — `demos/rbac-live` is a standalone
/// crate, so a workspace-scoped lint cannot see that it is used. `dead_code`
/// reports it unused and `unreachable_pub` wants it demoted; both are wrong
/// here, and demoting it breaks `task demo:check`.
#[allow(dead_code, unreachable_pub)]
pub async fn start_sync(
    broker: Arc<Broker>,
    base_url: String,
    interval: Duration,
    credential: Option<NodeCredential>,
) -> Result<()> {
    start_sync_with_signal(
        broker,
        base_url,
        interval,
        None,
        credential,
        Provisional::default(),
        None,
    )
    .await
}

/// The least time between catalog polls asked for by
/// `Broker::request_catalog_refresh`. An asked-for poll that fails or brings
/// nothing new doubles the gap, up to the normal interval, so a fleet waiting
/// on a slow or absent control plane does not keep polling it this often; one
/// that brings something resets it.
const MIN_ASKED_GAP: Duration = Duration::from_millis(100);

/// Starts the control-plane sync loop as a background task.
///
/// This function runs forever, periodically fetching control-plane snapshots and change feeds,
/// and applying them to the broker's local registries.
///
/// - It is safe to run as a background task (spawns no additional tasks).
/// - It intentionally sleeps for `interval` between change feed polls.
/// - Apply-time errors are logged and retried on the next iteration so transient
///   ordering races (for example namespace before tenant) do not stop sync.
///
/// Fires `seeded` after the first full sync.
///
/// Most callers want [`start_sync`], which is this with no signal.
///
/// A broker with durable storage uses that signal to hold readiness until its
/// streams exist. Until the first sync lands the catalog has not been applied
/// and no durable stream has been recovered — reporting ready before then
/// invites an orchestrator to route traffic at an instance whose durable
/// streams are, as far as any client can tell, missing. Pass `None` to start
/// syncing without gating anything on it.
///
/// `credential` is what the feeds are read with. They require
/// `node.view:cluster:*`, so without one every poll is refused; the holder is
/// read on each iteration, so a refresh is picked up without a restart.
///
/// `provisional` names the entries registered before the first snapshot from
/// somewhere other than the control plane; see [`Provisional`].
///
/// With a `group`, a snapshot from another control-plane metadata group is
/// never applied: the sync ends with an error and cancels `group.refused`.
pub(crate) async fn start_sync_with_signal(
    broker: Arc<Broker>,
    base_url: String,
    interval: Duration,
    seeded: Option<tokio::sync::oneshot::Sender<()>>,
    credential: Option<NodeCredential>,
    provisional: Provisional,
    group: Option<Guard>,
) -> Result<()> {
    let client = crate::cluster::controlplane_client::build()?;
    sync_loop(
        broker,
        &HttpSource::new(client, base_url),
        interval,
        seeded,
        credential,
        provisional,
        group,
    )
    .await
}

/// [`start_sync_with_signal`] over any [`CatalogFetch`], so the simulator
/// runs this loop, cadence and seeding rule included, over its own link.
pub(crate) async fn sync_loop(
    broker: Arc<Broker>,
    source: &impl CatalogFetch,
    interval: Duration,
    mut seeded: Option<tokio::sync::oneshot::Sender<()>>,
    credential: Option<NodeCredential>,
    provisional: Provisional,
    group: Option<Guard>,
) -> Result<()> {
    // Sequence cursors for each change feed; 0 means "not yet seeded".
    let mut state = SyncState::new();
    state.provisional = provisional;
    state.group = group;
    let mut asked_gap = MIN_ASKED_GAP;
    let mut asked = false;
    loop {
        let before = state.position();
        let bearer = credential.as_ref().map(NodeCredential::bearer);
        // The loop owns the cursors and a pass moves them as it applies each
        // change, so a pass that fails part-way keeps what it applied: the
        // next one starts at the change that failed rather than replaying the
        // ones before it.
        match sync_into(
            &broker,
            source,
            bearer.as_deref().map(String::as_str),
            &mut state,
        )
        .await
        {
            Ok(()) => {
                // Only signal once the catalog is genuinely in place. An
                // iteration can succeed having applied nothing at all, and
                // reporting ready off the back of that would advertise a broker
                // whose streams — durable ones included — do not exist.
                if state.is_seeded()
                    && let Some(signal) = seeded.take()
                {
                    let _ = signal.send(());
                }
            }
            // Retrying cannot make another group's catalog this directory's.
            Err(err) if err.is::<Mismatch>() || err.is::<Grouped>() => return Err(err),
            Err(err) => {
                tracing::warn!(error = %err, "control plane sync iteration failed; retrying")
            }
        }
        // Polling interval between change feed reads, cut short when a
        // follower or a shard is waiting on a stream this broker has not
        // registered yet. Asked-for polls are `asked_gap` apart, which backs
        // off while they bring nothing; see `MIN_ASKED_GAP`.
        if state.position() != before {
            asked_gap = MIN_ASKED_GAP;
        } else if asked {
            asked_gap = (asked_gap * 2).min(interval);
        }
        let wanted = broker.catalog_wanted();
        asked = tokio::select! {
            _ = tokio::time::sleep(interval) => false,
            _ = wanted.notified() => {
                tokio::time::sleep(asked_gap.min(interval)).await;
                true
            }
        };
    }
}

/// Per-resource cursors into the control-plane change feeds.
///
/// Each resource type (tenants, namespaces, caches, streams) has an independent cursor.
/// A value of `0` is treated as "unseeded" and triggers an initial snapshot fetch.
///
/// Why separate cursors?
/// - Each feed can advance independently.
/// - It keeps payload sizes small and avoids cross-resource coupling.
///
/// NOTE: These cursors are **in-memory** in the broker process. On broker restart,
/// we re-seed from snapshots (safe but more expensive than resuming from a stored cursor).
// Not `Copy`: a copy advanced by a pass and then dropped is how progress was
// lost before.
#[derive(Debug)]
struct SyncState {
    /// Next sequence cursor for the tenants change feed.
    next_tenant_seq: u64,
    /// Next sequence cursor for the namespaces change feed.
    next_namespace_seq: u64,
    /// Next sequence cursor for the caches change feed.
    next_cache_seq: u64,
    /// Next sequence cursor for the streams change feed.
    next_stream_seq: u64,
    /// Which cold-start snapshots have actually been fetched and applied.
    ///
    /// Deliberately separate from the cursors. A cursor cannot answer "was this
    /// resource seeded?" for two independent reasons: a *successful* snapshot of
    /// an empty catalog legitimately returns `next_seq == 0`, which reads as
    /// "never seeded" and would leave such a deployment unready forever; and a
    /// *failed* snapshot leaves the cursor at 0, after which the change feed in
    /// the same iteration polls from zero and can advance the cursor straight
    /// to the global tail — making a resource look seeded when nothing was
    /// applied. Only an explicit flag set where the snapshot is applied says
    /// what actually happened.
    seeded: SeededSnapshots,
    /// Per feed, how long it has answered from behind the cursor. A cursor
    /// never moves backwards on a single answer: see [`feed_cursor`].
    ///
    /// [`feed_cursor`]: crate::cluster::feed_cursor
    behind: BehindFeeds,
    /// Entries the first snapshot must confirm or unregister.
    provisional: Provisional,
    /// The metadata group snapshots must come from, when the directory has one.
    group: Option<Guard>,
    /// Streams whose tenant's key is unavailable, applied again each pass.
    parked: std::collections::BTreeMap<(String, String, String), felix_broker::StreamMetadata>,
}

impl SyncState {
    /// Whether every cold-start snapshot has been fetched and applied.
    ///
    /// `sync_once` returns `Ok` even when every snapshot fetch failed — the
    /// failures are logged and retried, which is right for a background
    /// refresh, but means "the iteration completed" says nothing about whether
    /// any tenant, namespace, cache or stream was restored. Readiness needs the
    /// stronger statement.
    fn is_seeded(&self) -> bool {
        self.seeded.all()
    }

    /// Where every cursor stands, to tell whether a pass brought anything.
    fn position(&self) -> (u64, u64, u64, u64, SeededSnapshots) {
        (
            self.next_tenant_seq,
            self.next_namespace_seq,
            self.next_cache_seq,
            self.next_stream_seq,
            self.seeded,
        )
    }

    fn new() -> Self {
        Self {
            next_tenant_seq: 0,
            next_namespace_seq: 0,
            next_cache_seq: 0,
            next_stream_seq: 0,
            seeded: SeededSnapshots::default(),
            behind: BehindFeeds::default(),
            provisional: Provisional::default(),
            group: None,
            parked: std::collections::BTreeMap::new(),
        }
    }
}

/// Streams and caches registered before the first snapshot from a copy of
/// the catalog, not from the control plane: the view a broker starts from
/// while the control plane is down. The first snapshot unregisters the ones
/// it lacks and keeps their data, since absence is no evidence of a delete
/// (`Broker::unregister_stream`). Only a delete change or a tombstone
/// deletes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Provisional {
    /// Tenants and namespaces the entries below created on their way in.
    pub(crate) tenants: BTreeSet<String>,
    pub(crate) namespaces: BTreeSet<(String, String)>,
    pub(crate) streams: BTreeSet<(String, String, String)>,
    pub(crate) caches: BTreeSet<(String, String, String)>,
}

impl Provisional {
    /// Note the parents of an entry registered from the view, if seeding it
    /// created them: `had` says whether the tenant and namespace were there
    /// before.
    fn note_parents(&mut self, tenant_id: &str, namespace: &str, had: (bool, bool)) {
        let (had_tenant, had_namespace) = had;
        if !had_tenant {
            self.tenants.insert(tenant_id.to_owned());
        }
        if !had_namespace {
            self.namespaces
                .insert((tenant_id.to_owned(), namespace.to_owned()));
        }
    }
}

/// Whether `tenant_id` and its `namespace` are registered on `broker` yet.
async fn parents(broker: &Broker, tenant_id: &str, namespace: &str) -> (bool, bool) {
    (
        broker.tenant_exists(tenant_id).await,
        broker.namespace_exists(tenant_id, namespace).await,
    )
}

/// Register `catalog`'s streams and caches as [`Provisional`] entries, so
/// their logs open at the incarnation they had. An entry that fails is
/// logged and left out: its shard then waits for the control plane.
pub(crate) async fn seed_provisional(
    broker: &Arc<Broker>,
    catalog: &crate::cluster::controlplane_view::Catalog,
) -> Provisional {
    let mut provisional = Provisional::default();
    for cache in &catalog.caches {
        let had = parents(broker, &cache.tenant_id, &cache.namespace).await;
        let applied = match cache.metadata() {
            Ok(metadata) => {
                apply::apply_cache_upsert(
                    broker,
                    cache.tenant_id.clone(),
                    cache.namespace.clone(),
                    cache.cache.clone(),
                    metadata,
                )
                .await
            }
            Err(err) => Err(err),
        };
        match applied {
            Ok(()) => {
                provisional.note_parents(&cache.tenant_id, &cache.namespace, had);
                provisional.caches.insert((
                    cache.tenant_id.clone(),
                    cache.namespace.clone(),
                    cache.cache.clone(),
                ));
            }
            Err(err) => tracing::warn!(
                tenant_id = %cache.tenant_id,
                namespace = %cache.namespace,
                cache = %cache.cache,
                error = %err,
                "could not register a cache from the control-plane view; it waits for the \
                 control plane"
            ),
        }
    }
    for stream in &catalog.streams {
        let had = parents(broker, &stream.tenant_id, &stream.namespace).await;
        let applied = match stream.metadata() {
            Ok(metadata) => {
                apply::apply_stream_upsert(
                    broker,
                    stream.tenant_id.clone(),
                    stream.namespace.clone(),
                    stream.stream.clone(),
                    metadata,
                )
                .await
            }
            Err(err) => Err(err),
        };
        match applied {
            Ok(()) => {
                provisional.note_parents(&stream.tenant_id, &stream.namespace, had);
                provisional.streams.insert((
                    stream.tenant_id.clone(),
                    stream.namespace.clone(),
                    stream.stream.clone(),
                ));
            }
            Err(err) => tracing::warn!(
                tenant_id = %stream.tenant_id,
                namespace = %stream.namespace,
                stream = %stream.stream,
                error = %err,
                "could not register a stream from the control-plane view; it waits for the \
                 control plane"
            ),
        }
    }
    provisional
}

/// Per-resource record of a completed cold-start snapshot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct SeededSnapshots {
    tenants: bool,
    namespaces: bool,
    caches: bool,
    streams: bool,
}

/// Per-resource [`BehindCursor`].
#[derive(Debug, Clone, Copy, Default)]
struct BehindFeeds {
    tenants: BehindCursor,
    namespaces: BehindCursor,
    caches: BehindCursor,
    streams: BehindCursor,
}

impl SeededSnapshots {
    fn all(&self) -> bool {
        self.tenants && self.namespaces && self.caches && self.streams
    }
}

#[cfg(test)]
mod tests;
