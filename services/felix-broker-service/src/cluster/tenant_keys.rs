//! The tenant encryption keys this broker opens shards under.
//!
//! The control plane stores each tenant's key pairs sealed under the
//! cluster's root key (`GET /v1/encryption-keys`). This broker holds the
//! root's private half (`FELIX_ENCRYPTION_ROOT_KEY_FILE`), opens each sealed
//! key once, and keeps the opened keys in memory for
//! [`felix_storage::encryption::KeyringSource`], which asks for them
//! synchronously while a shard opens.
//!
//! The sealed form is also kept in the data directory ([`FILE_NAME`]), so a
//! start while the control plane is down still opens encrypted shards: a
//! sealed key is useless without the root key, so the copy needs no more care
//! than the data beside it. Every key is checked when it is read, from either
//! place, so a key that does not open under this cluster and tenant is never
//! used.
//!
//! What the control plane last said is authoritative for which key is
//! current. A tenant that has a key never loses it by being left out of an
//! answer: an empty or shrunken list is more likely a control plane that
//! lost state than a tenant that stopped encrypting, and a shard opened then
//! would write in the clear. Such a tenant keeps its keys and stays
//! encrypting, the copy in the data directory keeps its entry, and the
//! broker warns. Since no answer names its keys, it gets no new keyring
//! until it is listed again. Older keys stay held too, because a shard's keyring names
//! the key it was wrapped to. After each refresh pass the broker rewraps
//! every open shard's keyring still on an older key, and a shard opened later
//! is rewrapped as it opens. A pass after a current key changes, or after a
//! census counted keyrings on an older key, also rewraps closed shards and
//! kept copies on disk, paced ([`rewraps`]). [`Status`] counts the open
//! keyrings still on an older key, so the count is not a signal that an older
//! key can be dropped; the census below is.
//! A census ([`censuses`]) counts every keyring under the data directory by
//! the version it is wrapped to, with the `seq` of the last answer applied
//! and the tenants whose last answer did not apply (see "The census" in
//! `docs/tenant-key-retirement-design.md`).
//! (The broker is not told when a tenant is deleted, so nothing drops a
//! tenant's keys.)
//!
//! The same goes for a key version: a listed tenant keeps every version the
//! copy holds that the answer lacks, sealed as stored, because a control
//! plane restored from an older export lists fewer versions while shards
//! may still be wrapped to the missing one. The answer wins for versions
//! both have and for which is current.
//!
//! A version leaves memory and the copy only once the control plane names
//! it retired and a complete census of this process, started after that
//! answer applied, finds nothing under it and no offloaded segment of its
//! tenant that names no version (the salvage rule in "What a broker does
//! with a retired version", `docs/tenant-key-retirement-design.md`). A
//! census that does find keyrings under it keeps the version, so they can
//! be rewrapped, and logs each directory.
//!
//! A root rotation reseals only what the control plane lists, so this
//! broker moves its own copy of what the control plane no longer lists, a
//! tenant or a version of a listed tenant: once such a key is open, its
//! entry is rewrapped under the current root, which it can be while the
//! earlier root is still held. One that is under a root this broker no
//! longer holds is logged and left out at start when the control plane
//! answers, and its shards stay refused, rather than refusing the start: the
//! control plane no longer vouches for it. With the control plane down at
//! start nothing is known to be dropped, so every key in the copy must open.
//! A key the control plane does list still refuses the start when it does not
//! open.
//!
//! A tenant is plaintext only when the control plane has said it has no key.
//! One the broker has not heard of answers [`TenantStatus::Unknown`], so the
//! shard's open is refused, and the refresher is woken to ask about that
//! tenant; the open succeeds on retry.
//!
//! That "no key" answer stands until a refresh lists the tenant, or until
//! the stream, cache or assignment feed names it as encrypting beside what
//! it lists ([`TenantKeyStore::tenant_encrypts`]). So nothing made, or moved
//! here, after a tenant's first key opens in the clear, however long the
//! next refresh takes.
//!
//! A shard that opened before its tenant had a key stays plaintext until it
//! next opens: the keyring is made when a shard opens, not when a key
//! arrives.
//!
//! No new keyring is made until [`TenantKeyStore::seal_when`] says so: a
//! cluster member waits for its fleet to finalize `encrypted_storage`, since
//! a build that predates it takes a sealed segment for damage. A keyring
//! already on disk opens either way.
//!
//! The last census goes to the control plane ([`census_report`]).
pub(crate) mod census_report;

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use base64::Engine as _;
use felix_keys::{HybridPrivateKey, KeyCustody, KeyId, SealedTenantKey};
use felix_storage::encryption::{Census, KeyringSource, TenantKeys, TenantStatus};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::cluster::credential::NodeCredential;

/// The sealed keys' copy in the data directory.
pub(crate) const FILE_NAME: &str = "tenant_keys";

/// Refreshes that failed, for any reason, including a key that would not
/// open.
const REFRESH_ERRORS_TOTAL: &str = "felix_tenant_keys_refresh_errors_total";

/// Held tenants an answer from the control plane left out.
const TENANTS_DROPPED_TOTAL: &str = "felix_tenant_keys_dropped_by_snapshot_total";

/// Keys of tenants the control plane no longer lists that did not open, so
/// were left out: after a root rotation, a key under a root no longer held.
const DROPPED_UNOPENED_TOTAL: &str = "felix_tenant_keys_dropped_unopened_total";

/// Tenants a shard open was refused for while their status was unknown.
const UNRESOLVED_TENANTS: &str = "felix_tenant_keys_unresolved_tenants";

/// Open shards whose keyrings are wrapped to a tenant key older than their
/// tenant's current one.
const KEYRINGS_ON_OLDER_KEYS: &str = "felix_tenant_keys_keyrings_on_older_keys";

/// Keyrings the last census counted on a version that is not its tenant's
/// current one.
const CENSUS_KEYRINGS_ON_OLDER_KEYS: &str = "felix_tenant_keys_census_keyrings_on_older_keys";

/// Shards with offloaded segments the last census counted on a version that
/// is not its tenant's current one.
const CENSUS_OFFLOADED_ON_OLDER_KEYS: &str = "felix_tenant_keys_census_offloaded_on_older_keys";

/// Seconds since the last complete census.
const CENSUS_AGE_SECONDS: &str = "felix_tenant_keys_census_age_seconds";

/// Closed or kept keyrings a rewrap pass at rest could not rewrap.
const REWRAP_AT_REST_FAILED_TOTAL: &str = "felix_tenant_keys_rewrap_at_rest_failed_total";

/// Keyrings on an older version the last pass at rest left alone because
/// no pass can rewrap them (see `RewrappedAtRest::skipped`).
const REWRAP_AT_REST_SKIPPED: &str = "felix_tenant_keys_rewrap_at_rest_skipped";

/// Retired versions the last complete census still found keyrings or
/// offloaded segments under. Nonzero means a retire went through while
/// something here still needed the version.
const RETIRED_STILL_HELD: &str = "felix_tenant_keys_retired_still_held";

/// Retired versions dropped from memory and from the copy.
const RETIRED_DROPPED_TOTAL: &str = "felix_tenant_keys_retired_dropped_total";

/// 1 while rewraps wait for the copy in the data directory to hold a new
/// current key.
const REWRAPS_HELD: &str = "felix_tenant_keys_rewraps_held";

/// How long rewraps may wait on the copy before the broker warns.
const REWRAPS_HELD_WARN_AFTER: Duration = Duration::from_secs(60);

/// The gap between two rewraps at rest: each syncs a file, so a pass over
/// thousands of closed shards runs at 64 a second.
const REWRAP_AT_REST_PACE: Duration = Duration::from_micros(1_000_000 / 64);

/// How often a census runs when nothing asks for one sooner, so a keyring a
/// rewrap could not move is still seen.
const CENSUS_EVERY: Duration = Duration::from_secs(10 * 60);

/// How often the census age gauge is brought up to date.
const CENSUS_AGE_EVERY: Duration = Duration::from_secs(30);

/// When each tenant that failed to resolve may be asked about again.
#[derive(Default)]
struct Backoff {
    at: HashMap<String, Instant>,
    /// The store's deletion count the entries were made under.
    generation: u64,
}

/// How long a tenant whose keys would not resolve waits before it is asked
/// about again.
const TENANT_RETRY: Duration = Duration::from_secs(30);

/// How often a refresh that keeps failing is warned about again.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// What `GET /v1/encryption-keys` answers, and what [`FILE_NAME`] holds.
/// Fields the broker does not use (a key's creation time) are dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    #[serde(default)]
    pub(crate) tenants: BTreeMap<String, Tenant>,
}

/// `GET /v1/encryption-keys` as answered: the keys, and the control plane's
/// key counter when it has one. The counter is never kept in the copy: it
/// says how fresh this process's view is, and a copy may come from a
/// restored backup.
#[derive(Debug, Clone, Default, Deserialize)]
pub(crate) struct Answer {
    #[serde(flatten)]
    pub(crate) snapshot: Snapshot,
    #[serde(default)]
    pub(crate) seq: Option<u64>,
}

impl Answer {
    /// Take each tenant's `retired` out of the snapshot, so the copy never
    /// holds them: a tombstone is news for this process only.
    fn take_retired(&mut self) -> Retired {
        self.snapshot
            .tenants
            .iter_mut()
            .flat_map(|(tenant, entry)| {
                std::mem::take(&mut entry.retired)
                    .into_iter()
                    .map(|gone| (tenant.clone(), gone.kid))
            })
            .collect()
    }
}

/// `(tenant, kid)` of versions the control plane names retired.
type Retired = HashSet<(String, String)>;

/// One tenant's sealed keys, oldest first, and which is current.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Tenant {
    pub(crate) current: String,
    pub(crate) keys: Vec<Sealed>,
    /// Versions the control plane retired, as an answer names them. Taken
    /// out before anything is kept ([`Answer::take_retired`]).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) retired: Vec<RetiredKid>,
}

/// A retired version's id, as the control plane's tombstone names it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RetiredKid {
    pub(crate) kid: String,
}

/// One sealed key: its id and the base64 of [`SealedTenantKey::encode`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Sealed {
    pub(crate) kid: String,
    pub(crate) sealed: String,
}

/// Which answers this process applied, by the control plane's key counter.
#[derive(Default)]
struct Applied {
    /// The `seq` of the last answer applied, when the control plane sent one.
    seq: Option<u64>,
    /// The `seq` of the last answer that applied each tenant.
    tenants: HashMap<String, u64>,
    /// Tenants the last answer listed whose keys did not open: they keep
    /// what they had, so may still make keyrings under an older version.
    behind: std::collections::BTreeSet<String>,
    /// Tenants whose last apply failed, whether or not the answer carried a
    /// `seq`. Like those in `behind`, they wait for their keys to change.
    failed: HashSet<String>,
}

impl Applied {
    /// Whether `tenant` still holds what it had before the last answer that
    /// listed it.
    fn left_behind(&self, tenant: &str) -> bool {
        self.behind.contains(tenant) || self.failed.contains(tenant)
    }
}

/// A tenant whose last answer did not apply, with the `seq` of the last one
/// that did (0 for none in this process).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Behind {
    pub(crate) tenant: String,
    pub(crate) seq: u64,
}

/// A tenant key version the last census found keyrings wrapped to, or
/// offloaded segments uploaded under. The broker's current versions are
/// listed too: its view can be behind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct Older {
    pub(crate) kid: String,
    pub(crate) keyrings: usize,
    /// Shards with offloaded segments uploaded under it.
    pub(crate) offloaded: usize,
}

/// The last census, as the status listener answers it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct CensusReport {
    /// When it started, in milliseconds since the epoch.
    pub(crate) started_at_millis: u64,
    pub(crate) complete: bool,
    /// Why it is not complete, when it is not.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) incomplete: Option<String>,
    /// The `seq` of the last answer applied before it started; `None`
    /// before this process has applied one that carried a `seq`.
    pub(crate) keys_seq: Option<u64>,
    pub(crate) behind: Vec<Behind>,
    pub(crate) older: Vec<Older>,
    /// Tenants with offloaded segments recorded before manifests named a
    /// version: none of their versions can be cleared.
    pub(crate) unsure_tenants: Vec<String>,
}

/// A tenant's opened keys.
#[derive(Default)]
struct Held {
    current: Option<KeyId>,
    keys: HashMap<KeyId, Arc<HybridPrivateKey>>,
}

/// What an operator can read of the store: the tenants whose shards are being
/// refused for want of an answer, and whether the control plane answered the
/// last time it was asked. Shared with the status listener.
#[derive(Default)]
pub(crate) struct Status {
    /// The store this reports for, to forget a deleted tenant in it.
    store: std::sync::OnceLock<std::sync::Weak<TenantKeyStore>>,
    /// Tenants a shard open was refused for while unknown, until resolved.
    pending: Mutex<HashSet<String>>,
    /// Those already logged since the control plane last became unreachable.
    warned: Mutex<HashSet<String>>,
    unreachable: AtomicBool,
    /// Open keyrings wrapped to an older tenant key, after the last rewrap
    /// pass.
    on_older_keys: std::sync::atomic::AtomicUsize,
    /// The last census taken, and when the last complete one finished.
    census: Mutex<Option<CensusReport>>,
    last_complete: Mutex<Option<Instant>>,
}

/// [`Status`] as the status listener answers it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub(crate) struct StatusReport {
    pub(crate) unresolved_tenants: usize,
    pub(crate) control_plane_reachable: bool,
    /// Open shards whose keyrings are still wrapped to a tenant key older
    /// than their tenant's current one. Zero once a tenant key rotation has
    /// reached every open shard here; closed shards and copies are not
    /// counted.
    pub(crate) keyrings_on_older_keys: usize,
    /// The last census of every keyring in the data directory, once one
    /// has been taken.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) census: Option<CensusReport>,
}

impl Status {
    /// Report for `store`, whose state a deleted tenant is cleared from.
    pub(crate) fn attach(&self, store: &Arc<TenantKeyStore>) {
        let _ = self.store.set(Arc::downgrade(store));
    }

    /// The control plane deleted `tenant`: a tenant made again under the same
    /// id starts unknown. Held keys stay.
    pub(crate) fn tenant_deleted(&self, tenant: &str) {
        if let Some(store) = self.store.get().and_then(std::sync::Weak::upgrade) {
            store.forget_tenant(tenant);
        }
    }

    /// `tenant` appeared in the catalog: it may have a key now, so a "no key"
    /// answer taken or in flight before this is not trusted.
    pub(crate) fn tenant_added(&self, tenant: &str) {
        if let Some(store) = self.store.get().and_then(std::sync::Weak::upgrade) {
            store.tenant_appeared(tenant);
        }
    }

    /// The control plane named `tenant` as encrypting, beside something
    /// whose shards this broker may be about to open.
    pub(crate) fn tenant_encrypts(&self, tenant: &str) {
        if let Some(store) = self.store.get().and_then(std::sync::Weak::upgrade) {
            store.tenant_encrypts(tenant);
        }
    }

    pub(crate) fn report(&self) -> StatusReport {
        StatusReport {
            unresolved_tenants: self.pending.lock().len(),
            control_plane_reachable: !self.unreachable.load(Ordering::Relaxed),
            keyrings_on_older_keys: self.on_older_keys.load(Ordering::Relaxed),
            census: self.census.lock().clone(),
        }
    }

    /// Keep `report` as the last census, with `older` keyrings and
    /// `offloaded` shards' offloaded segments on a version that is not their
    /// tenant's current one.
    fn census_taken(&self, report: CensusReport, older: usize, offloaded: usize) {
        if report.complete {
            *self.last_complete.lock() = Some(Instant::now());
        }
        *self.census.lock() = Some(report);
        metrics::gauge!(CENSUS_KEYRINGS_ON_OLDER_KEYS).set(older as f64);
        metrics::gauge!(CENSUS_OFFLOADED_ON_OLDER_KEYS).set(offloaded as f64);
    }

    /// A census that did not finish: the last one shown is no longer
    /// current, so it is marked incomplete rather than served as it was.
    fn census_failed(&self, why: &str) {
        if let Some(report) = self.census.lock().as_mut() {
            report.complete = false;
            report.incomplete = Some(format!("the last census failed: {why}"));
        }
    }

    /// Bring the census age gauge up to date. Before any complete census it
    /// counts from `since`, when censuses began, so one that never completes
    /// still shows.
    fn census_age(&self, since: Instant) {
        let at = self.last_complete.lock().unwrap_or(since);
        metrics::gauge!(CENSUS_AGE_SECONDS).set(at.elapsed().as_secs_f64());
    }

    /// `count` open keyrings are wrapped to an older tenant key after a
    /// rewrap.
    pub(crate) fn keyrings_on_older_keys(&self, count: usize) {
        self.on_older_keys.store(count, Ordering::Relaxed);
        metrics::gauge!(KEYRINGS_ON_OLDER_KEYS).set(count as f64);
    }

    /// Whether the last ask of the control plane was answered.
    fn reached(&self, reached: bool) {
        let was_unreachable = self.unreachable.swap(!reached, Ordering::Relaxed);
        if !reached && !was_unreachable {
            // A new outage: say again which tenants it is refusing.
            self.warned.lock().clear();
        }
    }

    /// A shard of `tenant` was refused because its status is unknown. Logged
    /// once per tenant per outage; no key material is involved.
    fn refused(&self, tenant: &str) {
        let mut pending = self.pending.lock();
        let new = pending.insert(tenant.to_owned());
        let count = pending.len();
        drop(pending);
        if new {
            metrics::gauge!(UNRESOLVED_TENANTS).set(count as f64);
        }
        if self.warned.lock().insert(tenant.to_owned()) {
            let reason = if self.unreachable.load(Ordering::Relaxed) {
                "control plane unreachable"
            } else {
                "tenant not yet resolved"
            };
            tracing::warn!(
                tenant,
                reason,
                "refusing to open shards of a tenant not known to encrypt or not; they open \
                 once the control plane has answered for it"
            );
        }
    }

    /// `tenants` are known now: encrypting, or plaintext.
    fn resolved<'a>(&self, tenants: impl IntoIterator<Item = &'a String>) {
        let mut pending = self.pending.lock();
        let mut warned = self.warned.lock();
        let mut changed = false;
        for tenant in tenants {
            changed |= pending.remove(tenant);
            warned.remove(tenant);
        }
        if changed {
            metrics::gauge!(UNRESOLVED_TENANTS).set(pending.len() as f64);
        }
    }
}

/// The opened tenant keys, under one root key and cluster.
pub(crate) struct TenantKeyStore {
    root: Arc<dyn KeyCustody>,
    cluster: String,
    held: RwLock<HashMap<String, Held>>,
    /// Whether a new keyring may be made now. Unset, none is, and every
    /// tenant answers unknown.
    seals: OnceLock<Box<dyn Fn() -> bool + Send + Sync>>,
    /// Tenants the control plane has said have no key.
    plaintext: RwLock<HashSet<String>>,
    /// Tenants asked about while unknown, for the refresher to resolve.
    unresolved: Mutex<HashSet<String>>,
    /// Tenants any snapshot listed, whether or not their keys opened, or a
    /// catalog or assignment feed named as encrypting. The control plane has
    /// said these have a key, so a per-tenant answer of
    /// "none" that was in flight meanwhile is stale.
    listed: RwLock<HashSet<String>>,
    /// Counts tenant deletions. A per-tenant answer is taken only if none
    /// happened since the ask: see [`Self::mark_plaintext`].
    forgotten: std::sync::atomic::AtomicU64,
    status: Arc<Status>,
    /// Dropped tenants already reported as left out.
    unopened: Mutex<HashSet<String>>,
    wake: Notify,
    /// The open shards' keyrings, rewrapped after each refresh pass.
    shards: OnceLock<Arc<KeyringSource>>,
    /// Wakes [`rewraps`]: a refresh pass ran or an open could not rewrap.
    rewrap_wanted: Notify,
    /// Which answers applied, for a census's `keys_seq` and `behind`.
    applied: Mutex<Applied>,
    /// A tenant's current key changed since the last rewrap pass, and the
    /// copy in the data directory holds the new one.
    current_changed: AtomicBool,
    /// A tenant's current key changed and the copy holding it is not yet
    /// written. No rewrap runs meanwhile: a keyring moved to a key the copy
    /// lacks would not open after a restart with the control plane down.
    unwritten: AtomicBool,
    /// Keyrings on each rewrappable version that the last whole pass at
    /// rest could not reach, `None` before one. A census counting the same
    /// for every version asks for no walk.
    unreachable_at_rest: Mutex<Option<HashMap<KeyId, usize>>>,
    /// The last census counted keyrings on an older version, so the next
    /// rewrap pass also walks the data directory.
    at_rest_wanted: AtomicBool,
    /// Wakes [`censuses`]: a rewrap pass followed a change in a current key.
    census_wanted: Notify,
    /// Tenants a control-plane answer applied for in this process. Only
    /// these get new or rewrapped keyrings: the copy read at start may come
    /// from a restored backup and name as current a version retired since.
    answered: RwLock<HashSet<String>>,
    /// Versions an answer applied in this process named retired. Only a
    /// census started after one is here may drop it.
    retired_seen: Mutex<Retired>,
    /// Retired versions dropped from memory, which the copy leaves out from
    /// its next write.
    dropped: RwLock<Retired>,
}

impl TenantKeyStore {
    /// An empty store whose keys are opened with `root`, for `cluster` (the
    /// metadata group's id, empty when the control plane has none).
    #[cfg(test)]
    pub(crate) fn new(root: Arc<dyn KeyCustody>, cluster: impl Into<String>) -> Self {
        Self::with_status(root, cluster, Arc::default())
    }

    /// [`Self::new`], reporting into `status`.
    pub(crate) fn with_status(
        root: Arc<dyn KeyCustody>,
        cluster: impl Into<String>,
        status: Arc<Status>,
    ) -> Self {
        Self {
            root,
            cluster: cluster.into(),
            held: RwLock::new(HashMap::new()),
            seals: OnceLock::new(),
            plaintext: RwLock::new(HashSet::new()),
            unresolved: Mutex::new(HashSet::new()),
            listed: RwLock::new(HashSet::new()),
            forgotten: std::sync::atomic::AtomicU64::new(0),
            status,
            unopened: Mutex::new(HashSet::new()),
            wake: Notify::new(),
            shards: OnceLock::new(),
            rewrap_wanted: Notify::new(),
            applied: Mutex::new(Applied::default()),
            current_changed: AtomicBool::new(false),
            unwritten: AtomicBool::new(false),
            unreachable_at_rest: Mutex::new(None),
            at_rest_wanted: AtomicBool::new(false),
            census_wanted: Notify::new(),
            answered: RwLock::new(HashSet::new()),
            retired_seen: Mutex::new(HashSet::new()),
            dropped: RwLock::new(HashSet::new()),
        }
    }

    /// The cluster its keys are sealed for.
    pub(crate) fn cluster(&self) -> &str {
        &self.cluster
    }

    /// Rewrap the open shards of `shards` to their tenants' current keys
    /// after each refresh pass, and count those left on an older key. Set
    /// once; a later call is ignored.
    pub(crate) fn rewrap(&self, shards: Arc<KeyringSource>) {
        let _ = self.shards.set(shards);
    }

    /// Rewrap every open keyring wrapped to an older tenant key, and count
    /// those still on one. Costs no I/O when none is.
    pub(crate) fn rewrap_open_shards(&self) {
        let Some(shards) = self.shards.get() else {
            return;
        };
        let done = shards.rewrap_open_shards();
        if done.rewrapped > 0 {
            tracing::info!(
                keyrings = done.rewrapped,
                "rewrapped shard keyrings to their tenants' current keys"
            );
        }
        let older: usize = shards.wrapped_to_older_keys().values().sum();
        self.status.keyrings_on_older_keys(older);
    }

    /// Rewrap every closed shard's and kept copy's keyring under `roots`
    /// that is on an older tenant key, paced, until `stop`.
    pub(crate) fn rewrap_at_rest(&self, roots: &[PathBuf], stop: &dyn Fn() -> bool) {
        let Some(shards) = self.shards.get() else {
            return;
        };
        let done = shards.rewrap_at_rest(roots, REWRAP_AT_REST_PACE, stop);
        if done.rewrapped > 0 {
            tracing::info!(
                keyrings = done.rewrapped,
                "rewrapped closed and kept keyrings to their tenants' current keys"
            );
        }
        if done.failed > 0 {
            metrics::counter!(REWRAP_AT_REST_FAILED_TOTAL).increment(done.failed as u64);
        }
        // A pass that stopped early, or never started, saw only part of
        // the disk: the next census walks again.
        *self.unreachable_at_rest.lock() = done.whole.then(|| done.unreachable.clone());
        if done.whole {
            metrics::gauge!(REWRAP_AT_REST_SKIPPED).set(done.skipped as f64);
        }
    }

    /// `copy` was written to the data directory. Once it holds every
    /// tenant's current key as held here, as any of its versions, a current
    /// key change may be rewrapped to; a copy written from an older merge
    /// does not count. Which version the copy names current does not
    /// matter: one whose newest key did not open here still holds the one
    /// that did.
    pub(crate) fn written(&self, copy: &Snapshot) {
        let holds_current = self.held.read().iter().all(|(tenant, held)| {
            held.current.is_none_or(|current| {
                let kid = current.to_string();
                copy.tenants
                    .get(tenant)
                    .is_some_and(|entry| entry.keys.iter().any(|key| key.kid == kid))
            })
        });
        if holds_current && self.unwritten.swap(false, Ordering::AcqRel) {
            self.current_changed.store(true, Ordering::Release);
        }
        self.rewrap_wanted.notify_one();
    }

    /// Make new keyrings only while `may` answers true. Set once; a later
    /// call is ignored. Until it is set every tenant is unknown, so a shard
    /// that opens first is refused rather than written in the clear.
    pub(crate) fn seal_when(&self, may: impl Fn() -> bool + Send + Sync + 'static) {
        if self.seals.set(Box::new(may)).is_err() {
            tracing::warn!("tenant key sealing gate set twice; keeping the first");
        }
    }

    /// Record that the control plane says `tenant` has no key. Refused for a
    /// tenant a snapshot listed, held or not: that answer is newer than a
    /// per-tenant "none" that was in flight, and a key that failed to open
    /// is not plaintext. Refused too when a tenant was deleted since
    /// `asked_at` (a [`Self::generation`] read before the ask): the tenant
    /// may have been made again with a key, and the answer is about the old one.
    /// Answers whether it was taken.
    fn mark_plaintext(&self, tenant: &str, asked_at: u64) -> bool {
        // The plaintext lock first, as `apply` takes it: the check and the
        // insert see one snapshot.
        let mut plaintext = self.plaintext.write();
        if self.listed.read().contains(tenant) || self.generation() != asked_at {
            return false;
        }
        plaintext.insert(tenant.to_owned());
        drop(plaintext);
        self.unresolved.lock().remove(tenant);
        self.status.resolved([&tenant.to_owned()]);
        true
    }

    /// How many tenant deletions the store has seen.
    fn generation(&self) -> u64 {
        self.forgotten.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Clear what the store has learned about `tenant`'s status: that a
    /// snapshot listed it, that it was asked about, that it is pending. Its
    /// held keys stay.
    fn forget_tenant(&self, tenant: &str) {
        let mut plaintext = self.plaintext.write();
        self.forgotten
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.listed.write().remove(tenant);
        // Plaintext too: a tenant made again under the id is asked about anew.
        plaintext.remove(tenant);
        drop(plaintext);
        self.unresolved.lock().remove(tenant);
        self.status.resolved([&tenant.to_owned()]);
    }

    /// Drop the plaintext mark of `tenant` and discard any per-tenant answer
    /// in flight: a tenant that was deleted and made again may have a key the
    /// earlier "none" does not know of. It is asked about anew on its next
    /// open, and is unknown until then.
    fn tenant_appeared(&self, tenant: &str) {
        let mut plaintext = self.plaintext.write();
        self.forgotten
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        plaintext.remove(tenant);
    }

    /// `tenant` has a key, whether or not it is held here yet: a "no key"
    /// answer from before its first key no longer stands, and one still in
    /// flight, or from a control-plane member that lags, is not taken. Until
    /// the key arrives the tenant is unknown, so its shards are refused.
    fn tenant_encrypts(&self, tenant: &str) {
        if self.listed.read().contains(tenant) {
            return;
        }
        let mut plaintext = self.plaintext.write();
        self.listed.write().insert(tenant.to_owned());
        if plaintext.remove(tenant) {
            tracing::info!(
                tenant,
                "a tenant without an encryption key now has one; its shards open once the key \
                 arrives"
            );
        }
    }

    /// The status the store reports into.
    #[cfg(test)]
    pub(crate) fn status_handle(&self) -> Arc<Status> {
        Arc::clone(&self.status)
    }

    /// [`Self::apply_dropped`] with no tenant dropped, so every key that
    /// does not open is an error, taken as an answer.
    #[cfg(test)]
    pub(crate) fn apply(&self, snapshot: &Snapshot) -> Result<(), Vec<anyhow::Error>> {
        self.apply_dropped(snapshot, &Kept::default())
    }

    /// [`Self::apply`] for the copy in a data directory, which is not an
    /// answer: its tenants open their keyrings but get no new or rewrapped
    /// one. An offline tool takes its copy this way.
    pub(crate) fn apply_copy(&self, snapshot: &Snapshot) -> Result<(), Vec<anyhow::Error>> {
        self.apply_answer(snapshot, &Kept::default(), None, false)
    }

    /// Take `snapshot` as what the control plane says now.
    ///
    /// Each tenant is taken whole or not at all: when one of its keys does
    /// not open, that tenant keeps what it had and the error is returned
    /// with the others. A tenant the snapshot does not list is left as it
    /// is: see the module comment.
    ///
    /// `kept` names what in `snapshot` the control plane no longer lists. A
    /// key of a dropped tenant that does not open is logged, not returned:
    /// after a root rotation it may be under a root no longer held. The
    /// tenant stays unknown, so its shards are refused. A kept version of a
    /// listed tenant that does not open is logged and left out, and the
    /// tenant opens without it.
    #[cfg(test)]
    fn apply_dropped(&self, snapshot: &Snapshot, kept: &Kept) -> Result<(), Vec<anyhow::Error>> {
        self.apply_answer(snapshot, kept, None, true)
    }

    /// [`Self::apply_dropped`] for an answer of `GET /v1/encryption-keys`
    /// that carried `seq`: each tenant it lists that opened is recorded as
    /// applied at `seq`, and each that did not as behind. `answered` is
    /// false for the copy read at start, whose tenants then get no new or
    /// rewrapped keyring until an answer applies for them.
    fn apply_answer(
        &self,
        snapshot: &Snapshot,
        kept: &Kept,
        seq: Option<u64>,
        answered: bool,
    ) -> Result<(), Vec<anyhow::Error>> {
        let mut errors = Vec::new();
        let mut failed = HashSet::new();
        let mut opened = HashMap::new();
        {
            let held = self.held.read();
            for (tenant, sealed) in &snapshot.tenants {
                let (sealed, preopened) =
                    self.without_unopened_versions(tenant, sealed, kept, held.get(tenant));
                match self.open_tenant(tenant, &sealed, held.get(tenant), preopened) {
                    Ok(next) => {
                        opened.insert(tenant.clone(), next);
                    }
                    Err(err) if kept.tenants.contains(tenant) => {
                        if self.first_unopened(tenant) {
                            metrics::counter!(DROPPED_UNOPENED_TOTAL).increment(1);
                            tracing::error!(
                                tenant,
                                error = format!("{err:#}"),
                                "a tenant the control plane no longer lists has a key that does \
                                 not open under the root keys held; leaving it out, and its \
                                 shards will not open"
                            );
                        } else {
                            tracing::debug!(tenant, error = format!("{err:#}"), "still left out");
                        }
                    }
                    Err(err) => {
                        failed.insert(tenant.clone());
                        errors.push(err);
                    }
                }
            }
        }
        {
            let mut applied = self.applied.lock();
            applied.failed.retain(|tenant| !opened.contains_key(tenant));
            applied.failed.extend(failed.iter().cloned());
        }
        let mut held = self.held.write();
        let mut plaintext = self.plaintext.write();
        let mut unresolved = self.unresolved.lock();
        // Listed means the control plane says it has a key, whether or not
        // that key opened here.
        let mut listed = self.listed.write();
        for tenant in snapshot.tenants.keys() {
            plaintext.remove(tenant);
            unresolved.remove(tenant);
            listed.insert(tenant.clone());
        }
        drop(listed);
        // A listed tenant whose key did not open stays unknown, so it is
        // still refused; only a tenant that opened is resolved.
        self.status.resolved(
            opened
                .keys()
                .filter(|tenant| snapshot.tenants.contains_key(*tenant)),
        );
        let newly_answered: Vec<String> = if answered {
            opened
                .keys()
                .filter(|tenant| !kept.tenants.contains(*tenant))
                .cloned()
                .collect()
        } else {
            Vec::new()
        };
        for (tenant, next) in opened {
            if held
                .get(&tenant)
                .is_none_or(|before| before.current != next.current)
            {
                self.unwritten.store(true, Ordering::Release);
            }
            held.insert(tenant, next);
        }
        // After the keys it names are held: a tenant read as answered reads
        // the answer's current key.
        self.answered.write().extend(newly_answered);
        drop(held);
        drop(plaintext);
        drop(unresolved);
        // After the keys are held: a census that reads this `seq` makes no
        // keyring under a version the answer superseded.
        if let Some(seq) = seq {
            let listed = snapshot
                .tenants
                .keys()
                .filter(|tenant| !kept.tenants.contains(*tenant));
            self.answered(seq, listed, &failed);
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    /// Record an answer at `seq` that listed `listed`, of which `failed` did
    /// not apply. Only tenants that applied move to `seq`, so one whose key
    /// never opens holds back only its own retires.
    fn answered<'a>(
        &self,
        seq: u64,
        listed: impl IntoIterator<Item = &'a String>,
        failed: &HashSet<String>,
    ) {
        let listed: Vec<&String> = listed.into_iter().collect();
        // A tenant behind that this answer no longer lists keeps the keys it
        // had, and may still make keyrings under an older version with them.
        let held = self.held.read();
        let mut applied = self.applied.lock();
        let still_behind: std::collections::BTreeSet<String> = applied
            .behind
            .iter()
            .filter(|tenant| !listed.contains(tenant) && held.contains_key(*tenant))
            .cloned()
            .collect();
        drop(held);
        applied.seq = Some(seq);
        applied.behind = still_behind;
        for tenant in listed {
            if failed.contains(tenant) {
                applied.behind.insert(tenant.clone());
            } else {
                applied.tenants.insert(tenant.clone(), seq);
            }
        }
    }

    /// An answer at `seq` that changed nothing: every tenant it lists stands
    /// as the last apply left it.
    fn answered_unchanged<'a>(&self, seq: u64, listed: impl IntoIterator<Item = &'a String>) {
        let failed = self.applied.lock().behind.iter().cloned().collect();
        self.answered(seq, listed, &failed);
    }

    /// An answer that changed nothing applies for each tenant it lists whose
    /// held current key is the one it names.
    fn answered_same(&self, fresh: &Snapshot) {
        let agree: Vec<String> = {
            let held = self.held.read();
            fresh
                .tenants
                .iter()
                .filter(|(tenant, entry)| {
                    held.get(*tenant)
                        .and_then(|held| held.current)
                        .is_some_and(|current| current.to_string() == entry.current)
                })
                .map(|(tenant, _)| tenant.clone())
                .collect()
        };
        self.answered.write().extend(agree.iter().cloned());
        self.unresolved
            .lock()
            .retain(|tenant| !agree.contains(tenant));
        self.status.resolved(&agree);
    }

    /// `keys_seq` and `behind` as a census started now reports them.
    fn applied_view(&self) -> (Option<u64>, Vec<Behind>) {
        let applied = self.applied.lock();
        let behind = applied
            .behind
            .iter()
            .map(|tenant| Behind {
                tenant: tenant.clone(),
                seq: applied.tenants.get(tenant).copied().unwrap_or(0),
            })
            .collect();
        (applied.seq, behind)
    }

    /// A version `live` lists as a key again, after a control plane was
    /// restored from an older export, is no longer retired here. Run as an
    /// answer arrives, before it applies, so a census finishing meanwhile
    /// cannot drop the version once the answer has put it back.
    fn unretire(&self, live: &Snapshot) {
        let listed = |tenant: &str, kid: &str| {
            live.tenants
                .get(tenant)
                .is_some_and(|entry| entry.keys.iter().any(|key| key.kid == kid))
        };
        self.retired_seen
            .lock()
            .retain(|(tenant, kid)| !listed(tenant, kid));
        self.dropped
            .write()
            .retain(|(tenant, kid)| !listed(tenant, kid));
    }

    /// Whether `live` lists a version that a held tenant, not left behind,
    /// lacks: one a census dropped before the answer listing it again
    /// applied. The answer must then apply even when the copy is unchanged.
    fn lacks_listed(&self, live: &Snapshot) -> bool {
        let held = self.held.read();
        let applied = self.applied.lock();
        live.tenants.iter().any(|(tenant, entry)| {
            !applied.left_behind(tenant)
                && held.get(tenant).is_some_and(|have| {
                    entry.keys.iter().any(|key| {
                        !have
                            .keys
                            .keys()
                            .any(|version| version.to_string() == key.kid)
                    })
                })
        })
    }

    /// An answer that applied named `retired`. Kept only for tenants it
    /// applied for: one left behind still holds what it had.
    fn saw_retired(&self, retired: Retired) {
        let retired: Vec<(String, String)> = {
            let answered = self.answered.read();
            let applied = self.applied.lock();
            retired
                .into_iter()
                .filter(|(tenant, _)| !applied.left_behind(tenant) && answered.contains(tenant))
                .collect()
        };
        self.retired_seen.lock().extend(retired);
    }

    /// The versions a census started now may drop.
    fn retired_seen(&self) -> Retired {
        self.retired_seen.lock().clone()
    }

    /// The salvage rule, after `census`, which started once `seen` were
    /// known retired: drop each of `seen` that the census found nothing
    /// under, unless its tenant has offloaded segments naming no version or
    /// it is the tenant's current key here. One the census found is kept,
    /// and its keyrings are rewrapped off it by the next pass at rest.
    /// Nothing is dropped after an incomplete census. Returns what was
    /// dropped.
    fn salvage(&self, seen: &Retired, census: &Census) -> Vec<(String, String)> {
        if !census.complete() {
            return Vec::new();
        }
        let mut still_held = 0;
        let mut drop = Vec::new();
        let found: HashMap<String, _> = census
            .dirs
            .iter()
            .map(|(version, dirs)| (version.to_string(), dirs))
            .collect();
        for (tenant, kid) in seen {
            if let Some(dirs) = found.get(kid) {
                still_held += 1;
                let dirs: Vec<String> = dirs.iter().map(|dir| dir.display().to_string()).collect();
                tracing::error!(
                    tenant,
                    kid,
                    ?dirs,
                    "the control plane retired a tenant key version that keyrings or offloaded \
                     segments here still need; keeping it so they can be rewrapped"
                );
                continue;
            }
            if census.unsure_tenants.contains(tenant) {
                continue;
            }
            drop.push((tenant.clone(), kid.clone()));
        }
        metrics::gauge!(RETIRED_STILL_HELD).set(f64::from(still_held));
        let mut dropped = Vec::new();
        let mut held = self.held.write();
        // An answer during the census may have listed the version again (a
        // control plane restored from an older backup): it is no longer
        // retired. Read under `dropped`, so `unretire` either cleared it
        // first or finds it in `dropped` afterwards.
        let mut gone = self.dropped.write();
        let still = self.retired_seen.lock().clone();
        for (tenant, kid) in drop {
            if !still.contains(&(tenant.clone(), kid.clone())) {
                continue;
            }
            let Some(keys) = held.get_mut(&tenant) else {
                continue;
            };
            // Never this broker's current key, whatever an answer said.
            if keys
                .current
                .is_some_and(|current| current.to_string() == kid)
            {
                continue;
            }
            let before = keys.keys.len();
            keys.keys.retain(|version, _| version.to_string() != kid);
            if gone.insert((tenant.clone(), kid.clone())) | (keys.keys.len() != before) {
                tracing::info!(tenant, kid, "dropped a retired tenant key version");
                dropped.push((tenant, kid));
            }
        }
        if !dropped.is_empty() {
            metrics::counter!(RETIRED_DROPPED_TOTAL).increment(dropped.len() as u64);
        }
        dropped
    }

    /// Whether `version` is some tenant's current key here.
    fn is_current(&self, version: KeyId) -> bool {
        self.held
            .read()
            .values()
            .any(|held| held.current == Some(version))
    }

    /// `sealed` without the kept versions of a listed `tenant` that are not
    /// held and do not open here, each logged and counted once.
    fn without_unopened_versions(
        &self,
        tenant: &str,
        sealed: &Tenant,
        kept: &Kept,
        before: Option<&Held>,
    ) -> (Tenant, HashMap<KeyId, Arc<HybridPrivateKey>>) {
        let mut out = sealed.clone();
        let mut opened = HashMap::new();
        out.keys.retain(|entry| {
            if !kept
                .versions
                .iter()
                .any(|(t, k)| t == tenant && *k == entry.kid)
            {
                return true;
            }
            let err = match self.open_version(tenant, entry, before) {
                Ok(key) => {
                    opened.extend(key);
                    return true;
                }
                Err(err) => err,
            };
            if self.first_unopened(&format!("{tenant}/{}", entry.kid)) {
                metrics::counter!(DROPPED_UNOPENED_TOTAL).increment(1);
                tracing::error!(
                    tenant,
                    kid = entry.kid,
                    error = format!("{err:#}"),
                    "a key version the control plane no longer lists does not open under the \
                     root keys held; leaving it out, and shards wrapped to it will not open"
                );
            }
            false
        });
        (out, opened)
    }

    /// `entry` opened under the root keys held, or `None` when `before`
    /// holds it already. The key is handed on so it is opened once.
    fn open_version(
        &self,
        tenant: &str,
        entry: &Sealed,
        before: Option<&Held>,
    ) -> Result<Option<(KeyId, Arc<HybridPrivateKey>)>> {
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(&entry.sealed)
            .context("not base64")?;
        let key = SealedTenantKey::decode(&bytes).context("does not decode")?;
        if before.is_some_and(|held| held.keys.contains_key(&key.id())) {
            return Ok(None);
        }
        let context = SealedTenantKey::context(&self.cluster, tenant);
        let private = key.open(self.root.as_ref(), &context)?;
        Ok(Some((key.id(), Arc::new(private))))
    }

    /// Whether `tenant` is reported as a dropped tenant left out for the
    /// first time in this process: it is counted and logged once.
    fn first_unopened(&self, tenant: &str) -> bool {
        self.unopened.lock().insert(tenant.to_owned())
    }

    /// Rewrap each held key `kept` names in `snapshot` (a dropped tenant's
    /// keys, and kept versions of listed tenants) that is not under the
    /// current root, so the copy outlives the earlier root. Only a
    /// key that opened here is touched, and a rewrap keeps the sealed private
    /// half, so the entry opens exactly when the one it replaces did. Returns
    /// how many moved.
    fn rewrap_dropped(&self, snapshot: &mut Snapshot, kept: &Kept) -> usize {
        let held = self.held.read();
        let current = self.root.root_id();
        let mut moved = 0;
        for (tenant, entry) in &mut snapshot.tenants {
            let Some(opened) = held.get(tenant) else {
                continue;
            };
            let context = SealedTenantKey::context(&self.cluster, tenant);
            for key in &mut entry.keys {
                if !kept.keeps(tenant, &key.kid) {
                    continue;
                }
                let Some(sealed) = base64::engine::general_purpose::STANDARD
                    .decode(&key.sealed)
                    .ok()
                    .and_then(|bytes| SealedTenantKey::decode(&bytes).ok())
                else {
                    continue;
                };
                if sealed.root() == current || !opened.keys.contains_key(&sealed.id()) {
                    continue;
                }
                match sealed.rewrap(self.root.as_ref(), self.root.as_ref(), &context) {
                    Ok(rewrapped) => {
                        key.sealed =
                            base64::engine::general_purpose::STANDARD.encode(rewrapped.encode());
                        moved += 1;
                        tracing::info!(
                            tenant,
                            kid = key.kid,
                            "moved a key the control plane no longer lists to the current root \
                             key"
                        );
                    }
                    Err(err) => tracing::warn!(
                        tenant,
                        kid = key.kid,
                        error = %err,
                        "cannot move a key the control plane no longer lists to the current \
                         root key"
                    ),
                }
            }
        }
        moved
    }

    /// `tenant`'s keys after `sealed`: what `before` held, plus every key not
    /// held yet, opened. `preopened` are keys of `sealed` already opened.
    fn open_tenant(
        &self,
        tenant: &str,
        sealed: &Tenant,
        before: Option<&Held>,
        preopened: HashMap<KeyId, Arc<HybridPrivateKey>>,
    ) -> Result<Held> {
        let context = SealedTenantKey::context(&self.cluster, tenant);
        let mut keys = before.map(|held| held.keys.clone()).unwrap_or_default();
        keys.extend(preopened);
        let mut current = None;
        for entry in &sealed.keys {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(&entry.sealed)
                .with_context(|| format!("tenant {tenant}: key {} is not base64", entry.kid))?;
            let key = SealedTenantKey::decode(&bytes)
                .with_context(|| format!("tenant {tenant}: key {} does not decode", entry.kid))?;
            let id = key.id();
            anyhow::ensure!(
                id.to_string() == entry.kid,
                "tenant {tenant}: key {} is sealed as {id}",
                entry.kid
            );
            if let std::collections::hash_map::Entry::Vacant(slot) = keys.entry(id) {
                let private = key.open(self.root.as_ref(), &context).with_context(|| {
                    format!(
                        "tenant {tenant}: key {} does not open under this root key for cluster \
                         {:?}",
                        entry.kid, self.cluster
                    )
                })?;
                slot.insert(Arc::new(private));
            }
            if entry.kid == sealed.current {
                current = Some(id);
            }
        }
        anyhow::ensure!(
            current.is_some(),
            "tenant {tenant}: the current key {} is not among its keys",
            sealed.current
        );
        Ok(Held { current, keys })
    }
}

impl TenantKeys for TenantKeyStore {
    fn current(&self, tenant: &str) -> Option<Arc<HybridPrivateKey>> {
        if !self.seals.get().is_some_and(|may| may()) {
            return None;
        }
        let held = self.held.read();
        let entry = held.get(tenant)?;
        entry.keys.get(&entry.current?).cloned()
    }

    fn status(&self, tenant: &str) -> TenantStatus {
        // Not set yet: nothing is known about whether new data may be sealed,
        // so no shard without a keyring may open.
        let Some(may) = self.seals.get() else {
            return TenantStatus::Unknown;
        };
        // The fleet has not finalized sealed storage: an older peer would
        // take a sealed segment for damage, so no new keyring is made and a
        // shard without one stays plaintext until the fleet is ready.
        if !may() {
            return TenantStatus::Plaintext;
        }
        if let Some(key) = self.current(tenant) {
            return TenantStatus::Encrypts(key);
        }
        // Held without a usable current key: not plaintext.
        if self.held.read().contains_key(tenant) {
            return TenantStatus::Unknown;
        }
        if self.plaintext.read().contains(tenant) {
            return TenantStatus::Plaintext;
        }
        let new = self.unresolved.lock().insert(tenant.to_owned());
        self.status.refused(tenant);
        if new {
            self.wake.notify_one();
        }
        TenantStatus::Unknown
    }

    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        self.held.read().get(tenant)?.keys.get(&id).cloned()
    }

    fn rewrap_failed(&self, _tenant: &str) {
        self.rewrap_wanted.notify_one();
    }

    fn may_rewrap(&self) -> bool {
        !self.unwritten.load(Ordering::Acquire)
    }

    fn tenant_of(&self, id: KeyId) -> Option<String> {
        self.held
            .read()
            .iter()
            .find(|(_, held)| held.keys.contains_key(&id))
            .map(|(tenant, _)| tenant.clone())
    }

    fn answered(&self, tenant: &str) -> bool {
        self.answered.read().contains(tenant)
    }

    /// Ask the control plane about `tenant` now, as for an unknown one.
    fn unanswered(&self, tenant: &str) {
        let new = self.unresolved.lock().insert(tenant.to_owned());
        self.status.refused(tenant);
        if new {
            self.wake.notify_one();
        }
    }
}

/// `fresh`, plus every tenant of `before` it leaves out, with that tenant's
/// entry as `before` has it. The tenants left out are returned too.
///
/// What is kept on disk and held in memory: an answer that lists fewer
/// tenants than the broker knows is never taken as those tenants having
/// stopped encrypting. The same goes for a key version: a listed tenant keeps
/// every version `before` has that the answer lacks, sealed as stored, since
/// a control plane restored from an older export lacks versions that shards
/// are still wrapped to. The answer wins for versions both have and for which
/// one is current. A version in `dropped`, retired and dropped by the salvage
/// rule, is not carried over from `before`.
fn keep_dropped(before: &Snapshot, fresh: &Snapshot, dropped: &Retired) -> (Snapshot, Kept) {
    let mut merged = fresh.clone();
    let mut kept = Kept::default();
    for (tenant, entry) in &before.tenants {
        match merged.tenants.get_mut(tenant) {
            None => {
                let mut entry = entry.clone();
                entry.keys.retain(|key| {
                    key.kid == entry.current
                        || !dropped.contains(&(tenant.clone(), key.kid.clone()))
                });
                merged.tenants.insert(tenant.clone(), entry);
                kept.tenants.push(tenant.clone());
            }
            Some(listed) => {
                for kid in merge_versions(listed, entry, tenant, dropped) {
                    kept.versions.push((tenant.clone(), kid));
                }
            }
        }
    }
    (merged, kept)
}

/// Add to `listed` each key of `before` it lacks, as stored, except one of
/// `tenant` in `dropped`. Returns their ids. A version leaves the copy only
/// that way: when the control plane named it retired and the salvage rule
/// dropped it.
fn merge_versions(
    listed: &mut Tenant,
    before: &Tenant,
    tenant: &str,
    dropped: &Retired,
) -> Vec<String> {
    let mut added = Vec::new();
    for key in &before.keys {
        if listed.keys.iter().any(|have| have.kid == key.kid)
            || dropped.contains(&(tenant.to_string(), key.kid.clone()))
        {
            continue;
        }
        listed.keys.push(key.clone());
        added.push(key.kid.clone());
    }
    added
}

/// What [`keep_dropped`] kept that the control plane's answer lacks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Kept {
    /// Tenants the answer does not list at all.
    tenants: Vec<String>,
    /// `(tenant, kid)` of versions of a listed tenant the answer lacks.
    versions: Vec<(String, String)>,
}

impl Kept {
    fn is_empty(&self) -> bool {
        self.tenants.is_empty() && self.versions.is_empty()
    }

    fn keeps(&self, tenant: &str, kid: &str) -> bool {
        self.tenants.iter().any(|kept| kept == tenant)
            || self.versions.iter().any(|(t, k)| t == tenant && k == kid)
    }
}

fn warn_dropped(dropped: &[String]) {
    if dropped.is_empty() {
        return;
    }
    metrics::counter!(TENANTS_DROPPED_TOTAL).increment(dropped.len() as u64);
    tracing::warn!(
        tenants = ?dropped,
        "the control plane no longer lists tenants that had encryption keys; keeping their \
         keys and treating them as encrypting"
    );
}

/// The copy under `root`, or `None` when there is none yet.
pub(crate) fn read(root: &Path) -> Result<Option<Snapshot>> {
    let path = root.join(FILE_NAME);
    match std::fs::read(&path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .with_context(|| format!("parse {}", path.display())),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err).with_context(|| format!("read {}", path.display())),
    }
}

/// Keep `snapshot` under `root`, durably: a crash leaves the old copy or this
/// one.
pub(crate) fn write(root: &Path, snapshot: &Snapshot) -> Result<()> {
    let bytes = serde_json::to_vec(snapshot).context("encode tenant keys")?;
    crate::cluster::controlplane_group::write_file_bytes(root, FILE_NAME, &bytes)
}

/// What the control plane says now.
pub(crate) async fn fetch(
    client: &reqwest::Client,
    base_url: &str,
    credential: Option<&NodeCredential>,
) -> Result<Answer> {
    let url = format!("{}/v1/encryption-keys", base_url.trim_end_matches('/'));
    let request = match credential {
        Some(credential) => client.get(url).bearer_auth(credential.bearer()),
        None => client.get(url),
    };
    request
        .send()
        .await
        .context("encryption keys request")?
        .error_for_status()
        .context("encryption keys status")?
        .json()
        .await
        .context("encryption keys body")
}

/// Where a broker's tenant keys come from.
pub(crate) struct Source {
    pub(crate) client: reqwest::Client,
    pub(crate) base_url: String,
    pub(crate) credential: Option<NodeCredential>,
    /// The data directory the copy is kept in.
    pub(crate) root: PathBuf,
}

/// How long a start with no copy waits for the control plane's answer.
const FIRST_FETCH_BUDGET: Duration = Duration::from_secs(30);
/// How long to wait between those asks.
const FIRST_FETCH_RETRY: Duration = Duration::from_secs(1);

/// Fill `store` before any shard opens.
///
/// The control plane is asked first, and its answer kept. When it cannot be
/// reached, the copy is used; with no copy either, the start is refused
/// after [`FIRST_FETCH_BUDGET`]: opening shards without their tenants' keys
/// would write data in the clear that should be sealed.
///
/// Any key that does not open refuses the start, from either place: the root
/// key or the cluster is not the one the keys were sealed for.
pub(crate) async fn load(store: &Arc<TenantKeyStore>, source: &Source) -> Result<()> {
    let copy = read(&source.root)?;
    let deadline = Instant::now() + FIRST_FETCH_BUDGET;
    let (snapshot, kept, reached, seq, retired) = loop {
        match fetch(&source.client, &source.base_url, source.credential.as_ref()).await {
            Ok(mut answer) => {
                let retired = answer.take_retired();
                let Answer {
                    snapshot: fresh,
                    seq,
                } = answer;
                store.unretire(&fresh);
                store.status.reached(true);
                let (snapshot, kept) = match &copy {
                    Some(copy) => {
                        let (merged, kept) = keep_dropped(copy, &fresh, &store.dropped.read());
                        warn_dropped(&kept.tenants);
                        (merged, kept)
                    }
                    None => (fresh, Kept::default()),
                };
                if copy.as_ref() != Some(&snapshot) {
                    write(&source.root, &snapshot)?;
                }
                break (snapshot, kept, true, seq, Some(retired));
            }
            Err(err) => match &copy {
                Some(copy) => {
                    store.status.reached(false);
                    tracing::warn!(
                        error = format!("{err:#}"),
                        "cannot read tenant encryption keys from the control plane; \
                         using the copy in the data directory"
                    );
                    // Which tenants it still lists is unknown, so every key
                    // must open. No `seq`: the copy says nothing about how
                    // fresh this process's keys are.
                    break (copy.clone(), Kept::default(), false, None, None);
                }
                None if Instant::now() >= deadline => {
                    return Err(err).context(
                        "no tenant encryption keys: the control plane did not answer and the \
                         data directory has no copy",
                    );
                }
                None => tokio::time::sleep(FIRST_FETCH_RETRY).await,
            },
        }
    };
    // The copy alone is not an answer: see `TenantKeyStore::answered`.
    let applied = apply(store, snapshot.clone(), kept.clone(), seq, reached).await?;
    applied.map_err(|errors| {
        let lines: Vec<String> = errors.iter().map(|err| format!("{err:#}")).collect();
        let hint = if reached {
            ""
        } else {
            " (the control plane did not answer: after a root rotation, start with it \
             reachable or with the earlier root in FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES)"
        };
        anyhow::anyhow!(
            "tenant encryption keys do not open{hint}: {}",
            lines.join("; ")
        )
    })?;
    if let Some(retired) = retired {
        store.saw_retired(retired);
    }
    // What was applied is on disk: written above, or read from the copy.
    store.written(&snapshot);
    let (rewrapped, moved) = rewrap_dropped(store, snapshot, kept).await?;
    if moved > 0 {
        write(&source.root, &rewrapped)?;
    }
    Ok(())
}

/// [`TenantKeyStore::apply_answer`] on a blocking thread: opening a key may
/// ask a KMS, and its custody blocks on its own client.
async fn apply(
    store: &Arc<TenantKeyStore>,
    snapshot: Snapshot,
    kept: Kept,
    seq: Option<u64>,
    answered: bool,
) -> Result<Result<(), Vec<anyhow::Error>>> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || store.apply_answer(&snapshot, &kept, seq, answered))
        .await
        .context("open tenant encryption keys")
}

/// [`TenantKeyStore::rewrap_dropped`] on a blocking thread, for the same
/// reason. Returns `snapshot` with the moved entries, and how many moved.
async fn rewrap_dropped(
    store: &Arc<TenantKeyStore>,
    mut snapshot: Snapshot,
    kept: Kept,
) -> Result<(Snapshot, usize)> {
    if kept.is_empty() {
        return Ok((snapshot, 0));
    }
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || {
        let moved = store.rewrap_dropped(&mut snapshot, &kept);
        (snapshot, moved)
    })
    .await
    .context("move tenant encryption keys to the current root")
}

/// Ask the control plane every `interval` until `shutdown`, taking and
/// keeping each answer. A key that does not open is logged, and its tenant
/// keeps the keys it had.
pub(crate) async fn follow(
    store: Arc<TenantKeyStore>,
    source: Source,
    interval: Duration,
    shutdown: CancellationToken,
) {
    let mut last: Option<Snapshot> = read(&source.root).ok().flatten();
    let mut last_warned: Option<Instant> = None;
    let mut last_dropped: Vec<String> = Vec::new();
    let mut retry_at = Backoff::default();
    let mut last_refresh: Option<Instant> = None;
    tokio::spawn(rewraps(
        Arc::clone(&store),
        vec![source.root.clone()],
        shutdown.clone(),
    ));
    tokio::spawn(censuses(
        Arc::clone(&store),
        vec![source.root.clone()],
        shutdown.clone(),
    ));
    loop {
        let woken = tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(interval) => false,
            () = store.wake.notified() => true,
        };
        let (asked, resolved) = resolve_unresolved(&store, &source, &mut last, &mut retry_at).await;
        // A wake from a shard open that asked nothing new is not a reason to
        // fetch every tenant's keys again before the interval is up.
        let due = !woken || asked > 0 || last_refresh.is_none_or(|at| at.elapsed() >= interval);
        if !due {
            continue;
        }
        // Whatever the per-tenant asks found: one tenant that will not
        // resolve must not stop the others' rotations being taken.
        last_refresh = Some(Instant::now());
        let refreshed = refresh(&store, &source, &mut last, &mut last_dropped).await;
        // Every pass, changed or not: a rewrap that failed is tried again and
        // the count of keyrings on older keys follows shards that closed.
        store.rewrap_wanted.notify_one();
        let result = match (resolved, refreshed) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(err), Ok(())) | (Ok(()), Err(err)) => Err(err),
            (Err(first), Err(second)) => Err(anyhow::anyhow!("{first:#}; {second:#}")),
        };
        store.status.reached(result.is_ok());
        match result {
            Ok(()) => {
                if last_warned.take().is_some() {
                    tracing::info!("tenant encryption keys refresh again");
                }
            }
            Err(err) => {
                metrics::counter!(REFRESH_ERRORS_TOTAL).increment(1);
                let now = Instant::now();
                if last_warned.is_none_or(|warned| now.duration_since(warned) >= WARN_EVERY) {
                    last_warned = Some(now);
                    tracing::warn!(
                        error = format!("{err:#}"),
                        "cannot refresh tenant encryption keys; shards that open meanwhile \
                         use the keys already held"
                    );
                } else {
                    tracing::debug!(error = format!("{err:#}"), "tenant key refresh failed");
                }
            }
        }
    }
}

/// Rewrap open keyrings each time it is asked, until `shutdown`, on a
/// blocking thread of its own: each rewrap syncs a file, and the refresher
/// must not wait on them before it resolves the next tenant. Asks that come
/// while one runs make one more pass.
///
/// A pass that follows a change in a current key, or a census that counted
/// keyrings on an older version, then walks `roots` for closed shards and
/// kept copies. Not every pass walks: that reads every keyring on disk, and
/// a pass runs after every refresh.
async fn rewraps(store: Arc<TenantKeyStore>, roots: Vec<PathBuf>, shutdown: CancellationToken) {
    let mut held_since: Option<(Instant, bool)> = None;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = store.rewrap_wanted.notified() => {}
        }
        // Asked again once the copy is written.
        if store.unwritten.load(Ordering::Acquire) {
            metrics::gauge!(REWRAPS_HELD).set(1.0);
            let (since, warned) = held_since.get_or_insert((Instant::now(), false));
            if !*warned && since.elapsed() >= REWRAPS_HELD_WARN_AFTER {
                *warned = true;
                tracing::warn!(
                    "keyring rewraps are held: the tenant keys copy in the data directory \
                     does not yet hold a new current key, so no keyring moves to it"
                );
            }
            continue;
        }
        if held_since.take().is_some_and(|(_, warned)| warned) {
            tracing::info!("keyring rewraps resume: the tenant keys copy holds the current keys");
        }
        metrics::gauge!(REWRAPS_HELD).set(0.0);
        let changed = store.current_changed.swap(false, Ordering::AcqRel);
        let at_rest = store.at_rest_wanted.swap(false, Ordering::AcqRel) || changed;
        let pass = Arc::clone(&store);
        let roots = roots.clone();
        let stop = shutdown.clone();
        let ran = tokio::task::spawn_blocking(move || {
            pass.rewrap_open_shards();
            if at_rest {
                pass.rewrap_at_rest(&roots, &|| stop.is_cancelled());
            }
        })
        .await;
        if let Err(err) = ran {
            tracing::warn!(error = %err, "keyring rewrap pass failed");
        }
        if changed {
            store.census_wanted.notify_one();
        }
    }
}

/// Take a census of every keyring under `roots` at start, after each rewrap
/// pass that follows a change in a tenant's current key, and every
/// [`CENSUS_EVERY`] otherwise, until `shutdown`.
pub(crate) async fn censuses(
    store: Arc<TenantKeyStore>,
    roots: Vec<PathBuf>,
    shutdown: CancellationToken,
) {
    let since = Instant::now();
    let mut due = since;
    loop {
        if Instant::now() >= due {
            take_census(&store, &roots).await;
            due = Instant::now() + CENSUS_EVERY;
        }
        store.status.census_age(since);
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(CENSUS_AGE_EVERY) => {}
            () = store.census_wanted.notified() => due = Instant::now(),
        }
    }
}

/// One census, on a blocking thread: it reads every keyring on disk.
pub(crate) async fn take_census(store: &Arc<TenantKeyStore>, roots: &[PathBuf]) {
    let Some(shards) = store.shards.get().cloned() else {
        return;
    };
    // Read before the walk: a census reports the keys it was taken against,
    // and may drop only versions known retired before it started.
    let (keys_seq, behind) = store.applied_view();
    let retired = store.retired_seen();
    let started_at_millis = felix_common::clock::system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |since| {
            u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
        });
    let roots = roots.to_vec();
    let census = match tokio::task::spawn_blocking(move || Census::take(&roots, &shards)).await {
        Ok(census) => census,
        Err(err) => {
            tracing::warn!(error = %err, "keyring census failed");
            store.status.census_failed(&err.to_string());
            return;
        }
    };
    if let Some(why) = &census.incomplete {
        tracing::warn!(reason = %why, "keyring census incomplete; it is taken again later");
    }
    let versions: HashSet<KeyId> = census
        .keyrings
        .keys()
        .chain(census.offloaded.keys())
        .copied()
        .collect();
    let mut older: Vec<Older> = versions
        .into_iter()
        .map(|version| Older {
            kid: version.to_string(),
            keyrings: census.keyrings.get(&version).copied().unwrap_or(0),
            offloaded: census.offloaded.get(&version).copied().unwrap_or(0),
        })
        .collect();
    older.sort_by(|a, b| a.kid.cmp(&b.kid));
    let on_older = |counts: &HashMap<KeyId, usize>| -> usize {
        counts
            .iter()
            .filter(|(version, _)| !store.is_current(**version))
            .map(|(_, count)| count)
            .sum()
    };
    let (keyrings_on_older, offloaded_on_older) =
        (on_older(&census.keyrings), on_older(&census.offloaded));
    // Closed or kept keyrings a rewrap has not moved yet, or one that
    // failed: the next pass walks the disk for them. Only versions a pass
    // can rewrap count, and a walk is skipped only when, for each, the
    // census counts exactly what the last whole pass could not reach, so a
    // keyring no walk can move does not cost one every census.
    let walk = store.shards.get().is_some_and(|shards| {
        let unreachable = store.unreachable_at_rest.lock();
        census
            .keyrings
            .iter()
            .filter(|(version, _)| shards.rewrappable(**version))
            .any(|(version, keyrings)| {
                unreachable
                    .as_ref()
                    .is_none_or(|left| left.get(version).copied().unwrap_or(0) != *keyrings)
            })
    });
    if walk {
        store.at_rest_wanted.store(true, Ordering::Release);
        store.rewrap_wanted.notify_one();
    }
    // The copy leaves a dropped version out from the next refresh's write.
    store.salvage(&retired, &census);
    store.status.census_taken(
        CensusReport {
            started_at_millis,
            complete: census.complete(),
            incomplete: census.incomplete.as_ref().map(ToString::to_string),
            keys_seq,
            behind,
            older,
            unsure_tenants: census.unsure_tenants.iter().cloned().collect(),
        },
        keyrings_on_older,
        offloaded_on_older,
    );
}

/// Ask about each tenant that opened a shard while unknown: its keys when it
/// has some, none when the control plane says it has none. Any other answer
/// leaves it unknown, and the next open asks again.
///
/// A tenant that failed is not asked about again for [`TENANT_RETRY`], so one
/// that keeps failing does not cost a fetch every pass. Returns how many were
/// asked, with the failures.
async fn resolve_unresolved(
    store: &Arc<TenantKeyStore>,
    source: &Source,
    last: &mut Option<Snapshot>,
    retry_at: &mut Backoff,
) -> (usize, Result<()>) {
    let now = Instant::now();
    // A deleted tenant made again must not wait out its old failures.
    if retry_at.generation != store.generation() {
        retry_at.generation = store.generation();
        retry_at.at.clear();
    }
    retry_at.at.retain(|_, at| *at > now);
    let asked: Vec<String> = store
        .unresolved
        .lock()
        .drain()
        .filter(|tenant| !retry_at.at.contains_key(tenant))
        .collect();
    let count = asked.len();
    let mut failed = Vec::new();
    for tenant in asked {
        let asked_at = store.generation();
        match fetch_tenant(source, &tenant).await {
            Ok(Some(keys)) => {
                let fresh = Snapshot {
                    tenants: BTreeMap::from([(tenant.clone(), keys)]),
                };
                match apply(store, fresh.clone(), Kept::default(), None, true).await {
                    Ok(Ok(())) => {}
                    Ok(Err(errors)) => {
                        failed.extend(errors);
                        retry_at.at.insert(tenant, Instant::now() + TENANT_RETRY);
                        continue;
                    }
                    Err(err) => {
                        failed.push(err);
                        continue;
                    }
                }
                let mut kept = last.take().or_else(|| read(&source.root).ok().flatten());
                let kept = kept.get_or_insert_with(Snapshot::default);
                for (id, entry) in fresh.tenants {
                    match kept.tenants.get_mut(&id) {
                        Some(have) => {
                            let mut merged = entry;
                            merge_versions(&mut merged, have, &id, &store.dropped.read().clone());
                            *have = merged;
                        }
                        None => {
                            kept.tenants.insert(id, entry);
                        }
                    }
                }
                if let Err(err) = write(&source.root, kept) {
                    failed.push(err);
                    continue;
                }
                store.written(kept);
                *last = Some(kept.clone());
            }
            Ok(None) => {
                // A tenant a snapshot listed that the control plane no longer
                // lists: it keeps its keys but gets no new keyring until it is
                // listed again. Asked again only after a pause, so its shard
                // opens retrying do not each cost a fetch.
                if !store.mark_plaintext(&tenant, asked_at) && store.listed.read().contains(&tenant)
                {
                    retry_at.at.insert(tenant, Instant::now() + TENANT_RETRY);
                }
            }
            Err(err) => {
                failed.push(err.context(format!("tenant {tenant}")));
                retry_at.at.insert(tenant, Instant::now() + TENANT_RETRY);
            }
        }
    }
    let result = match failed.len() {
        0 => Ok(()),
        _ => {
            let lines: Vec<String> = failed.iter().map(|err| format!("{err:#}")).collect();
            Err(anyhow::anyhow!("{}", lines.join("; ")))
        }
    };
    (count, result)
}

/// One tenant's keys, or `None` when the control plane has none for it.
async fn fetch_tenant(source: &Source, tenant: &str) -> Result<Option<Tenant>> {
    let mut url = reqwest::Url::parse(&source.base_url).context("control plane url")?;
    url.path_segments_mut()
        .map_err(|()| anyhow::anyhow!("control plane url cannot take a path"))?
        .pop_if_empty()
        .extend(["v1", "tenants", tenant, "encryption-keys"]);
    let request = match &source.credential {
        Some(credential) => source.client.get(url).bearer_auth(credential.bearer()),
        None => source.client.get(url),
    };
    let response = request.send().await.context("encryption keys request")?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    let mut keys: Tenant = response
        .error_for_status()
        .context("encryption keys status")?
        .json()
        .await
        .context("encryption keys body")?;
    // Only a whole answer's tombstones count (`TenantKeyStore::saw_retired`).
    keys.retired.clear();
    Ok(Some(keys))
}

async fn refresh(
    store: &Arc<TenantKeyStore>,
    source: &Source,
    last: &mut Option<Snapshot>,
    last_dropped: &mut Vec<String>,
) -> Result<()> {
    let mut answer = fetch(&source.client, &source.base_url, source.credential.as_ref()).await?;
    let retired = answer.take_retired();
    let Answer {
        snapshot: fresh,
        seq,
    } = answer;
    store.unretire(&fresh);
    let (snapshot, kept) = match last.as_ref() {
        Some(before) => {
            let (merged, kept) = keep_dropped(before, &fresh, &store.dropped.read().clone());
            if *last_dropped != kept.tenants {
                warn_dropped(&kept.tenants);
                last_dropped.clone_from(&kept.tenants);
            }
            // Before the comparison: a kept key is held from an earlier
            // apply, and moving it changes the copy.
            let (merged, _) = rewrap_dropped(store, merged, kept.clone()).await?;
            if merged == *before && !store.lacks_listed(&fresh) {
                store.answered_same(&fresh);
                if let Some(seq) = seq {
                    store.answered_unchanged(seq, fresh.tenants.keys());
                }
                store.saw_retired(retired);
                return Ok(());
            }
            (merged, kept)
        }
        None => (fresh.clone(), Kept::default()),
    };
    let applied = apply(store, snapshot.clone(), kept, seq, true).await?;
    // Kept even when a tenant's key did not open: the next start checks
    // every key again and refuses rather than use one that does not.
    write(&source.root, &snapshot)?;
    store.saw_retired(retired);
    store.written(&snapshot);
    *last = Some(snapshot);
    applied.map_err(|errors| {
        let lines: Vec<String> = errors.iter().map(|err| format!("{err:#}")).collect();
        anyhow::anyhow!("{}", lines.join("; "))
    })
}

#[cfg(test)]
mod tests;
