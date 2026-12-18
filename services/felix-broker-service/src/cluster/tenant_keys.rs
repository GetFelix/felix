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
//! current: a tenant it no longer lists makes no new keyrings. Older keys stay
//! held for the rest of the run, because a shard's keyring names the key it
//! was wrapped to, and a rotation does not rewrap existing keyrings.
//!
//! A shard that opened before its tenant had a key stays plaintext until it
//! next opens: the keyring is made when a shard opens, not when a key
//! arrives.
//!
//! No new keyring is made until [`TenantKeyStore::seal_when`] says so: a
//! cluster member waits for its fleet to finalize `encrypted_storage`, since
//! a build that predates it takes a sealed segment for damage. A keyring
//! already on disk opens either way.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use base64::Engine as _;
use felix_keys::{HybridPrivateKey, KeyCustody, KeyId, SealedTenantKey};
use felix_storage::encryption::{TenantKeys, TenantStatus};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use crate::cluster::credential::NodeCredential;

/// The sealed keys' copy in the data directory.
pub(crate) const FILE_NAME: &str = "tenant_keys";

/// Refreshes that failed, for any reason, including a key that would not
/// open.
const REFRESH_ERRORS_TOTAL: &str = "felix_tenant_keys_refresh_errors_total";

/// How often a refresh that keeps failing is warned about again.
const WARN_EVERY: Duration = Duration::from_secs(60);

/// What `GET /v1/encryption-keys` answers, and what [`FILE_NAME`] holds.
/// Fields the broker does not use (a key's creation time) are dropped.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Snapshot {
    #[serde(default)]
    pub(crate) tenants: BTreeMap<String, Tenant>,
}

/// One tenant's sealed keys, oldest first, and which is current.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Tenant {
    pub(crate) current: String,
    pub(crate) keys: Vec<Sealed>,
}

/// One sealed key: its id and the base64 of [`SealedTenantKey::encode`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Sealed {
    pub(crate) kid: String,
    pub(crate) sealed: String,
}

/// A tenant's opened keys.
#[derive(Default)]
struct Held {
    current: Option<KeyId>,
    keys: HashMap<KeyId, Arc<HybridPrivateKey>>,
}

/// The opened tenant keys, under one root key and cluster.
pub(crate) struct TenantKeyStore {
    root: Arc<dyn KeyCustody>,
    cluster: String,
    held: RwLock<HashMap<String, Held>>,
    /// Whether a new keyring may be made now. Unset, none is.
    seals: OnceLock<Box<dyn Fn() -> bool + Send + Sync>>,
    /// Tenants the control plane lists with a key that has not opened here,
    /// and that have no current key held from before. Taken after `held`.
    unopened: RwLock<HashSet<String>>,
}

impl TenantKeyStore {
    /// An empty store whose keys are opened with `root`, for `cluster` (the
    /// metadata group's id, empty when the control plane has none).
    pub(crate) fn new(root: Arc<dyn KeyCustody>, cluster: impl Into<String>) -> Self {
        Self {
            root,
            cluster: cluster.into(),
            held: RwLock::new(HashMap::new()),
            seals: OnceLock::new(),
            unopened: RwLock::new(HashSet::new()),
        }
    }

    /// Make new keyrings only while `may` answers true. Set once, before any
    /// shard opens; a later call is ignored. Until it is set no tenant has a
    /// current key, so a shard without a keyring opens plaintext.
    pub(crate) fn seal_when(&self, may: impl Fn() -> bool + Send + Sync + 'static) {
        if self.seals.set(Box::new(may)).is_err() {
            tracing::warn!("tenant key sealing gate set twice; keeping the first");
        }
    }

    /// Take `snapshot` as what the control plane says now.
    ///
    /// Each tenant is taken whole or not at all: when one of its keys does
    /// not open, that tenant keeps what it had and the error is returned
    /// with the others. A tenant the snapshot does not list keeps its keys
    /// but has none current, so it makes no new keyrings. A listed tenant
    /// left with no current key is unknown: its shards without a keyring do
    /// not open, rather than write plaintext for a tenant that encrypts.
    pub(crate) fn apply(&self, snapshot: &Snapshot) -> Result<(), Vec<anyhow::Error>> {
        let mut errors = Vec::new();
        let mut opened = HashMap::new();
        {
            let held = self.held.read();
            for (tenant, sealed) in &snapshot.tenants {
                match self.open_tenant(tenant, sealed, held.get(tenant)) {
                    Ok(next) => {
                        opened.insert(tenant.clone(), next);
                    }
                    Err(err) => errors.push(err),
                }
            }
        }
        let mut held = self.held.write();
        for (tenant, entry) in held.iter_mut() {
            if !snapshot.tenants.contains_key(tenant) {
                entry.current = None;
            }
        }
        for (tenant, next) in opened {
            held.insert(tenant, next);
        }
        let mut unopened = self.unopened.write();
        unopened.clear();
        for tenant in snapshot.tenants.keys() {
            if held.get(tenant).is_none_or(|entry| entry.current.is_none()) {
                unopened.insert(tenant.clone());
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    /// `tenant`'s keys after `sealed`: what `before` held, plus every key not
    /// held yet, opened.
    fn open_tenant(&self, tenant: &str, sealed: &Tenant, before: Option<&Held>) -> Result<Held> {
        let context = SealedTenantKey::context(&self.cluster, tenant);
        let mut keys = before.map(|held| held.keys.clone()).unwrap_or_default();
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
        // Until the fleet seals, no new keyring is made, so a shard without
        // one opens plaintext whatever this node holds.
        if !self.seals.get().is_some_and(|may| may()) {
            return TenantStatus::Plaintext;
        }
        let held = self.held.read();
        if let Some(key) = held
            .get(tenant)
            .and_then(|entry| entry.keys.get(&entry.current?))
        {
            return TenantStatus::Encrypts(Arc::clone(key));
        }
        if self.unopened.read().contains(tenant) {
            TenantStatus::Unknown
        } else {
            TenantStatus::Plaintext
        }
    }

    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        self.held.read().get(tenant)?.keys.get(&id).cloned()
    }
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
) -> Result<Snapshot> {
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
    let snapshot = loop {
        match fetch(&source.client, &source.base_url, source.credential.as_ref()).await {
            Ok(snapshot) => {
                if copy.as_ref() != Some(&snapshot) {
                    write(&source.root, &snapshot)?;
                }
                break snapshot;
            }
            Err(err) => match &copy {
                Some(copy) => {
                    tracing::warn!(
                        error = format!("{err:#}"),
                        "cannot read tenant encryption keys from the control plane; \
                         using the copy in the data directory"
                    );
                    break copy.clone();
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
    apply(store, snapshot).await?.map_err(|errors| {
        let lines: Vec<String> = errors.iter().map(|err| format!("{err:#}")).collect();
        anyhow::anyhow!("tenant encryption keys do not open: {}", lines.join("; "))
    })
}

/// [`TenantKeyStore::apply`] on a blocking thread: opening a key may ask a
/// KMS, and its custody blocks on its own client.
async fn apply(
    store: &Arc<TenantKeyStore>,
    snapshot: Snapshot,
) -> Result<Result<(), Vec<anyhow::Error>>> {
    let store = Arc::clone(store);
    tokio::task::spawn_blocking(move || store.apply(&snapshot))
        .await
        .context("open tenant encryption keys")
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
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(interval) => {}
        }
        let result = refresh(&store, &source, &mut last).await;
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

async fn refresh(
    store: &Arc<TenantKeyStore>,
    source: &Source,
    last: &mut Option<Snapshot>,
) -> Result<()> {
    let snapshot = fetch(&source.client, &source.base_url, source.credential.as_ref()).await?;
    if last.as_ref() == Some(&snapshot) {
        return Ok(());
    }
    let applied = apply(store, snapshot.clone()).await?;
    // Kept even when a tenant's key did not open: the next start checks
    // every key again and refuses rather than use one that does not.
    write(&source.root, &snapshot)?;
    *last = Some(snapshot);
    applied.map_err(|errors| {
        let lines: Vec<String> = errors.iter().map(|err| format!("{err:#}")).collect();
        anyhow::anyhow!("{}", lines.join("; "))
    })
}

#[cfg(test)]
mod tests;
