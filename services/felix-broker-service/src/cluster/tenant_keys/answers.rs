//! Taking an answer about tenant keys: a whole one, one tenant's, or the
//! copy in the data directory.
//!
//! [`Answers`] owns the copy ([`FILE_NAME`]) and is the only thing that
//! applies an answer to the [`TenantKeyStore`]. Callers fetch and hand over.
//! Every answer goes through the same steps, and a mistake in their order
//! can leave a shard that no restart can open:
//!
//! 1. **Note what is listed again.** Before anything else, so a census that
//!    finishes meanwhile does not drop a version this answer lists.
//! 2. **Merge with the copy.** A tenant or a version the answer leaves out
//!    is kept: a control plane restored from an older export lacks versions
//!    that shards are still wrapped to. Only the salvage rule removes one.
//! 3. **Move what was kept to the current root**, for each kept key that is
//!    held. A root rotation reseals only what the control plane lists. This
//!    comes before the comparison with the copy, since a move alone changes
//!    it. At a start nothing is held yet, so it runs after step 4, and only
//!    when every key opened: a refused start may go back to the earlier
//!    root.
//! 4. **Apply**, opening each key. A tenant whose key does not open keeps
//!    what it had. Rewraps stop here if a current key changed.
//! 5. **Write the copy**, also when a listed key did not open: the next
//!    start checks every key again and refuses rather than use one that does
//!    not. What the copy should hold is kept in memory first, so a write
//!    that fails is made again with the next answer and loses nothing.
//! 6. **Note what is retired**, only from a whole answer. A census started
//!    after this may drop it.
//! 7. **Let rewraps go on**, once the copy on disk holds every current key.
//!    A keyring moved earlier would not open after a restart that has only
//!    the copy.
//!
//! One tenant's answer says nothing about the others, so it moves no `seq`
//! and retires nothing, and it is not kept when its key does not open: the
//! whole answer that follows decides. The copy at a start is not an answer:
//! see `TenantKeyStore::answered`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

use super::TenantKeyStore;

/// The sealed keys' copy in the data directory.
pub(crate) const FILE_NAME: &str = "tenant_keys";

/// Held tenants an answer from the control plane left out.
const TENANTS_DROPPED_TOTAL: &str = "felix_tenant_keys_dropped_by_snapshot_total";

/// How long a tenant whose keys would not resolve waits before it is asked
/// about again.
const TENANT_RETRY: Duration = Duration::from_secs(30);

/// Takes each answer into the store and the copy, in the order the module
/// comment gives.
pub(crate) struct Answers {
    store: Arc<TenantKeyStore>,
    /// The data directory the copy is kept in.
    dir: PathBuf,
    /// What the copy should hold; `None` when there has never been one.
    copy: Option<Snapshot>,
    /// The last write of `copy` failed, so the file is older than it.
    unsaved: bool,
    /// Tenants the last whole answer left out, to warn once per change.
    left_out: Vec<String>,
    retry: Retry,
}

/// A whole answer merged with the copy.
struct Merged {
    /// What the control plane listed.
    fresh: Snapshot,
    /// That, plus what `kept` names from the copy.
    snapshot: Snapshot,
    kept: Kept,
    seq: Option<u64>,
    retired: Retired,
}

/// When each tenant that failed to resolve may be asked about again.
#[derive(Default)]
struct Retry {
    at: HashMap<String, Instant>,
    /// The store's deletion count the entries were made under.
    generation: u64,
}

/// A question about one tenant, made before it is sent: a tenant deleted
/// while the answer is on its way makes a "no key" answer stale.
pub(crate) struct Ask {
    tenant: String,
    generation: u64,
}

impl Answers {
    /// Takes answers into `store` and the copy under `dir`. A copy that does
    /// not read is an error: keys it alone held would be written over.
    pub(crate) fn open(store: Arc<TenantKeyStore>, dir: PathBuf) -> Result<Self> {
        Ok(Self {
            copy: read(&dir)?,
            store,
            dir,
            unsaved: false,
            left_out: Vec::new(),
            retry: Retry::default(),
        })
    }

    /// Whether a start can go on without the control plane.
    pub(crate) fn has_copy(&self) -> bool {
        self.copy.is_some()
    }

    /// Take the control plane's whole answer at a start, before any shard
    /// opens. A listed key that does not open refuses the start.
    pub(crate) async fn start(&mut self, answer: Answer) -> Result<()> {
        let Merged {
            mut snapshot,
            kept,
            seq,
            retired,
            ..
        } = self.merge(answer);
        let applied = self
            .apply(snapshot.clone(), kept.clone(), seq, true)
            .await?;
        if applied.is_ok() {
            snapshot = self.move_kept_to_current_root(snapshot, kept).await?;
        }
        self.keep(snapshot, retired)?;
        applied.map_err(|errors| refused(errors, ""))
    }

    /// Start from the copy, with the control plane down. Which tenants it
    /// still lists is unknown, so every key must open.
    pub(crate) async fn start_from_copy(&mut self) -> Result<()> {
        let copy = self.copy.clone().context("no copy to start from")?;
        self.apply(copy.clone(), Kept::default(), None, false)
            .await?
            .map_err(|errors| {
                refused(
                    errors,
                    " (the control plane did not answer: after a root rotation, start with it \
                     reachable or with the earlier root in \
                     FELIX_ENCRYPTION_PREVIOUS_ROOT_KEY_FILES)",
                )
            })?;
        self.store.written(&copy);
        Ok(())
    }

    /// Take the control plane's whole answer in a running broker. The errors
    /// name each tenant whose key did not open; the others are taken.
    pub(crate) async fn take(&mut self, answer: Answer) -> Result<()> {
        let Merged {
            fresh,
            snapshot,
            kept,
            seq,
            retired,
        } = self.merge(answer);
        let snapshot = self
            .move_kept_to_current_root(snapshot, kept.clone())
            .await?;
        let unchanged = self.copy.as_ref() == Some(&snapshot) && !self.unsaved;
        if unchanged && !self.store.lacks_listed(&fresh) {
            self.store.answered_same(&fresh);
            if let Some(seq) = seq {
                self.store.answered_unchanged(seq, fresh.tenants.keys());
            }
            self.store.saw_retired(retired);
            return Ok(());
        }
        let applied = self.apply(snapshot.clone(), kept, seq, true).await?;
        self.keep(snapshot, retired)?;
        applied.map_err(joined)
    }

    /// The tenants to ask about now: each that a shard open was refused for
    /// while unknown. One that failed waits [`TENANT_RETRY`], so one that
    /// keeps failing does not cost a fetch every pass; its next open asks
    /// again.
    pub(crate) fn due(&mut self) -> Vec<String> {
        let now = Instant::now();
        // A deleted tenant made again must not wait out its old failures.
        let generation = self.store.generation();
        if self.retry.generation != generation {
            self.retry = Retry {
                at: HashMap::new(),
                generation,
            };
        }
        self.retry.at.retain(|_, at| *at > now);
        self.store
            .unresolved
            .lock()
            .drain()
            .filter(|tenant| !self.retry.at.contains_key(tenant))
            .collect()
    }

    /// The question to [`Self::take_one`] the answer of. Make it just before
    /// the fetch.
    pub(crate) fn ask(&self, tenant: &str) -> Ask {
        Ask {
            tenant: tenant.to_owned(),
            generation: self.store.generation(),
        }
    }

    /// Take the answer to `ask`: the tenant's keys, or `None` when the
    /// control plane has none for it. A failed fetch leaves it unknown.
    pub(crate) async fn take_one(
        &mut self,
        ask: Ask,
        answer: Result<Option<Tenant>>,
    ) -> Result<()> {
        let Ask { tenant, generation } = ask;
        let mut keys = match answer {
            Ok(Some(keys)) => keys,
            Ok(None) => {
                // A tenant a snapshot listed that the control plane no longer
                // lists keeps its keys but gets no new keyring until it is
                // listed again. Asked again only after a pause, so its shard
                // opens retrying do not each cost a fetch.
                if !self.store.mark_plaintext(&tenant, generation)
                    && self.store.listed.read().contains(&tenant)
                {
                    self.retry_later(tenant);
                }
                return Ok(());
            }
            Err(err) => {
                let err = err.context(format!("tenant {tenant}"));
                self.retry_later(tenant);
                return Err(err);
            }
        };
        // Only a whole answer's tombstones count (step 6).
        keys.retired.clear();
        let one = Snapshot {
            tenants: BTreeMap::from([(tenant.clone(), keys.clone())]),
        };
        if let Err(errors) = self.apply(one, Kept::default(), None, true).await? {
            self.retry_later(tenant);
            return Err(joined(errors));
        }
        let mut copy = self.copy.clone().unwrap_or_default();
        if let Some(before) = copy.tenants.get(&tenant) {
            merge_versions(&mut keys, before, &tenant, &self.store.dropped.read());
        }
        copy.tenants.insert(tenant, keys);
        self.keep(copy, Retired::new())
    }

    fn retry_later(&mut self, tenant: String) {
        self.retry.at.insert(tenant, Instant::now() + TENANT_RETRY);
    }

    /// Steps 1 and 2.
    fn merge(&mut self, mut answer: Answer) -> Merged {
        let retired = answer.take_retired();
        let Answer {
            snapshot: fresh,
            seq,
        } = answer;
        self.store.unretire(&fresh);
        let (snapshot, kept) = match &self.copy {
            Some(copy) => keep_dropped(copy, &fresh, &self.store.dropped.read()),
            None => (fresh.clone(), Kept::default()),
        };
        if self.left_out != kept.tenants {
            warn_dropped(&kept.tenants);
            self.left_out.clone_from(&kept.tenants);
        }
        Merged {
            fresh,
            snapshot,
            kept,
            seq,
            retired,
        }
    }

    /// Step 3, on a blocking thread: a move may ask a KMS.
    async fn move_kept_to_current_root(
        &self,
        mut snapshot: Snapshot,
        kept: Kept,
    ) -> Result<Snapshot> {
        if kept.is_empty() {
            return Ok(snapshot);
        }
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || {
            store.rewrap_dropped(&mut snapshot, &kept);
            snapshot
        })
        .await
        .context("move tenant encryption keys to the current root")
    }

    /// Step 4, on a blocking thread: opening a key may ask a KMS, and its
    /// custody blocks on its own client.
    async fn apply(
        &self,
        snapshot: Snapshot,
        kept: Kept,
        seq: Option<u64>,
        answered: bool,
    ) -> Result<Result<(), Vec<anyhow::Error>>> {
        let store = Arc::clone(&self.store);
        tokio::task::spawn_blocking(move || store.apply_answer(&snapshot, &kept, seq, answered))
            .await
            .context("open tenant encryption keys")
    }

    /// Steps 5 to 7. When the write fails, nothing is noted as retired and
    /// rewraps stay stopped.
    fn keep(&mut self, snapshot: Snapshot, retired: Retired) -> Result<()> {
        if self.copy.as_ref() != Some(&snapshot) {
            self.copy = Some(snapshot);
            self.unsaved = true;
        }
        let copy = self.copy.as_ref().expect("set above");
        if self.unsaved {
            write(&self.dir, copy)?;
            self.unsaved = false;
        }
        self.store.saw_retired(retired);
        self.store.written(copy);
        Ok(())
    }
}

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
pub(super) type Retired = HashSet<(String, String)>;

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

/// One sealed key: its id and the base64 of
/// [`felix_keys::SealedTenantKey::encode`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Sealed {
    pub(crate) kid: String,
    pub(crate) sealed: String,
}

/// What [`keep_dropped`] kept that the control plane's answer lacks.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct Kept {
    /// Tenants the answer does not list at all.
    pub(super) tenants: Vec<String>,
    /// `(tenant, kid)` of versions of a listed tenant the answer lacks.
    pub(super) versions: Vec<(String, String)>,
}

impl Kept {
    fn is_empty(&self) -> bool {
        self.tenants.is_empty() && self.versions.is_empty()
    }

    pub(super) fn keeps(&self, tenant: &str, kid: &str) -> bool {
        self.tenants.iter().any(|kept| kept == tenant)
            || self.versions.iter().any(|(t, k)| t == tenant && k == kid)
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
/// one. A running broker's copy is written only by [`Answers`].
pub(crate) fn write(root: &Path, snapshot: &Snapshot) -> Result<()> {
    let bytes = serde_json::to_vec(snapshot).context("encode tenant keys")?;
    crate::cluster::controlplane_group::write_file_bytes(root, FILE_NAME, &bytes)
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

/// The error of a start whose keys do not open.
fn refused(errors: Vec<anyhow::Error>, hint: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "tenant encryption keys do not open{hint}: {:#}",
        joined(errors)
    )
}

/// `errors` as one, each with its causes.
pub(super) fn joined(errors: Vec<anyhow::Error>) -> anyhow::Error {
    let lines: Vec<String> = errors.iter().map(|err| format!("{err:#}")).collect();
    anyhow::anyhow!("{}", lines.join("; "))
}

#[cfg(test)]
mod tests;
