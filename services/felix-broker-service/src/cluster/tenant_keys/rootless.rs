//! Which tenants encrypt, on a durable broker that has no encryption root
//! key and so can hold none of their keys.
//!
//! Such a broker opens no shard of an encrypting tenant: a new one gets no
//! log, and one on disk, plaintext or sealed, stays as it is until a start
//! with the root key. Every other tenant is served as on any broker. A shard
//! that was open in the clear when its tenant got a key is closed and refused
//! until a start with the root key.
//!
//! The names come from the feeds, beside what they list, and from
//! `GET /v1/encryption-keys`, asked at the catalog's interval. They are kept in
//! [`FILE_NAME`], so a start with the control plane down still refuses those
//! tenants. A cluster that has never encrypted anything still treats every
//! tenant as plaintext so it can start and serve with the control plane down.
//! Once a cluster has encrypted any tenant, that fact is persisted too, and
//! after a restart any tenant not yet confirmed by the control plane answers
//! [`TenantStatus::Unknown`] until `GET /v1/encryption-keys` answers.
//!
//! A name is taken back when the broker sees its tenant deleted, not when an
//! answer leaves it out: that is as likely a control plane restored from an
//! older export. The exception is a tenant named after a deletion this broker
//! saw, which a member that lags may still list. A later answer without it
//! takes that name back. A deletion while this broker was down is not seen, so
//! that tenant stays refused, also if it was made again without a key
//! (`docs/encryption-at-rest-design.md`, "A broker without a root key").
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{Context, Result};
use felix_keys::{HybridPrivateKey, KeyId};
use felix_storage::encryption::{TenantKeys, TenantStatus, Wait, WrapKey};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

use super::answers::{Answer, TENANT_RETRY};
use super::{Source, Status, TenantNews, answers, fetch, newest};

/// The names, in the data directory.
pub(crate) const FILE_NAME: &str = "encrypting_tenants";

/// The tenants a broker without a root key refuses.
pub(crate) struct RootlessTenants {
    /// The data directory the names are kept in.
    dir: PathBuf,
    names: RwLock<Names>,
    /// Tenants this process saw deleted.
    deleted: Mutex<HashSet<String>>,
    /// The last write of the names failed.
    unsaved: AtomicBool,
    /// True after opening on a cluster known to have encrypted at least one
    /// tenant, until the control plane answers `GET /v1/encryption-keys`.
    awaiting_answer: AtomicBool,
    status: Arc<Status>,
}

/// What [`FILE_NAME`] holds.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Names {
    #[serde(default)]
    tenants: BTreeMap<String, Name>,
    /// Whether this cluster has ever been observed with an encrypting tenant.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    cluster_encrypts: bool,
}

/// How a tenant was named.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Name {
    /// The control plane's key counter the last time, when it is known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    seq: Option<u64>,
    /// Named after this broker saw a tenant of the name deleted, so by a
    /// tenant made again or by a control-plane member that lags.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    after_delete: bool,
}

impl RootlessTenants {
    /// The names kept under `dir`, with every tenant of the key copy an
    /// earlier start with a root key left there. A file that does not read is
    /// an error: the tenants it names would be written in the clear.
    pub(crate) fn open(dir: &Path, status: Arc<Status>) -> Result<Self> {
        let path = dir.join(FILE_NAME);
        let mut names: Names = match std::fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .with_context(|| format!("parse {}", path.display()))?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Names::default(),
            Err(err) => return Err(err).with_context(|| format!("read {}", path.display())),
        };
        for tenant in answers::read(dir)?.unwrap_or_default().tenants.into_keys() {
            names.tenants.entry(tenant).or_default();
        }
        if !names.tenants.is_empty() {
            names.cluster_encrypts = true;
        }
        for tenant in names.tenants.keys() {
            log_refused(tenant);
        }
        let awaiting_answer = names.cluster_encrypts;
        status.without_root_key(names.tenants.len());
        Ok(Self {
            dir: dir.to_owned(),
            names: RwLock::new(names),
            deleted: Mutex::default(),
            unsaved: AtomicBool::new(false),
            awaiting_answer: AtomicBool::new(awaiting_answer),
            status,
        })
    }

    /// Take the control plane's whole answer.
    fn take(&self, answer: &Answer) {
        let listed = &answer.snapshot.tenants;
        self.change(|names, deleted| {
            let mut changed = false;
            for tenant in listed.keys() {
                changed |= name(names, deleted, tenant, answer.seq);
            }
            if let Some(seq) = answer.seq {
                let before = names.tenants.len();
                names.tenants.retain(|tenant, name| {
                    listed.contains_key(tenant)
                        || !name.after_delete
                        || name.seq.is_none_or(|named| named > seq)
                });
                changed |= names.tenants.len() != before;
            }
            // Clear while holding the write lock so no concurrent caller can
            // observe `awaiting_answer == false` before `listed` is recorded.
            self.awaiting_answer.store(false, Ordering::Release);
            changed
        });
        self.status.resolved_all();
    }

    /// Change the names with `change`, which answers whether it did, and keep
    /// them. One that cannot be written holds in memory and is written with
    /// the next answer.
    fn change(&self, change: impl FnOnce(&mut Names, &HashSet<String>) -> bool) {
        let mut names = self.names.write();
        let changed = change(&mut names, &self.deleted.lock());
        if !changed && !self.unsaved.load(Ordering::Relaxed) {
            return;
        }
        self.status.without_root_key(names.tenants.len());
        let written = serde_json::to_vec(&*names)
            .context("encode")
            .and_then(|bytes| {
                crate::cluster::controlplane_group::write_file_bytes(&self.dir, FILE_NAME, &bytes)
            });
        let was_unsaved = self.unsaved.swap(written.is_err(), Ordering::Relaxed);
        if let Err(err) = written
            && !was_unsaved
        {
            tracing::warn!(
                error = format!("{err:#}"),
                "cannot keep which tenants encrypt; tried again. Until then a restart with the \
                 control plane down may write a tenant that got its key since in the clear"
            );
        }
        drop(names);
        if changed {
            self.status.notify_shards();
        }
    }
}

/// Note that `tenant` encrypts as of the key counter at `seq`. Answers
/// whether that changed anything.
fn name(names: &mut Names, deleted: &HashSet<String>, tenant: &str, seq: Option<u64>) -> bool {
    let mut changed = !names.cluster_encrypts;
    names.cluster_encrypts = true;
    if let Some(held) = names.tenants.get_mut(tenant) {
        let seq = newest(held.seq, seq);
        changed |= std::mem::replace(&mut held.seq, seq) != seq;
        return changed;
    }
    log_refused(tenant);
    names.tenants.insert(
        tenant.to_owned(),
        Name {
            seq,
            after_delete: deleted.contains(tenant),
        },
    );
    true
}

fn log_refused(tenant: &str) {
    tracing::error!(
        tenant,
        "a tenant has an encryption key and this broker has no encryption root key: it opens \
         none of the tenant's shards, rather than write them in the clear. Set \
         FELIX_ENCRYPTION_ROOT_KEY_FILE or FELIX_ENCRYPTION_TRANSIT_ADDR and restart it"
    );
}

impl TenantNews for RootlessTenants {
    fn deleted(&self, tenant: &str) {
        self.deleted.lock().insert(tenant.to_owned());
        self.change(|names, _| names.tenants.remove(tenant).is_some());
    }

    /// A tenant that is listed again may still have its key.
    fn added(&self, _tenant: &str) {}

    fn encrypts(&self, tenant: &str, seq: Option<u64>) {
        let held = self.names.read().tenants.get(tenant).map(|name| name.seq);
        if held.is_some_and(|held| newest(held, seq) == held) {
            return;
        }
        self.change(|names, deleted| name(names, deleted, tenant, seq));
        self.status.resolved(&[tenant.to_owned()]);
    }
}

impl TenantKeys for RootlessTenants {
    fn status(&self, tenant: &str) -> TenantStatus {
        let names = self.names.read();
        if names.tenants.contains_key(tenant) {
            TenantStatus::NoRootKey
        } else if self.awaiting_answer.load(Ordering::Acquire) {
            drop(names);
            self.status.refused(tenant);
            TenantStatus::Unknown
        } else {
            TenantStatus::Plaintext
        }
    }

    fn open_plaintext_action(
        &self,
        tenant: &str,
    ) -> felix_storage::encryption::OpenPlaintextAction {
        if self.names.read().tenants.contains_key(tenant) {
            felix_storage::encryption::OpenPlaintextAction::CloseWithoutRootKey
        } else {
            felix_storage::encryption::OpenPlaintextAction::Keep
        }
    }

    fn wrap_key(&self, tenant: &str, _from: Option<KeyId>) -> WrapKey {
        let names = self.names.read();
        if names.tenants.contains_key(tenant) || self.awaiting_answer.load(Ordering::Acquire) {
            WrapKey::NotYet(Wait::Status)
        } else {
            WrapKey::Never
        }
    }

    fn by_id(&self, _tenant: &str, _id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        None
    }

    fn tenant_of(&self, _id: KeyId) -> Option<String> {
        None
    }

    fn rewrap_failed(&self, _tenant: &str) {}
}

/// Ask the control plane which tenants encrypt, now and every `interval`,
/// until `shutdown`. The feeds name a tenant only beside something they list,
/// so a tenant that gets its first key with nothing new to list is heard of
/// here.
pub(crate) async fn follow(
    tenants: Arc<RootlessTenants>,
    source: Source,
    interval: Duration,
    shutdown: CancellationToken,
) {
    loop {
        let answer = tokio::select! {
            () = shutdown.cancelled() => return,
            answer = fetch(&source.client, &source.base_url, source.credential.as_ref()) => answer,
        };
        tenants.status.reached(answer.is_ok());
        let wait = match answer {
            Ok(answer) => {
                tenants.take(&answer);
                interval
            }
            Err(err) => {
                // A control plane without the call, or one that is away.
                tracing::debug!(
                    error = format!("{err:#}"),
                    "cannot ask which tenants encrypt"
                );
                interval.max(TENANT_RETRY)
            }
        };
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(wait) => {}
        }
    }
}

#[cfg(test)]
mod tests;
