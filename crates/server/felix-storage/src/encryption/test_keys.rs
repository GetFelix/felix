//! Tenant keys held in memory, for every test in this crate that opens a
//! keyring. One adapter, so a rule added to [`TenantKeys`] reaches them all.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use felix_keys::{HybridPrivateKey, KeyId};
use parking_lot::Mutex;

use super::{TenantKeys, TenantStatus, Wait, WrapKey};

/// A current key for each tenant that encrypts, and every key each ever had.
/// A tenant with no current key is plaintext.
#[derive(Default)]
pub(crate) struct TestKeys {
    current: Mutex<HashMap<String, Arc<HybridPrivateKey>>>,
    all: Mutex<HashMap<(String, KeyId), Arc<HybridPrivateKey>>>,
    /// Tenants whose status the node cannot tell.
    pub(crate) unknown: Mutex<HashSet<String>>,
    /// Reads of a status that still answer unknown, whatever the tenant.
    pub(crate) unknown_reads: AtomicUsize,
    /// Tenants no control-plane answer has applied for.
    pub(crate) unanswered: Mutex<HashSet<String>>,
    /// Tenants a new keyring was refused for.
    pub(crate) asked: Mutex<Vec<String>>,
    pub(crate) rewraps_failed: Mutex<Vec<String>>,
    /// Run once, after the key of the next new keyring is read.
    pub(crate) after_read: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl TestKeys {
    /// `tenant` encrypts under `key`, and no other tenant encrypts.
    pub(crate) fn one(tenant: &str, key: Arc<HybridPrivateKey>) -> Arc<Self> {
        let keys = Self::default();
        keys.make_current(tenant, key);
        Arc::new(keys)
    }

    /// `key` is `tenant`'s current key from now on.
    pub(crate) fn make_current(&self, tenant: &str, key: Arc<HybridPrivateKey>) {
        self.all
            .lock()
            .insert((tenant.into(), key.public_key().id()), Arc::clone(&key));
        self.current.lock().insert(tenant.into(), key);
    }

    /// A new current key for `tenant`.
    pub(crate) fn rotate(&self, tenant: &str) -> KeyId {
        let key = Arc::new(HybridPrivateKey::generate().expect("tenant key"));
        let id = key.public_key().id();
        self.make_current(tenant, key);
        id
    }

    pub(crate) fn key(&self, tenant: &str, id: KeyId) -> Arc<HybridPrivateKey> {
        self.by_id(tenant, id).expect("held")
    }

    pub(crate) fn forget(&self, tenant: &str, id: KeyId) {
        self.all.lock().remove(&(tenant.to_owned(), id));
    }

    pub(crate) fn stop_encrypting(&self, tenant: &str) {
        self.current.lock().remove(tenant);
    }
}

impl TenantKeys for TestKeys {
    fn status(&self, tenant: &str) -> TenantStatus {
        let unread = self
            .unknown_reads
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            });
        if unread.is_ok() || self.unknown.lock().contains(tenant) {
            TenantStatus::Unknown
        } else if self.current.lock().contains_key(tenant) {
            TenantStatus::Encrypts
        } else {
            TenantStatus::Plaintext
        }
    }

    fn open_plaintext_action(&self, tenant: &str) -> super::OpenPlaintextAction {
        if !self.unknown.lock().contains(tenant)
            && self.current.lock().contains_key(tenant)
            && !self.unanswered.lock().contains(tenant)
        {
            super::OpenPlaintextAction::Seal
        } else {
            super::OpenPlaintextAction::Keep
        }
    }

    fn wrap_key(&self, tenant: &str, from: Option<KeyId>) -> WrapKey {
        if self.unknown.lock().contains(tenant) {
            return WrapKey::NotYet(Wait::Status);
        }
        let Some(current) = self.current.lock().get(tenant).cloned() else {
            return WrapKey::Never;
        };
        if from == Some(current.public_key().id()) {
            return WrapKey::Already;
        }
        if self.unanswered.lock().contains(tenant) {
            if from.is_none() {
                self.asked.lock().push(tenant.to_owned());
            }
            return WrapKey::NotYet(Wait::Answer);
        }
        if from.is_none() {
            let after_read = self.after_read.lock().take();
            if let Some(after_read) = after_read {
                after_read();
            }
        }
        WrapKey::This(current)
    }

    fn by_id(&self, tenant: &str, id: KeyId) -> Option<Arc<HybridPrivateKey>> {
        self.all.lock().get(&(tenant.to_owned(), id)).cloned()
    }

    fn tenant_of(&self, id: KeyId) -> Option<String> {
        self.all
            .lock()
            .keys()
            .find(|(_, kid)| *kid == id)
            .map(|(tenant, _)| tenant.clone())
    }

    fn rewrap_failed(&self, tenant: &str) {
        self.rewraps_failed.lock().push(tenant.to_owned());
    }
}
