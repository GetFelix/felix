//! The current root key with the ones it replaced, for a root rotation.
//!
//! While a root rotation runs, some tenant keys are sealed under the new
//! root and some still under the old. A [`RootSet`] wraps under the current
//! root and opens under whichever root a sealed key names, so a member opens
//! both until every key has been moved.

use std::sync::Arc;

use crate::{KeyCustody, KeyError, KeyId, SecretKey};

/// The current root key, which every new wrap uses, and earlier ones that
/// only open.
pub struct RootSet {
    current: Arc<dyn KeyCustody>,
    previous: Vec<Arc<dyn KeyCustody>>,
}

impl RootSet {
    /// Wrap under `current`; open under it or any of `previous`.
    pub fn new(current: Arc<dyn KeyCustody>, previous: Vec<Arc<dyn KeyCustody>>) -> Self {
        Self { current, previous }
    }

    /// The ids of the earlier roots, in the order given.
    pub fn previous_ids(&self) -> Vec<KeyId> {
        self.previous.iter().map(|root| root.root_id()).collect()
    }

    fn roots(&self) -> impl Iterator<Item = &Arc<dyn KeyCustody>> {
        std::iter::once(&self.current).chain(&self.previous)
    }
}

impl KeyCustody for RootSet {
    fn root_id(&self) -> KeyId {
        self.current.root_id()
    }

    fn wrap(&self, key: &SecretKey, context: &[u8]) -> Result<Vec<u8>, KeyError> {
        self.current.wrap(key, context)
    }

    /// With no hint, each root is tried in turn, the current one first.
    fn unwrap(&self, wrapped: &[u8], context: &[u8]) -> Result<SecretKey, KeyError> {
        let mut first = None;
        for root in self.roots() {
            match root.unwrap(wrapped, context) {
                Ok(key) => return Ok(key),
                Err(err) => {
                    first.get_or_insert(err);
                }
            }
        }
        Err(first.expect("a set holds its current root"))
    }

    /// The root `root` names; a root not in the set is tried as [`Self::unwrap`]
    /// tries, since the id is a hint and not bound into the wrap.
    fn unwrap_from(
        &self,
        root: KeyId,
        wrapped: &[u8],
        context: &[u8],
    ) -> Result<SecretKey, KeyError> {
        match self.roots().find(|held| held.root_id() == root) {
            Some(held) => held.unwrap(wrapped, context),
            None => self.unwrap(wrapped, context),
        }
    }
}

#[cfg(test)]
mod tests;
