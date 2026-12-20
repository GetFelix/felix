//! Rewrapping keyrings no log has open: closed shards and the copies a Raft
//! copy rotation kept under `.kept/`. A tenant key version can be retired
//! only once no keyring on the node is wrapped to it, and these are never
//! rewrapped as they open. See "Getting keyrings off an older version" in
//! `docs/tenant-key-retirement-design.md`.
//!
//! Each keyring is rewrapped under the slot lock of the shard directory it
//! belongs to, the lock every open of that directory takes, so no open
//! reads a keyring half way through a rewrap. The store goes through
//! [`Keyring::store`], which records the change for the census.
//!
//! Not rewrapped: `.deleted/` and `.discarded/`, which nothing opens; a
//! copy being built, which the next pass finds in place; a keyring reached
//! through a symbolic link, whose path is not the one its log locks; and a
//! keyring of a tenant whose current key this node does not hold. The census
//! still counts all of them.

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use super::super::census::{FRAME_COPY_SUFFIX, SKIPPED_DIRS};
use super::super::keyring::{KEYRING_FILE, Keyring, KeyringError};
use super::{KeyringSource, Rewrapped, scope};
use crate::disk_log::layout::{KEPT_DIR, kept_of};

impl KeyringSource {
    /// Wrap every keyring under `roots` that no log has open, and that is
    /// wrapped to an older version of its tenant's key, to the current one.
    /// Waits `pace` after each rewrap, since each syncs a file, and stops
    /// early once `stop` answers true. A keyring that fails is logged and
    /// left for the next pass. Blocks on disk I/O: run it on a blocking
    /// thread.
    pub fn rewrap_at_rest(
        &self,
        roots: &[PathBuf],
        pace: Duration,
        stop: &dyn Fn() -> bool,
    ) -> Rewrapped {
        self.rewrap_at_rest_with(roots, pace, stop, &mut |_| {})
    }

    /// [`Self::rewrap_at_rest`], calling `storing` with each directory
    /// under its slot lock just before its keyring is stored, so a test can
    /// act mid-rewrap.
    pub(crate) fn rewrap_at_rest_with(
        &self,
        roots: &[PathBuf],
        pace: Duration,
        stop: &dyn Fn() -> bool,
        storing: &mut dyn FnMut(&Path),
    ) -> Rewrapped {
        let mut found = Vec::new();
        for root in roots {
            keyring_dirs(root, &mut found);
        }
        let mut done = Rewrapped::default();
        for dir in found {
            if stop() {
                break;
            }
            match self.rewrap_dir(&dir, storing) {
                Ok(true) => {
                    done.rewrapped += 1;
                    std::thread::sleep(pace);
                }
                Ok(false) => {}
                Err(err) => {
                    tracing::warn!(dir = %dir.display(), error = %err, "could not rewrap a keyring at rest to its tenant's current key");
                    done.failed += 1;
                }
            }
        }
        done
    }

    /// Rewrap the keyring in `dir` when it is on an older version of a
    /// tenant key this node holds. Answers whether it was rewrapped.
    fn rewrap_dir(&self, dir: &Path, storing: &mut dyn FnMut(&Path)) -> Result<bool, KeyringError> {
        // A look without the lock first, so a keyring already current costs
        // no slot.
        let Some(tenant) = self.older_tenant(dir)? else {
            return Ok(false);
        };
        let Some(owner) = owner(dir) else {
            tracing::debug!(dir = %dir.display(), "a kept copy whose shard cannot be named is not rewrapped");
            return Ok(false);
        };
        let slot = self.slot(&owner);
        let held = slot.lock();
        // Read again under the lock: an open or a rotation may have moved it.
        let Some(current) = self.tenants.current(&tenant) else {
            return Ok(false);
        };
        if owner == dir
            && let Some(keys) = held.upgrade()
        {
            // Open: its handle owns the file, so it rewraps it. One whose
            // keyring was replaced on disk never writes it again.
            match keys.rewrap(current.clone()) {
                Err(KeyringError::Replaced) => {}
                rewrapped => return rewrapped,
            }
        }
        let Some(keyring) = Keyring::load(dir)? else {
            return Ok(false);
        };
        let version = keyring.tenant_key();
        if version == current.public_key().id() {
            return Ok(false);
        }
        let older = self
            .tenants
            .by_id(&tenant, version)
            .ok_or(KeyringError::MissingTenantKey(version))?;
        let scope = scope(&self.cluster, &tenant);
        let open = keyring.open(&scope, &older)?;
        let rewrapped = keyring.rewrap(&open, &scope, current.public_key())?;
        storing(dir);
        // Replaces the file whole: a reader sees the old keyring or the new,
        // and both open while the older version is held.
        rewrapped.store(dir)?;
        Ok(true)
    }

    /// The tenant of the keyring in `dir` when it is wrapped to an older
    /// version of that tenant's key, `None` when it is current, gone, or of
    /// a tenant whose current key is not known here.
    fn older_tenant(&self, dir: &Path) -> Result<Option<String>, KeyringError> {
        let Some(keyring) = Keyring::load(dir)? else {
            return Ok(None);
        };
        let version = keyring.tenant_key();
        let Some(tenant) = self.tenants.tenant_of(version) else {
            return Ok(None);
        };
        // Unknown or plaintext now: never rewritten, least of all in the
        // clear.
        let Some(current) = self.tenants.current(&tenant) else {
            return Ok(None);
        };
        Ok((current.public_key().id() != version).then_some(tenant))
    }
}

/// The shard directory whose slot guards the keyring in `dir`: `dir`
/// itself, or for a kept copy `<parent>/.kept/<name>.<copy>`, the shard
/// directory `<parent>/<name>` it was kept from.
fn owner(dir: &Path) -> Option<PathBuf> {
    let parent = dir.parent()?;
    if parent.file_name().is_none_or(|name| name != KEPT_DIR) {
        return Some(dir.to_path_buf());
    }
    let (name, _) = kept_of(dir.file_name()?.to_str()?)?;
    Some(parent.parent()?.join(name))
}

/// Every directory under `dir` holding a `keyring` file, skipping what the
/// rewrap leaves alone (see the module docs). Symbolic links are not
/// followed. A directory that cannot be listed is logged and skipped.
fn keyring_dirs(dir: &Path, found: &mut Vec<PathBuf>) {
    let listed = match list(dir) {
        Ok(listed) => listed,
        Err(err) => {
            tracing::warn!(dir = %dir.display(), error = %err, "could not list keyrings to rewrap");
            return;
        }
    };
    if listed.keyring {
        found.push(dir.to_path_buf());
    }
    for sub in listed.subdirs {
        keyring_dirs(&sub, found);
    }
}

struct Listed {
    keyring: bool,
    subdirs: Vec<PathBuf>,
}

fn list(dir: &Path) -> io::Result<Listed> {
    let mut listed = Listed {
        keyring: false,
        subdirs: Vec::new(),
    };
    let entries = match crate::fs::read_dir(dir) {
        Ok(entries) => entries,
        // Moved or deleted since its parent was listed.
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(listed),
        Err(err) => return Err(err),
    };
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let kind = match entry.file_type() {
            Ok(kind) => kind,
            Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
            Err(err) => return Err(err),
        };
        if kind.is_dir() {
            if !SKIPPED_DIRS.contains(&name.as_ref()) && !name.ends_with(FRAME_COPY_SUFFIX) {
                listed.subdirs.push(entry.path());
            }
        } else if kind.is_file() && name == KEYRING_FILE {
            listed.keyring = true;
        }
    }
    listed.subdirs.sort();
    Ok(listed)
}

#[cfg(test)]
mod tests;
