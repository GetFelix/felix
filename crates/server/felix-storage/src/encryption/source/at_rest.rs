//! Rewrapping keyrings no log has open: closed shards and the copies a Raft
//! copy rotation kept under `.kept/`. A tenant key version can be retired
//! only once no keyring on the node is wrapped to it, and these are never
//! rewrapped as they open. See "Getting keyrings off an older version" in
//! `docs/tenant-key-retirement-design.md`.
//!
//! Each keyring is rewrapped under the slot lock of the shard directory it
//! belongs to, the lock every open of that directory takes, so no open
//! reads a keyring half way through a rewrap. The store goes through
//! [`Keyring::store`], which records the change for the census. A shard
//! open now is left to [`KeyringSource::rewrap_open_shards`], so its handle
//! is the only writer of its keyring.
//!
//! Not rewrapped: `.deleted/` and `.discarded/`, which nothing opens; a
//! copy being built, which the next pass finds in place; a keyring reached
//! through a symbolic link, whose path is not the one its log locks; and a
//! keyring of a tenant whose current key this node does not hold. The census
//! still counts all of them.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use felix_keys::{HybridPrivateKey, KeyId};

use super::super::census::{FRAME_COPY_SUFFIX, SKIPPED_DIRS};
use super::super::keyring::{KEYRING_FILE, Keyring, KeyringError};
use super::{KeyringSource, Wait, WrapKey, scope};
use crate::disk_log::layout::{KEPT_DIR, kept_of};

/// What [`KeyringSource::rewrap_at_rest`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RewrappedAtRest {
    /// Keyrings wrapped to their tenant's current key.
    pub rewrapped: usize,
    /// Keyrings that could not be; they keep their wrap and are tried again
    /// at the next pass.
    pub failed: usize,
    /// Keyrings on a version other than their tenant's current one that the
    /// pass leaves alone and a later pass would too: a tenant whose current
    /// key or older version is not held here, a copy being built, a path
    /// through a symbolic link, a kept copy whose shard cannot be named.
    pub skipped: usize,
    /// Those of [`Self::skipped`] on a version [`KeyringSource::rewrappable`]
    /// answers true for, by version: the ones a census counts as
    /// rewrappable that no pass reaches.
    pub unreachable: HashMap<KeyId, usize>,
    /// Whether the pass went over every keyring it found, rather than
    /// stopping early. The counts of a pass that stopped cover only part of
    /// the disk.
    pub whole: bool,
}

impl RewrappedAtRest {
    /// A keyring left alone; `unreachable` names its version when a pass
    /// could rewrap it if it reached it.
    fn skip(&mut self, unreachable: Option<KeyId>) {
        self.skipped += 1;
        if let Some(version) = unreachable {
            *self.unreachable.entry(version).or_default() += 1;
        }
    }
}

/// Where a keyring stands against its tenant's current key.
enum Standing {
    /// Already on the current key.
    Current,
    /// On an older version of `tenant`'s key, both held here, and free to
    /// move to `current`.
    Older {
        older: Arc<HybridPrivateKey>,
        tenant: String,
        current: Arc<HybridPrivateKey>,
    },
    /// On an older version, waiting for the node's copy to hold the current
    /// one ([`Wait::Copy`]).
    Held,
    /// On a version this node cannot rewrap from or to.
    Stuck,
}

impl KeyringSource {
    /// Whether a keyring wrapped to `version` can be rewrapped here: it is
    /// an older version of a tenant whose current key and that version are
    /// both held. A count of keyrings on such versions is what a pass at
    /// rest can bring down.
    pub fn rewrappable(&self, version: KeyId) -> bool {
        matches!(
            self.standing(version),
            Standing::Older { .. } | Standing::Held
        )
    }

    fn standing(&self, version: KeyId) -> Standing {
        let Some(tenant) = self.tenants.tenant_of(version) else {
            return Standing::Stuck;
        };
        match self.tenants.wrap_key(&tenant, Some(version)) {
            WrapKey::Already => Standing::Current,
            WrapKey::This(current) => match self.tenants.by_id(&tenant, version) {
                Some(older) => Standing::Older {
                    older,
                    tenant,
                    current,
                },
                None => Standing::Stuck,
            },
            WrapKey::NotYet(Wait::Copy) => Standing::Held,
            // Unknown, plaintext or unanswered: never rewritten, least of
            // all in the clear.
            WrapKey::NotYet(_) | WrapKey::Never => Standing::Stuck,
        }
    }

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
    ) -> RewrappedAtRest {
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
    ) -> RewrappedAtRest {
        let mut found = Found::default();
        for root in roots {
            keyring_dirs(root, &mut found);
        }
        let mut done = RewrappedAtRest {
            whole: true,
            ..RewrappedAtRest::default()
        };
        for dir in found.aside {
            if let Some(version) = version_in(&dir) {
                match self.standing(version) {
                    Standing::Current => {}
                    Standing::Older { .. } | Standing::Held => done.skip(Some(version)),
                    Standing::Stuck => done.skip(None),
                }
            }
        }
        for dir in found.dirs {
            if stop() {
                done.whole = false;
                break;
            }
            match self.rewrap_dir(&dir, storing) {
                Ok(Rewrap::Done) => {
                    done.rewrapped += 1;
                    std::thread::sleep(pace);
                }
                Ok(Rewrap::Current | Rewrap::Open) => {}
                Ok(Rewrap::Skipped { unreachable }) => done.skip(unreachable),
                // The current key changed under the pass and the copy lacks
                // the new one. Every keyring waits, so the rest is left to
                // the pass that follows the write.
                Ok(Rewrap::Held) => {
                    done.whole = false;
                    break;
                }
                Err(err) => {
                    tracing::warn!(dir = %dir.display(), error = %err, "could not rewrap a keyring at rest to its tenant's current key");
                    done.failed += 1;
                }
            }
        }
        done
    }

    /// Rewrap the keyring in `dir` when it is on an older version of a
    /// tenant key this node holds.
    fn rewrap_dir(
        &self,
        dir: &Path,
        storing: &mut dyn FnMut(&Path),
    ) -> Result<Rewrap, KeyringError> {
        // A look without the lock first, so a keyring already current costs
        // no slot.
        let Some(keyring) = Keyring::load(dir)? else {
            return Ok(Rewrap::Current);
        };
        let version = keyring.tenant_key();
        match self.standing(version) {
            Standing::Current => return Ok(Rewrap::Current),
            Standing::Held => return Ok(Rewrap::Held),
            Standing::Stuck => return Ok(Rewrap::Skipped { unreachable: None }),
            Standing::Older { .. } => {}
        }
        let Some(owner) = owner(dir) else {
            tracing::debug!(dir = %dir.display(), "a kept copy whose shard cannot be named is not rewrapped");
            return Ok(Rewrap::Skipped {
                unreachable: Some(version),
            });
        };
        let slot = self.slot(&owner);
        let held = slot.lock();
        // Open: its handle owns the file, and the pass over open shards
        // rewraps it, so it is left to that.
        if owner == dir && held.upgrade().is_some() {
            return Ok(Rewrap::Open);
        }
        // Read again under the lock: an open or a rotation may have moved it,
        // and the current key may have changed while this waited.
        let Some(keyring) = Keyring::load(dir)? else {
            return Ok(Rewrap::Current);
        };
        let (older, tenant, current) = match self.standing(keyring.tenant_key()) {
            Standing::Current => return Ok(Rewrap::Current),
            Standing::Held => return Ok(Rewrap::Held),
            Standing::Stuck => return Ok(Rewrap::Skipped { unreachable: None }),
            Standing::Older {
                older,
                tenant,
                current,
            } => (older, tenant, current),
        };
        let scope = scope(&self.cluster, &tenant);
        let open = keyring.open(&scope, &older)?;
        let rewrapped = keyring.rewrap(&open, &scope, current.public_key())?;
        storing(dir);
        // Replaces the file whole: a reader sees the old keyring or the new,
        // and both open while the older version is held.
        rewrapped.store(dir)?;
        Ok(Rewrap::Done)
    }
}

/// What [`KeyringSource::rewrap_dir`] did with one keyring.
enum Rewrap {
    Done,
    Current,
    Open,
    /// Waits for the node's copy ([`Wait::Copy`]).
    Held,
    Skipped {
        unreachable: Option<KeyId>,
    },
}

/// The version the keyring in `dir` is wrapped to, if it reads.
fn version_in(dir: &Path) -> Option<KeyId> {
    Some(Keyring::load(dir).ok()??.tenant_key())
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

/// The directories a walk found.
#[derive(Default)]
struct Found {
    /// Each holding a `keyring` file to rewrap.
    dirs: Vec<PathBuf>,
    /// Each holding a keyring the pass leaves alone: a copy being built, or
    /// one reached through a symbolic link. Only counted.
    aside: Vec<PathBuf>,
}

/// Every directory under `dir` holding a `keyring` file, skipping what the
/// rewrap leaves alone (see the module docs). Symbolic links are not
/// followed. A directory that cannot be listed is logged and skipped.
fn keyring_dirs(dir: &Path, found: &mut Found) {
    let listed = match list(dir) {
        Ok(listed) => listed,
        Err(err) => {
            tracing::warn!(dir = %dir.display(), error = %err, "could not list keyrings to rewrap");
            return;
        }
    };
    if listed.keyring {
        found.dirs.push(dir.to_path_buf());
    }
    found.aside.extend(listed.aside);
    for sub in listed.subdirs {
        keyring_dirs(&sub, found);
    }
}

#[derive(Default)]
struct Listed {
    keyring: bool,
    subdirs: Vec<PathBuf>,
    aside: Vec<PathBuf>,
}

fn list(dir: &Path) -> io::Result<Listed> {
    let mut listed = Listed::default();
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
            if name.ends_with(FRAME_COPY_SUFFIX) {
                listed.aside.push(entry.path());
            } else if !SKIPPED_DIRS.contains(&name.as_ref()) {
                listed.subdirs.push(entry.path());
            }
        } else if kind.is_file() {
            listed.keyring |= name == KEYRING_FILE;
        // What is left is a link: a linked keyring, or a linked directory
        // whose own keyring is looked at, not what lies below it.
        } else if name == KEYRING_FILE {
            listed.aside.push(dir.to_path_buf());
        } else if !SKIPPED_DIRS.contains(&name.as_ref()) {
            listed.aside.push(entry.path());
        }
    }
    listed.subdirs.sort();
    Ok(listed)
}

#[cfg(test)]
mod tests;
