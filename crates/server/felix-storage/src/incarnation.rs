//! Which incarnation of a stream a store opens, and taking a deleted
//! incarnation's directories out of service.
//!
//! A stream deleted and created again under the same name is a different
//! stream. Its shard directories carry the incarnation the control plane gave
//! it (see `disk_log::layout`), so the new one can never open the old one's
//! records. Incarnation 0 is a stream from before incarnations existed, and
//! keeps the directory name it always had.
//!
//! Retiring renames a directory into `.deleted/` under the store's root and
//! deletes it from there in the background. The rename is the commit point: a
//! crash before it leaves the directory where it was, and a crash after it
//! leaves it where nothing opens it. A crash part-way through the delete
//! leaves debris only `.deleted/` holds, cleared at the next start.

use felix_common::random::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use parking_lot::RwLock;

use crate::disk_log::layout;
use crate::io::{create_dir_all_durable, sync_dir};
use crate::{Result, StorageError};

pub(crate) mod kept_gauges;
pub use kept_gauges::kept_bytes_by_tenant;
pub(crate) mod marker;
pub use marker::{MarkerRead, StreamMarker};

/// Directory under a store's root that retired shard directories wait in.
/// Dotted, so it is never taken for a shard directory.
pub(crate) const DELETED_DIR: &str = ".deleted";

/// Tenant, namespace and stream (or cache) name.
type Scope = (String, String, String);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Entry {
    Live(u64),
    Retired,
}

/// The incarnation each stream opens at, as the broker registered it.
///
/// A stream nobody registered opens at 0, which keeps a store usable on its
/// own (tools, tests), unless registration is required. A retired one opens
/// nothing until it is registered again: an open racing a delete must not
/// recreate the directory the delete just moved away.
#[derive(Debug, Default)]
pub(crate) struct Incarnations {
    streams: RwLock<HashMap<Scope, Entry>>,
    required: std::sync::atomic::AtomicBool,
}

impl Incarnations {
    /// The incarnation to open `tenant/namespace/name` at, or `None` while it
    /// is retired, or unregistered when registration is required.
    pub(crate) fn resolve(&self, tenant: &str, namespace: &str, name: &str) -> Option<u64> {
        let scope = (tenant.to_string(), namespace.to_string(), name.to_string());
        match self.streams.read().get(&scope) {
            None if self.required.load(Ordering::Relaxed) => None,
            None => Some(0),
            Some(Entry::Live(incarnation)) => Some(*incarnation),
            Some(Entry::Retired) => None,
        }
    }

    /// The incarnation set for `tenant/namespace/name`, if one is set and it
    /// is not retired.
    pub(crate) fn registered(&self, tenant: &str, namespace: &str, name: &str) -> Option<u64> {
        let scope = (tenant.to_string(), namespace.to_string(), name.to_string());
        match self.streams.read().get(&scope) {
            Some(Entry::Live(incarnation)) => Some(*incarnation),
            None | Some(Entry::Retired) => None,
        }
    }

    /// Open nothing for a stream until it is registered.
    pub(crate) fn require_registration(&self) {
        self.required.store(true, Ordering::Relaxed);
    }

    pub(crate) fn set(&self, tenant: &str, namespace: &str, name: &str, incarnation: u64) {
        let scope = (tenant.to_string(), namespace.to_string(), name.to_string());
        self.streams.write().insert(scope, Entry::Live(incarnation));
    }

    pub(crate) fn retire(&self, tenant: &str, namespace: &str, name: &str) {
        let scope = (tenant.to_string(), namespace.to_string(), name.to_string());
        self.streams.write().insert(scope, Entry::Retired);
    }
}

/// The shard directories under one store's root, by stream prefix, so finding
/// a stream's does not read the whole root each time: a cascade deleting
/// every stream of a namespace would otherwise read it once per stream.
///
/// Built from one read of the root the first time it is asked, then kept up
/// to date by the store as it creates and retires directories. The read runs
/// outside the lock; a directory noted while it runs is kept aside and added
/// once it is done.
#[derive(Debug, Default)]
pub(crate) struct DirIndex {
    state: parking_lot::Mutex<IndexState>,
}

#[derive(Debug, Default)]
struct IndexState {
    by_prefix: Option<HashMap<String, std::collections::BTreeSet<String>>>,
    /// Noted before the first read finished.
    pending: Vec<String>,
}

impl IndexState {
    fn insert(&mut self, name: &str) {
        match self.by_prefix.as_mut() {
            Some(index) => {
                if let Some(prefix) = layout::prefix_of(name) {
                    index
                        .entry(prefix.to_string())
                        .or_default()
                        .insert(name.to_string());
                }
            }
            None => self.pending.push(name.to_string()),
        }
    }
}

impl DirIndex {
    /// Note a directory the store is about to create, before it does, so
    /// one left by an open that failed part-way is found too.
    pub(crate) fn created(&self, name: &str) {
        self.state.lock().insert(name);
    }

    fn removed(&self, name: &str) {
        let mut state = self.state.lock();
        if let Some(index) = state.by_prefix.as_mut()
            && let Some(prefix) = layout::prefix_of(name)
            && let Some(names) = index.get_mut(prefix)
        {
            names.remove(name);
        }
    }

    /// Every directory of `tenant/namespace/stream` under `root`, with its
    /// shard and incarnation.
    pub(crate) fn stream_dirs(
        &self,
        root: &Path,
        tenant: &str,
        namespace: &str,
        stream: &str,
    ) -> Result<Vec<(u32, u64, String)>> {
        if self.state.lock().by_prefix.is_none() {
            let read = read_root(root)?;
            let mut state = self.state.lock();
            if state.by_prefix.is_none() {
                state.by_prefix = Some(read);
                for name in std::mem::take(&mut state.pending) {
                    state.insert(&name);
                }
            }
        }
        let state = self.state.lock();
        let index = state.by_prefix.as_ref().expect("built above");
        let prefix = layout::stream_prefix(tenant, namespace, stream);
        Ok(index
            .get(&prefix)
            .into_iter()
            .flatten()
            .filter_map(|name| {
                layout::stream_shard_of(name, tenant, namespace, stream)
                    .map(|(shard, incarnation)| (shard, incarnation, name.clone()))
            })
            .collect())
    }

    /// Move every directory of one incarnation of `tenant/namespace/stream`
    /// under `root` out of service, whatever shards it has: the stream may
    /// have had more than it has now. Safe to repeat.
    pub(crate) fn retire_stream(
        &self,
        root: &Path,
        tenant: &str,
        namespace: &str,
        stream: &str,
        incarnation: u64,
    ) -> Result<()> {
        for (_, held, name) in self.stream_dirs(root, tenant, namespace, stream)? {
            if held == incarnation {
                retire_dir(root, &root.join(&name))?;
                self.removed(&name);
            }
        }
        // Copies a rotation moved aside outlive their live directory, and
        // are not in the index, which holds live directories only.
        let kept = root.join(layout::KEPT_DIR);
        let entries = match crate::fs::read_dir(&kept) {
            Ok(entries) => entries,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(StorageError::Io(err)),
        };
        let mut retired = false;
        let mut result = Ok(());
        for entry in entries {
            let entry = match entry {
                Ok(entry) => entry,
                Err(err) => {
                    result = Err(StorageError::Io(err));
                    break;
                }
            };
            let owned = entry
                .file_name()
                .to_str()
                .and_then(layout::kept_of)
                .and_then(|(name, _)| layout::stream_shard_of(name, tenant, namespace, stream))
                .is_some_and(|(_, held)| held == incarnation);
            if owned {
                match retire_dir(root, &entry.path()) {
                    Ok(moved) => retired |= moved,
                    // A reclaim of the same copy got there first.
                    Err(StorageError::Io(err)) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => {
                        result = Err(err);
                        break;
                    }
                }
            }
        }
        // retire_dir syncs the root and `.deleted/`, not `.kept/`, which a
        // crash could otherwise bring back. Also after a failure part way.
        if retired {
            let synced = sync_dir(&kept).map_err(StorageError::Io);
            kept_gauges::refresh(root);
            result = result.and(synced);
        }
        result
    }
}

impl DirIndex {
    /// [`Self::retire_stream`] on the blocking pool: each directory costs a
    /// rename and two directory fsyncs, and the first lookup reads the root.
    pub(crate) async fn retire_stream_off_runtime(
        self: &Arc<Self>,
        root: &Path,
        tenant: &str,
        namespace: &str,
        stream: &str,
        incarnation: u64,
    ) -> Result<()> {
        let index = Arc::clone(self);
        let root = root.to_path_buf();
        let (tenant, namespace, stream) = (
            tenant.to_string(),
            namespace.to_string(),
            stream.to_string(),
        );
        crate::task::blocking(move || {
            index.retire_stream(&root, &tenant, &namespace, &stream, incarnation)
        })
        .await
    }
}

fn read_root(root: &Path) -> Result<HashMap<String, std::collections::BTreeSet<String>>> {
    let mut index: HashMap<String, std::collections::BTreeSet<String>> = HashMap::default();
    let entries = match crate::fs::read_dir(root) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(index),
        Err(err) => return Err(StorageError::Io(err)),
    };
    for entry in entries {
        let entry = entry.map_err(StorageError::Io)?;
        if let Ok(name) = entry.file_name().into_string()
            && let Some(prefix) = layout::prefix_of(&name)
        {
            index.entry(prefix.to_string()).or_default().insert(name);
        }
    }
    Ok(index)
}

/// Move `dir` into `root`'s `.deleted/` and start deleting it there. Returns
/// whether there was anything to move.
pub(crate) fn retire_dir(root: &Path, dir: &Path) -> Result<bool> {
    let Some(name) = dir.file_name() else {
        return Ok(false);
    };
    // Every sync here, the shortcut included, is under the durable root's
    // stop: a retry after a failed sync finds `dir` gone and `.deleted`
    // there, and would sync nothing that failed.
    let retired = crate::run_state::durable_change(root, &name.to_string_lossy(), || {
        if !crate::fs::exists(dir) {
            return Ok(false);
        }
        let deleted = root.join(DELETED_DIR);
        create_dir_all_durable(&deleted).map_err(StorageError::Io)?;
        // Unique even when the same name is retired twice before the first
        // copy is gone.
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let stamp = felix_common::clock::system_time()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|since| since.as_nanos())
            .unwrap_or(0);
        let target = deleted.join(format!(
            "{}-{stamp}-{}",
            name.to_string_lossy(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        crate::encryption::census::rename_dir(dir, &target).map_err(StorageError::Io)?;
        sync_dir(root).map_err(StorageError::Io)?;
        sync_dir(&deleted).map_err(StorageError::Io)?;
        Ok(true)
    })?;
    if !retired {
        return Ok(false);
    }
    purge_in_background(root.to_path_buf());
    Ok(true)
}

/// Roots whose `.deleted/` has a purge worker, each with whether something
/// was retired there since the worker last listed it.
///
/// std's map, not a seeded one: a static is built once per process, so a
/// seeded map would draw its keys from whichever simulation ran first.
static PURGE_WORKERS: LazyLock<parking_lot::Mutex<std::collections::HashMap<PathBuf, bool>>> =
    LazyLock::new(Default::default);

/// Delete whatever `root`'s `.deleted/` holds, on a thread of its own so a
/// large directory does not hold up the caller.
///
/// One worker per root: a cascade retiring every shard of a namespace would
/// otherwise start a thread per directory, each listing and deleting the same
/// entries. A call while the worker runs makes it list the directory again
/// before it exits, so nothing retired is left behind.
pub(crate) fn purge_in_background(root: PathBuf) {
    let deleted = root.join(DELETED_DIR);
    let mut workers = PURGE_WORKERS.lock();
    if let Some(again) = workers.get_mut(&deleted) {
        *again = true;
        return;
    }
    if !crate::fs::exists(&deleted) {
        return;
    }
    workers.insert(deleted.clone(), false);
    drop(workers);
    if felix_common::blocking::on_runtime() {
        // A simulator keeps every thread's work on its own runtime.
        purge_until_idle(&deleted);
        return;
    }
    let dir = deleted.clone();
    let spawned = std::thread::Builder::new()
        .name("felix-purge-deleted".into())
        .spawn(move || purge_until_idle(&dir));
    if let Err(err) = spawned {
        // The entry stays claimed, so the work is done here rather than left
        // for a call that may never come.
        tracing::warn!(error = %err, "could not start a thread to delete retired shard directories; deleting them inline");
        purge_until_idle(&deleted);
    }
}

fn purge_until_idle(deleted: &Path) {
    #[cfg(test)]
    let _live = tests::LiveWorker::enter(deleted);
    let _slot = WorkerSlot(deleted);
    loop {
        purge(deleted);
        let mut workers = PURGE_WORKERS.lock();
        match workers.get_mut(deleted) {
            Some(again) if *again => *again = false,
            _ => {
                workers.remove(deleted);
                return;
            }
        }
    }
}

/// Frees a root's purge slot if its worker panics, so the next retire there
/// starts another instead of leaving `.deleted/` until a restart.
struct WorkerSlot<'a>(&'a Path);

impl Drop for WorkerSlot<'_> {
    fn drop(&mut self) {
        // Only on a panic: after a normal exit the slot may already belong to
        // the next worker.
        if std::thread::panicking() {
            PURGE_WORKERS.lock().remove(self.0);
        }
    }
}

fn purge(deleted: &Path) {
    let Ok(entries) = crate::fs::read_dir(deleted) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        match crate::fs::remove_dir_all(&path) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(path = %path.display(), error = %err, "could not delete a retired shard directory");
            }
        }
    }
}

#[cfg(test)]
mod tests;
