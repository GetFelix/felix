//! A count of every keyring under a broker's data roots, by the tenant key
//! version it is wrapped to. A tenant key version can be retired only once
//! no broker holds a keyring wrapped to it, so a census that undercounts
//! can lose data, and one that overcounts only delays a retire. See "The
//! census: what a broker counts" in `docs/tenant-key-retirement-design.md`.
//!
//! The walk reads every file named `keyring` (or `keyring.reencrypting`)
//! under the roots without opening any shard. Two things can change the disk
//! while it runs, and both are fenced:
//!
//! - Every keyring write that can change which version a file is wrapped to,
//!   and every rename of a directory that can hold one, goes through
//!   [`Change`]: the directories are named before the operation starts and
//!   recorded in a change log after it ends. A walk that sees a recorded
//!   change re-reads only those directories, and one that sees a change
//!   still under way waits for it.
//! - A shard making a new keyring holds the creation lock shared from its
//!   read of the current key until its keyring is stored, recorded and its
//!   handle registered. The census reads the registry and the change log
//!   under that lock taken exclusively.
//!
//! It also reads each shard's offload manifest, which names the version the
//! shard's keyring was wrapped to when each segment was uploaded, and then
//! `offload.removing`, which names the copies being deleted. A deletion
//! writes that file before it takes the entries out of the manifest and
//! removes it once the objects are gone, so in that order one of the two
//! reads finds every copy that still exists. An upload
//! names its version through an [`Upload`] from before it reads the
//! keyring's version until its entry is recorded, and the census counts the
//! version of every upload under way, so an entry recorded after the walk
//! passed its directory is not missed.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::LazyLock;
use std::time::Duration;

use felix_keys::KeyId;
use parking_lot::Mutex;

use super::keyring::{KEYRING_FILE, Keyring};
use super::source::KeyringSource;
use crate::disk_log::offload::manifest::{self, UploadedUnder};

/// The directory a standalone re-form moves a half-built directory into.
pub(crate) const DISCARDED_DIR: &str = ".discarded";

/// Directories nothing ever opens a keyring from: `.deleted/` waits for
/// removal and `.discarded/` is kept only for inspection. The rewrap pass
/// skips them too, so counting them would block every retire for good.
pub(crate) const SKIPPED_DIRS: [&str; 2] = [crate::incarnation::DELETED_DIR, DISCARDED_DIR];

/// The suffix of a directory a same-node copy is built in
/// (`raft_log/frame_copy.rs`).
pub(crate) const FRAME_COPY_SUFFIX: &str = ".frame-copy";

/// The names a keyring is read from. `keyring.tmp` is not one: a temporary
/// a crash left is never loaded, and one being written is renamed by a store
/// the change log catches.
const KEYRING_NAMES: [&str; 2] = [KEYRING_FILE, "keyring.reencrypting"];

/// Re-read rounds before a census that keeps seeing changes gives up as
/// incomplete.
const MAX_ROUNDS: usize = 3;

/// Changes the log keeps. A census that started before the oldest one kept
/// is incomplete.
const LOG_CAPACITY: usize = 4096;

/// How long a census waits for a change under way before it looks again,
/// and how many times. A store syncs a file, so one can take a while on a
/// slow disk.
const IN_FLIGHT_WAIT: Duration = Duration::from_millis(10);
const IN_FLIGHT_WAITS: usize = 200;

/// One count of the keyrings under a broker's data roots.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Census {
    /// Shard directories holding a keyring wrapped to each tenant key
    /// version, current ones included.
    pub keyrings: HashMap<KeyId, usize>,
    /// Shard directories with offloaded segments uploaded under each tenant
    /// key version.
    pub offloaded: HashMap<KeyId, usize>,
    /// Tenants with a shard whose offloaded segments include one recorded
    /// before manifests named a version. No version of theirs can be
    /// cleared until those entries are gone.
    pub unsure_tenants: BTreeSet<String>,
    /// Why the count cannot be trusted, when it cannot. An incomplete census
    /// must block every retire, since the versions it missed are unknown.
    pub incomplete: Option<Incomplete>,
    /// Rounds of re-reads the walk needed for changes made while it ran.
    pub rounds: usize,
    /// The shard directories behind each count, keyrings and offloaded
    /// segments together, so a broker can name where a version it was told
    /// to drop is still needed.
    pub dirs: HashMap<KeyId, BTreeSet<PathBuf>>,
}

/// Why a census is incomplete.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Incomplete {
    /// A keyring did not decode, so the version it needs is unknown.
    Undecodable(PathBuf),
    /// A directory or keyring could not be read.
    Unreadable { path: PathBuf, error: String },
    /// More changes landed during the walk than the change log keeps.
    Overflowed,
    /// Changes kept coming for every re-read round.
    KeptChanging,
    /// An offload manifest that does not decode, so the versions it names
    /// are unknown.
    UndecodableManifest(PathBuf),
    /// Offloaded segments name no version and the shard's tenant cannot be
    /// told from its keyring.
    UnsureOwner(PathBuf),
}

impl std::fmt::Display for Incomplete {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Incomplete::Undecodable(path) => {
                write!(f, "{}: a keyring that does not decode", path.display())
            }
            Incomplete::Unreadable { path, error } => {
                write!(f, "{}: cannot read: {error}", path.display())
            }
            Incomplete::Overflowed => write!(f, "more keyring changes than the change log keeps"),
            Incomplete::KeptChanging => write!(f, "keyrings kept changing during the walk"),
            Incomplete::UndecodableManifest(path) => {
                write!(
                    f,
                    "{}: an offload manifest that does not decode",
                    path.display()
                )
            }
            Incomplete::UnsureOwner(dir) => write!(
                f,
                "{}: offloaded segments name no tenant key and the shard's tenant is not known",
                dir.display()
            ),
        }
    }
}

impl Census {
    /// Whether every keyring was counted.
    pub fn complete(&self) -> bool {
        self.incomplete.is_none()
    }

    /// Count every keyring under `roots`, and every new keyring `keyrings`
    /// made that is still open. Blocks on disk reads: run it on a blocking
    /// thread.
    pub fn take(roots: &[PathBuf], keyrings: &KeyringSource) -> Census {
        Self::take_with(roots, keyrings, &mut |_| {})
    }

    /// [`Self::take`], calling `entering` with each directory the walk is
    /// about to read, so a test can change the disk mid-walk.
    pub(crate) fn take_with(
        roots: &[PathBuf],
        keyrings: &KeyringSource,
        entering: &mut dyn FnMut(&Path),
    ) -> Census {
        let roots: Vec<PathBuf> = roots.iter().map(|root| absolute(root)).collect();
        let mut seen = CHANGES.lock().seq;
        let mut walk = Walk::default();
        for root in &roots {
            walk.dir(root, entering);
        }
        let mut rounds = 0;
        let mut waits = 0;
        let held = loop {
            // Exclusive: no keyring is being made, so every one made from a
            // current key read before this is on disk and in the log, or in
            // the registry. The log is read last, here.
            let creating = keyrings.creation_lock().write();
            let since = CHANGES.lock().since(seen, &roots);
            if since.overflowed {
                walk.incomplete(Incomplete::Overflowed);
                break Default::default();
            }
            if since.dirs.is_empty() && !since.in_flight {
                break (keyrings.registered(), since.uploading);
            }
            drop(creating);
            if since.dirs.is_empty() {
                // Only a change under way: its directories are read once it
                // is recorded.
                if waits == IN_FLIGHT_WAITS {
                    walk.incomplete(Incomplete::KeptChanging);
                    break Default::default();
                }
                waits += 1;
                std::thread::sleep(IN_FLIGHT_WAIT);
                continue;
            }
            if rounds == MAX_ROUNDS {
                walk.incomplete(Incomplete::KeptChanging);
                break Default::default();
            }
            rounds += 1;
            seen = since.seq;
            for dir in &since.dirs {
                walk.reread(dir, &roots, entering);
            }
        };
        let (held, uploading) = held;
        walk.census(held, uploading, rounds, keyrings)
    }
}

/// What a walk found: each keyring's version, by file, and what each offload
/// manifest names, by file.
#[derive(Default)]
struct Walk {
    files: BTreeMap<PathBuf, KeyId>,
    manifests: BTreeMap<PathBuf, Offloaded>,
    incomplete: Option<Incomplete>,
    /// Directories reached through a symbolic link, by their real path, with
    /// the link they were reached through, so a loop ends.
    followed: HashMap<PathBuf, PathBuf>,
}

impl Walk {
    /// Read every keyring under `dir`, skipping [`SKIPPED_DIRS`].
    fn dir(&mut self, dir: &Path, entering: &mut dyn FnMut(&Path)) {
        entering(dir);
        let entries = match crate::fs::read_dir(dir) {
            Ok(entries) => entries,
            // Moved or deleted since its parent was listed: a move is in the
            // change log, and a deletion leaves nothing to count.
            Err(err) if err.kind() == io::ErrorKind::NotFound => return,
            Err(err) => return self.unreadable(dir, &err),
        };
        let mut found = Vec::new();
        for entry in entries {
            match entry {
                Ok(entry) => found.push(entry),
                Err(err) => return self.unreadable(dir, &err),
            }
        }
        // Sorted, so a test can place a change between two directories.
        found.sort_by_key(|entry| entry.file_name());
        let has = |name: &str| found.iter().any(|entry| entry.file_name() == name);
        let has_keyring = has(KEYRING_FILE);
        let has_manifest = has(manifest::FILE_NAME) || has(manifest::REMOVING_FILE_NAME);
        for entry in found {
            let name = entry.file_name();
            let path = entry.path();
            let kind = match entry.file_type() {
                Ok(kind) => kind,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) => return self.unreadable(&path, &err),
            };
            let name = name.to_string_lossy();
            if kind.is_dir() {
                if !SKIPPED_DIRS.contains(&name.as_ref()) {
                    self.dir(&path, entering);
                }
            } else if kind.is_file() {
                if KEYRING_NAMES.contains(&name.as_ref()) {
                    self.keyring(&path);
                }
            } else {
                self.link(&path, &name, entering);
            }
        }
        if has_manifest {
            self.manifest(dir, has_keyring);
        }
    }

    /// The versions `dir`'s offload manifest and its unfinished deletions
    /// name. A version 1 entry of a shard with a keyring names none, which
    /// makes the shard unsure.
    fn manifest(&mut self, dir: &Path, has_keyring: bool) {
        // In this order: see the module documentation.
        let recorded = manifest::load_for(dir, has_keyring);
        self.offloaded(manifest::path_in(dir), recorded);
        let removing = manifest::load_removing(dir).map(Option::unwrap_or_default);
        self.offloaded(dir.join(manifest::REMOVING_FILE_NAME), removing);
    }

    fn offloaded(&mut self, path: PathBuf, read: crate::Result<manifest::Manifest>) {
        match read {
            Ok(read) => {
                let keys = read.tenant_keys();
                if !keys.versions.is_empty() || keys.unsure {
                    self.manifests.insert(
                        path,
                        Offloaded {
                            versions: keys.versions,
                            unsure: keys.unsure,
                        },
                    );
                }
            }
            Err(crate::StorageError::Io(err)) if err.kind() == io::ErrorKind::InvalidData => {
                self.incomplete(Incomplete::UndecodableManifest(path));
            }
            Err(err) => self.incomplete(Incomplete::Unreadable {
                path,
                error: err.to_string(),
            }),
        }
    }

    /// A symbolic link: followed to a directory once, read as a keyring when
    /// it has a keyring's name.
    fn link(&mut self, path: &Path, name: &str, entering: &mut dyn FnMut(&Path)) {
        let target = match crate::fs::metadata(path) {
            Ok(target) => target,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return,
            Err(err) => return self.unreadable(path, &err),
        };
        if target.is_dir() {
            if SKIPPED_DIRS.contains(&name) {
                return;
            }
            match std::fs::canonicalize(path) {
                Ok(real) => {
                    if let std::collections::hash_map::Entry::Vacant(entry) =
                        self.followed.entry(real)
                    {
                        entry.insert(path.to_path_buf());
                        self.dir(path, entering);
                    }
                }
                Err(err) => self.unreadable(path, &err),
            }
        } else if KEYRING_NAMES.contains(&name) {
            self.keyring(path);
        }
    }

    fn keyring(&mut self, path: &Path) {
        match crate::fs::read(path) {
            Ok(bytes) => match Keyring::decode(&bytes) {
                Ok(keyring) => {
                    self.files.insert(path.to_path_buf(), keyring.tenant_key());
                }
                Err(_) => self.incomplete(Incomplete::Undecodable(path.to_path_buf())),
            },
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => self.unreadable(path, &err),
        }
    }

    /// Forget what was read under `dir` and read it again, for a directory
    /// the change log names.
    fn reread(&mut self, dir: &Path, roots: &[PathBuf], entering: &mut dyn FnMut(&Path)) {
        self.files.retain(|file, _| !file.starts_with(dir));
        self.manifests.retain(|file, _| !file.starts_with(dir));
        // A link under `dir` is followed again: what was read through it was
        // just forgotten.
        self.followed.retain(|_, link| !link.starts_with(dir));
        let Some(root) = roots.iter().find(|root| dir.starts_with(root)) else {
            return;
        };
        let skipped = dir.strip_prefix(root).is_ok_and(|below| {
            below
                .components()
                .any(|part| SKIPPED_DIRS.iter().any(|skip| part.as_os_str() == *skip))
        });
        if !skipped {
            self.dir(dir, entering);
        }
    }

    fn unreadable(&mut self, path: &Path, err: &io::Error) {
        self.incomplete(Incomplete::Unreadable {
            path: path.to_path_buf(),
            error: err.to_string(),
        });
    }

    /// Keep the first reason: it is the one an operator fixes first.
    fn incomplete(&mut self, why: Incomplete) {
        self.incomplete.get_or_insert(why);
    }

    /// The counts, with `held` (a new keyring's directory and the version
    /// its open handle is wrapped to) and `uploading` (uploads under way)
    /// added. A directory is counted once per version. An unsure shard's
    /// tenant is the one its keyring's version belongs to.
    fn census(
        mut self,
        held: Vec<(PathBuf, KeyId)>,
        uploading: Vec<(PathBuf, UploadedUnder)>,
        rounds: usize,
        keyrings: &KeyringSource,
    ) -> Census {
        let mut by_version: HashMap<KeyId, BTreeSet<PathBuf>> = HashMap::new();
        let mut keyring_of: HashMap<PathBuf, KeyId> = HashMap::new();
        for (file, version) in std::mem::take(&mut self.files) {
            let dir = file.parent().map(Path::to_path_buf).unwrap_or(file);
            // `keyring` and `keyring.reencrypting` name versions of one
            // tenant, so either names the shard's tenant.
            keyring_of.entry(dir.clone()).or_insert(version);
            by_version.entry(version).or_default().insert(dir);
        }
        for (dir, version) in held {
            keyring_of.entry(dir.clone()).or_insert(version);
            by_version.entry(version).or_default().insert(dir);
        }
        let mut offloaded: HashMap<KeyId, BTreeSet<PathBuf>> = HashMap::new();
        let mut unsure_dirs = BTreeSet::new();
        for (file, found) in std::mem::take(&mut self.manifests) {
            let dir = file.parent().map(Path::to_path_buf).unwrap_or(file);
            for version in found.versions {
                offloaded.entry(version).or_default().insert(dir.clone());
            }
            if found.unsure {
                unsure_dirs.insert(dir);
            }
        }
        for (dir, under) in uploading {
            match under {
                UploadedUnder::Tenant(version) => {
                    offloaded.entry(version).or_default().insert(dir);
                }
                UploadedUnder::Unknown => {
                    unsure_dirs.insert(dir);
                }
                UploadedUnder::NoTenantKey => {}
            }
        }
        let mut unsure_tenants = BTreeSet::new();
        for dir in unsure_dirs {
            match keyring_of
                .get(&dir)
                .and_then(|version| keyrings.tenant_of(*version))
            {
                Some(tenant) => {
                    unsure_tenants.insert(tenant);
                }
                None => self.incomplete(Incomplete::UnsureOwner(dir)),
            }
        }
        let counts = |by: &HashMap<KeyId, BTreeSet<PathBuf>>| {
            by.iter()
                .map(|(version, dirs)| (*version, dirs.len()))
                .collect()
        };
        let (keyrings, offloaded_counts) = (counts(&by_version), counts(&offloaded));
        let mut dirs = by_version;
        for (version, found) in offloaded {
            dirs.entry(version).or_default().extend(found);
        }
        Census {
            keyrings,
            offloaded: offloaded_counts,
            unsure_tenants,
            incomplete: self.incomplete,
            rounds,
            dirs,
        }
    }
}

/// What one offload manifest names.
struct Offloaded {
    versions: std::collections::HashSet<KeyId>,
    unsure: bool,
}

/// Every keyring change in this process. Only the broker writes its data
/// roots while it runs, so a log in the process sees every change.
static CHANGES: LazyLock<Mutex<Changes>> = LazyLock::new(Mutex::default);

#[derive(Default)]
struct Changes {
    /// The number of the last change recorded.
    seq: u64,
    /// The last [`LOG_CAPACITY`] changes, each with the directories it
    /// touched.
    log: VecDeque<(u64, Vec<PathBuf>)>,
    /// Changes started and not yet recorded, by token.
    in_flight: HashMap<u64, Vec<PathBuf>>,
    /// Uploads under way, by token: the shard directory, and the version
    /// its entry will name once the upload has read it.
    uploads: HashMap<u64, (PathBuf, Option<UploadedUnder>)>,
    next_token: u64,
}

/// What changed under a census's roots since it last looked.
struct Since {
    seq: u64,
    dirs: BTreeSet<PathBuf>,
    in_flight: bool,
    overflowed: bool,
    /// Uploads under way whose entry's version is known.
    uploading: Vec<(PathBuf, UploadedUnder)>,
}

impl Changes {
    fn since(&self, seen: u64, roots: &[PathBuf]) -> Since {
        let under = |dir: &PathBuf| roots.iter().any(|root| dir.starts_with(root));
        let oldest = self.log.front().map_or(self.seq + 1, |(seq, _)| *seq);
        Since {
            seq: self.seq,
            dirs: self
                .log
                .iter()
                .filter(|(seq, _)| *seq > seen)
                .flat_map(|(_, dirs)| dirs.iter().filter(|dir| under(dir)).cloned())
                .collect(),
            in_flight: self.in_flight.values().flatten().any(under)
                || self
                    .uploads
                    .values()
                    .any(|(dir, version)| version.is_none() && under(dir)),
            overflowed: self.seq > seen && seen + 1 < oldest,
            uploading: self
                .uploads
                .values()
                .filter(|(dir, _)| under(dir))
                .filter_map(|(dir, version)| Some((dir.clone(), (*version)?)))
                .collect(),
        }
    }
}

/// A keyring change under way: a keyring stored, copied or carried, or a
/// directory holding one renamed. Made before the operation starts and
/// dropped once it has ended, landed or not, which records it.
#[must_use = "a change is recorded when it is dropped, after the operation"]
pub(crate) struct Change {
    token: u64,
}

impl Change {
    /// A change to `dirs`, starting now.
    pub(crate) fn begin<P: AsRef<Path>>(dirs: impl IntoIterator<Item = P>) -> Change {
        let dirs: Vec<PathBuf> = dirs.into_iter().map(|dir| absolute(dir.as_ref())).collect();
        let mut changes = CHANGES.lock();
        changes.next_token += 1;
        let token = changes.next_token;
        changes.in_flight.insert(token, dirs);
        Change { token }
    }
}

impl Drop for Change {
    fn drop(&mut self) {
        let mut changes = CHANGES.lock();
        let dirs = changes.in_flight.remove(&self.token).unwrap_or_default();
        changes.record(dirs);
    }
}

impl Changes {
    fn record(&mut self, dirs: Vec<PathBuf>) {
        self.seq += 1;
        let seq = self.seq;
        self.log.push_back((seq, dirs));
        if self.log.len() > LOG_CAPACITY {
            self.log.pop_front();
        }
    }
}

/// An upload of one of a shard's segments, from before it reads the version
/// its manifest entry will name until the entry is recorded or the upload
/// ends without one. A census counts that version for the shard meanwhile,
/// without waiting: an upload can take minutes. Dropping one whose entry
/// [landed](Self::landed) under a version, known or not, records the
/// shard's directory as a change, so a walk that read the manifest before
/// the entry landed reads it again.
#[must_use = "an upload is recorded when it is dropped, after its manifest entry"]
pub(crate) struct Upload {
    token: u64,
    landed: bool,
}

impl Upload {
    /// An upload for the shard in `dir`, its version not yet read. A census
    /// waits for [`Self::under`], which follows at once.
    pub(crate) fn begin(dir: &Path) -> Upload {
        let mut changes = CHANGES.lock();
        changes.next_token += 1;
        let token = changes.next_token;
        changes.uploads.insert(token, (absolute(dir), None));
        Upload {
            token,
            landed: false,
        }
    }

    /// The manifest may have changed: its entry was stored, or a store was
    /// tried and failed.
    pub(crate) fn landed(&mut self) {
        self.landed = true;
    }

    /// The version the upload's entry will name.
    pub(crate) fn under(&self, version: UploadedUnder) {
        if let Some((_, named)) = CHANGES.lock().uploads.get_mut(&self.token) {
            *named = Some(version);
        }
    }
}

impl Drop for Upload {
    fn drop(&mut self) {
        let mut changes = CHANGES.lock();
        let Some((dir, under)) = changes.uploads.remove(&self.token) else {
            return;
        };
        // A plaintext shard's entry names no version, so no census reads it.
        let keyed = !matches!(under, None | Some(UploadedUnder::NoTenantKey));
        if self.landed && keyed {
            changes.record(vec![dir]);
        }
    }
}

/// Rename the directory `from` to `to`, recorded as a keyring change: a
/// walk that lists `to` before the rename and `from` after it would miss
/// any keyring inside.
pub(crate) fn rename_dir(from: &Path, to: &Path) -> io::Result<()> {
    let _change = Change::begin([from, to]);
    crate::fs::rename(from, to)
}

/// `path` made absolute without touching the disk, so the directories a
/// change names and a census's roots compare alike.
fn absolute(path: &Path) -> PathBuf {
    std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf())
}

#[cfg(test)]
mod tests;
